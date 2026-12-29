import csv
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from hdfs_memory_budget import budget_mib, validate


class _TraceFixture(unittest.TestCase):
    def _trace(self, transfer, verification=None, *, scale=100, measurement_id="a" * 32):
        temporary = tempfile.NamedTemporaryFile(mode="w", newline="", delete=False)
        self.addCleanup(Path(temporary.name).unlink, missing_ok=True)
        writer = csv.writer(temporary)
        writer.writerow(["run_id", "commit", "pid", "phase", "elapsed_s", "rss_kib",
                         "measurement_id", "bytes"])
        elapsed = 0
        for phase, values in [("transfer", transfer), ("verification", transfer if verification is None else verification)]:
            for rss in values:
                writer.writerow(["unit-test", "0" * 40, 1234, phase, elapsed, rss,
                                 measurement_id, scale * 1024**3 + 137])
                elapsed += 0.1
        temporary.close()
        return Path(temporary.name)

    def check_trace(self, path, peak=180_000):
        from hdfs_memory_budget import validate_trace
        validate_trace(path, run_id="unit-test", commit="0" * 40,
                       measurement_id="a" * 32, payload_bytes=100 * 1024**3 + 137,
                       peak_kib=peak, budget_kib=budget_mib(1, 2, 8, 16) * 1024)


class HdfsMemoryTraceTests(_TraceFixture):
    def test_warmup_and_bounded_allocator_peak_do_not_imply_growth(self):
        # The process warms up, reaches a stable platform, then releases buffers.
        values = [70_000] * 10 + [160_000] * 80 + [100_000] * 10
        values[50] = 180_000
        self.check_trace(self._trace(values))

    def test_sustained_growth_fails_even_below_the_absolute_budget(self):
        for phase in ["transfer", "verification"]:
            with self.subTest(phase=phase):
                stable = [110_000] * 100
                growing = [110_000 + index * 600 for index in range(100)]
                trace = self._trace(growing if phase == "transfer" else stable,
                                    growing if phase == "verification" else stable)
                with self.assertRaisesRegex(ValueError, "10%"):
                    self.check_trace(trace)

    def test_missing_short_and_unbound_evidence_fails_closed(self):
        for values in [[100_000] * 10, [100_000] * 100]:
            trace = self._trace(values)
            if len(values) == 100:
                trace.write_text(trace.read_text().replace("unit-test", "wrong-run"))
            with self.assertRaises(ValueError):
                self.check_trace(trace)

    def test_absolute_budget_and_reported_peak_cannot_hide_trace_spikes(self):
        values = [100_000] * 100
        values[0] = 212_000
        with self.assertRaisesRegex(ValueError, "budget"):
            self.check_trace(self._trace(values), peak=212_000)
        values[0] = 181_000
        with self.assertRaisesRegex(ValueError, "peak"):
            self.check_trace(self._trace(values))

    def test_ten_percent_boundary_is_not_relaxed(self):
        self.check_trace(self._trace([100_000] * 50 + [110_000] * 50))
        with self.assertRaisesRegex(ValueError, "10%"):
            self.check_trace(self._trace([100_000] * 50 + [110_001] * 50))

    def test_missing_phase_gaps_nan_and_reordered_data_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "coverage"):
            self.check_trace(self._trace([100_000] * 100, []))
        for old, new in [("transfer", "unknown"), (",0.1,", ",nan,"),
                         (",0.1,", ",100.1,"), (",1234,", ",5678,"), ("a" * 32, "b" * 32),
                         ("107374182537", "25769803913")]:
            with self.subTest(new=new):
                trace = self._trace([100_000] * 100)
                trace.write_text(trace.read_text().replace(old, new, 1))
                with self.assertRaises(ValueError):
                    self.check_trace(trace)


class HdfsMemoryBudgetTests(_TraceFixture):
    def test_capacity_gateway_rejects_commands_outside_the_read_only_contract(self) -> None:
        script = Path(__file__).parent / "lab/hdfs-capacity-query.sh"
        for command in ("", "id", "nn3 summary", "nn1 arbitrary", "nn1 summary extra",
                        "nn1 summary\nid", "nn1  summary", "nn1 $(id)"):
            with self.subTest(command=command):
                result = subprocess.run(
                    ["bash", str(script)], env={**os.environ, "SSH_ORIGINAL_COMMAND": command},
                    text=True, capture_output=True, timeout=5, check=False,
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(result.stdout, "")

    def test_https_capacity_requires_a_configured_rpc_host_and_port(self):
        from urllib.parse import urlsplit
        from hdfs_lab_config import client_settings
        from hdfs_memory_capacity import check_cluster

        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "hdfs-site.xml").write_text(
                "<configuration><property><name>dfs.ha.namenodes.hdfs-ha</name><value>nn1,nn2</value></property>"
                "<property><name>dfs.namenode.rpc-address.hdfs-ha.nn1</name><value>10.131.9.30:9000</value></property>"
                "<property><name>dfs.namenode.rpc-address.hdfs-ha.nn2</name><value>10.131.9.33:8020</value></property>"
                "</configuration>"
            )
            target = urlsplit("hdfs://ci@hdfs-ha/tmp/run")
            direct = urlsplit("hdfs://ci@10.131.9.30:9000/tmp/run")

            def read(path):
                if path == "/conf?name=dfs.nameservices":
                    return "<configuration><property><name>dfs.nameservices</name><value>hdfs-ha</value></property></configuration>"
                self.assertTrue(path.endswith("name=NameNodeStatus"))
                return '{"beans":[{"HostAndPort":"' + rpc + '"}]}'

            for rpc in ("10.131.9.30:9000", "10.131.9.33:8020"):
                check_cluster(read, target, client_settings(directory))
            for rpc in ("192.0.2.30:9000", "10.131.9.33:9000"):
                with self.subTest(rpc=rpc), self.assertRaisesRegex(ValueError, "RPC address"):
                    check_cluster(read, target, client_settings(directory))
                with self.assertRaisesRegex(ValueError, "RPC address"):
                    check_cluster(read, direct, {})
            rpc = "10.131.9.30:9000"
            check_cluster(read, direct, {})

            site = Path(directory, "hdfs-site.xml")
            valid = site.read_text()
            for invalid in (
                valid.replace("nn1,nn2", "nn1, nn2"),
                valid.replace("</configuration>",
                              "<property><name> dfs.namenode.rpc-address.hdfs-ha.nn1 </name>"
                              "<value>192.0.2.30:9000</value></property></configuration>"),
            ):
                with self.subTest(config=invalid), self.assertRaises(ValueError):
                    site.write_text(invalid)
                    check_cluster(read, target, client_settings(directory))

    def test_capacity_uses_effective_ha_resolver_settings(self):
        from hdfs_lab_config import client_settings, ha_rpc_endpoints

        needed = "dfs.client.failover.resolve-needed.hdfs-ha"
        fqdn = "dfs.client.failover.resolver.useFQDN.hdfs-ha"
        topology = [("dfs.ha.namenodes.hdfs-ha", "nn1"),
                    ("dfs.namenode.rpc-address.hdfs-ha.nn1", "10.131.9.30:9000")]

        def write(site, pairs):
            props = "".join(f"<property><name>{k}</name><value>{v}</value></property>" for k, v in pairs)
            Path(directory, site + "-site.xml").write_text(f'<configuration xmlns="urn:h">{props}</configuration>')

        with tempfile.TemporaryDirectory() as directory:
            write("core", topology + [("dfs.replication", "3")])
            write("yarn", [(needed, "true")])
            for native, explicit, allowed in (
                ([], [], False),
                ([(needed, "<!-- ignored -->false")], [], False),
                ([(needed, "false"), (needed, "TRUE")], [], False),
                ([(needed, "true"), (needed, "false")], [], True),
                ([(fqdn, "false")], [], True),
                ([(fqdn, "false")], [(fqdn, " TRUE ")], False),
                ([(needed, "true")], [(needed, " false ")], True),
                ([(needed, "false")], [(needed + "-other", "true")], True),
            ):
                with self.subTest(native=native, explicit=explicit):
                    write("mapred", native)
                    write("hdfs", explicit)
                    settings = client_settings(directory)
                    if allowed:
                        self.assertEqual(ha_rpc_endpoints(settings, "hdfs-ha"), {"nn1": ("10.131.9.30", 9000)})
                    else:
                        with self.assertRaisesRegex(ValueError, "resolve-needed"):
                            ha_rpc_endpoints(settings, "hdfs-ha")

    def test_https_capacity_skips_only_unresolvable_rpc_candidates(self):
        import socket
        from unittest.mock import patch
        from urllib.parse import urlsplit
        from hdfs_lab_config import client_settings
        from hdfs_memory_capacity import check_cluster

        def read(path):
            if path == "/conf?name=dfs.nameservices":
                return "<configuration><property><name>dfs.nameservices</name><value>ha</value></property></configuration>"
            self.assertTrue(path.endswith("name=NameNodeStatus"))
            return '{"beans":[{"HostAndPort":"10.131.9.33:9000"}]}'

        def resolve(host):
            if host == "standby":
                raise socket.gaierror("unavailable")
            return {host}

        target = urlsplit("hdfs://ci@ha/tmp/run")
        with tempfile.TemporaryDirectory() as directory, patch("hdfs_lab_config.addresses", side_effect=resolve):
            site = Path(directory, "hdfs-site.xml")
            site.write_text(
                "<configuration><property><name>dfs.ha.namenodes.ha</name><value>nn1,nn2</value></property>"
                "<property><name>dfs.namenode.rpc-address.ha.nn1</name><value>standby:9000</value></property>"
                "<property><name>dfs.namenode.rpc-address.ha.nn2</name><value>10.131.9.33:9000</value></property>"
                "</configuration>"
            )
            check_cluster(read, target, client_settings(directory))
            settings = client_settings(directory)
            settings["dfs.client.failover.resolve-needed.ha"] = "true"
            settings["dfs.client.failover.resolver.useFQDN.ha"] = "false"
            for order in ("nn1,nn2", "nn2,nn1"):
                settings["dfs.ha.namenodes.ha"] = order
                with self.subTest(order=order), self.assertRaisesRegex(ValueError, "resolve"):
                    check_cluster(read, target, settings)
            site.write_text(site.read_text().replace("10.131.9.33", "192.0.2.33"))
            with self.assertRaisesRegex(ValueError, "RPC address"):
                check_cluster(read, target, client_settings(directory))

    def test_capacity_query_uses_backup_gateway_and_active_namenode(self) -> None:
        script = Path(__file__).with_name("hdfs_memory_capacity.py")
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("capacity_key", "capacity_known_hosts"):
                (root / name).touch()
            ssh = root / "ssh"
            ssh.write_text(f"#!{sys.executable}\n" + '''
import json
import sys
assert "BatchMode=yes" in sys.argv and "StrictHostKeyChecking=yes" in sys.argv
gateway, (node, query) = sys.argv[-2], sys.argv[-1].split()
if gateway == "terrasync-hdfs-capacity@10.128.135.164":
    sys.exit(255)
assert gateway == "terrasync-hdfs-capacity@10.128.135.161"
gib = 1024**3
if query == "summary":
    print(json.dumps({"beans": [{"tag.HAState": "standby" if node == "nn1" else "active",
                                  "CapacityRemaining": 234 * gib}]}))
elif query == "nodes":
    assert node == "nn2"
    nodes = {str(i): {"xferaddr": f"data-{i}:9866", "remaining": 78 * gib,
                     "adminState": "In Service", "volfails": 0} for i in range(3)}
    print(json.dumps({"beans": [{"LiveNodes": json.dumps(nodes)}]}))
else:
    assert node == "nn2"
    key, value = {"nameservices": ("dfs.nameservices", "hdfscluster"),
                  "replication": ("dfs.replication", "3")}[query]
    print(f"<configuration><property><name>{key}</name><value>{value}</value>"
          "</property></configuration>")
''')
            ssh.chmod(0o755)
            result = subprocess.run(
                [sys.executable, str(script), "--ssh-dir", str(root), "--scale-gib", "24",
                 "--hdfs-root", "hdfs://tester@hdfscluster/tmp/test/hdfs"],
                env={**os.environ, "PATH": directory + os.pathsep + os.environ["PATH"],
                     "LAB_HDFS_CONFIG_DIR": directory},
                text=True, capture_output=True, timeout=5, check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("234.00 GiB raw free, 221.25 GiB required", result.stdout)
            self.assertIn("10.128.135.164/nn1 unavailable", result.stderr)
            self.assertIn("10.128.135.161/nn1 unavailable", result.stderr)

    def test_capacity_check_precedes_build_and_hdfs_cleanup(self) -> None:
        runner = Path(__file__).parent / "lab/run-hdfs-memory-e2e.sh"
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            keytab = root / "keytab"
            keytab.touch()
            python = root / "python3"
            python.write_text(
                '#!/bin/sh\nif [ "$1" = - ]; then exec /usr/bin/python3 "$@"; fi\n'
                'printf "%s\\n" "$@" > "$CALLS"\nexit 47\n'
            )
            python.chmod(0o755)
            cargo = root / "cargo"
            cargo.write_text('#!/bin/sh\necho called > "$CARGO_CALLS"\nexit 99\n')
            cargo.chmod(0o755)
            env = {
                "PATH": directory + os.pathsep + os.defpath,
                "CALLS": str(root / "calls"), "CARGO_CALLS": str(root / "cargo-calls"),
                "LAB_HDFS_CONFIG_DIR": directory, "LAB_HDFS_KEYTAB": str(keytab),
                "LAB_HDFS_LOCATION": "hdfs://test@127.0.0.1:9000/", "LAB_HDFS_ADMIN_USER": "test",
                "LAB_HDFS_MEMORY_LOCATION": "hdfs://test@127.0.0.1:9000/tmp/data-mover-nightly/nightly-test/hdfs",
                "LAB_HDFS_MEMORY_JMX_URLS": "https://nn1:9871,https://nn2:9871",
                "LAB_HDFS_MEMORY_JMX_CA_FILE": "direct.pem",
            }
            for run, status in (("nightly-new", 2), ("nightly-test", 47)):
                with self.subTest(run=run):
                    result = subprocess.run(
                        ["bash", str(runner), run, str(root / "hdfs-memory.csv")],
                        cwd=Path(__file__).resolve().parents[1], env=env,
                        capture_output=True, text=True, timeout=5, check=False,
                    )
                    self.assertEqual(result.returncode, status, result.stderr)
                    if status == 47:
                        args = (root / "calls").read_text().splitlines()
                        self.assertEqual(args[0], "tests/hdfs_memory_capacity.py")
                        self.assertEqual(args[-4:], ["--ca-file", "direct.pem", "https://nn1:9871", "https://nn2:9871"])
                    else:
                        self.assertFalse((root / "calls").exists())
                    self.assertFalse((root / "cargo-calls").exists())
                    self.assertFalse((root / "hdfs-memory.csv").exists())

            (root / "hdfs-site.xml").write_text(
                "<configuration><property><name>dfs.nameservices</name>"
                "<value>hdfscluster</value></property></configuration>"
            )
            env.update(LAB_HDFS_LOCATION="hdfs://test@hdfscluster/", LAB_HDFS_MEMORY_LOCATION="",
                       LAB_HDFS_BASE_PATH="/tmp/terrasync-nightly/terrasync-lab-ci",
                       LAB_HDFS_MEMORY_CAPACITY_SSH_DIR=directory, HOME=directory)
            result = subprocess.run(["bash", str(runner), "nightly-test"], env=env,
                                    capture_output=True, text=True, timeout=5)
            self.assertEqual(result.returncode, 47, result.stderr)
            self.assertEqual((root / "calls").read_text().splitlines()[5:], ["--ssh-dir", directory])

    def test_capacity_uses_client_replication_before_server_default(self):
        import json
        from unittest.mock import patch
        from urllib.parse import urlsplit
        from hdfs_memory_capacity import read_capacity, require_capacity

        gib = 1024**3
        target = urlsplit("hdfs://ci@10.131.9.30:9000/tmp/run")

        def replication_xml(value, name=" dfs.replication "):
            return (f"<configuration><property><name>{name}</name>"
                    f"<value>{value}</value></property></configuration>")

        def read(path):
            if path == "/conf?name=dfs.replication":
                return "<configuration><property><name>dfs.replication</name><value>1</value></property></configuration>"
            nodes = {host: dict(xferaddr=host, remaining=remaining * gib, adminState="In Service", volfails=0)
                     for host, remaining in (("dn1", 80), ("dn2", 20))}
            return json.dumps({"beans": [{
                "FSNamesystem": {"tag.HAState": "active", "CapacityRemaining": 100 * gib},
                "NameNodeStatus": {"HostAndPort": "10.131.9.30:9000"},
                "NameNodeInfo": {"LiveNodes": json.dumps(nodes)},
            }[path.split("=")[-1]]]})

        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, LAB_HDFS_CONFIG_DIR=directory):
            self.assertEqual(read_capacity(read, target)[0], 1)
            # The native loader also reads the YARN and MapReduce site files.
            # Only core/hdfs settings are then reapplied as explicit overrides.
            yarn = Path(directory, "yarn-site.xml")
            mapred = Path(directory, "mapred-site.xml")
            yarn.write_text(replication_xml(3, "dfs.replication"))
            self.assertEqual(read_capacity(read, target)[0], 3)
            # hadoop-native reads the first text child. Comments and processing
            # instructions delimit text, including in the property name.
            for name, value, expected in (
                ("dfs.replication", "<!-- local -->1", 3),
                ("dfs.replication", "<?source local?>1", 3),
                ("dfs.replication", "2<!-- split -->1", 2),
                ("dfs.replication", "<![CDATA[2]]>", 2),
                ("dfs.<!-- split -->replication", "1", 3),
                ("dfs.replication", "", 3),
            ):
                with self.subTest(name=name, value=value):
                    mapred.write_text(replication_xml(value, name))
                    with self.assertRaisesRegex(ValueError, f"need {expected} live replicas"):
                        require_capacity(24, *read_capacity(read, target))
            mapred.write_text(replication_xml(2, "dfs.replication"))
            with self.assertRaisesRegex(ValueError, "need 2 live replicas"):
                require_capacity(24, *read_capacity(read, target))
            mapred.write_text(replication_xml(1))
            self.assertEqual(read_capacity(read, target)[0], 3)
            Path(directory, "core-site.xml").write_text(replication_xml(2))
            with self.assertRaisesRegex(ValueError, "need 2 live replicas"):
                require_capacity(24, *read_capacity(read, target))
            site = Path(directory, "hdfs-site.xml")
            site.write_text(replication_xml(3).replace("<configuration>", '<configuration xmlns="urn:config">'))
            self.assertEqual(read_capacity(read, target)[0], 3)
            site.write_text(replication_xml(1))
            self.assertEqual(read_capacity(read, target)[0], 1)
            for invalid in ("", "0", "-1", "1_0", "two"):
                with self.subTest(replication=invalid), self.assertRaises(ValueError):
                    site.write_text(replication_xml(invalid))
                    read_capacity(read, target)

    def test_shared_gate_rejects_a_lower_client_replication(self):
        from unittest.mock import patch
        from urllib.parse import urlsplit
        from hdfs_memory_capacity import read_capacity

        def read(path):
            if path.endswith("name=FSNamesystem"):
                return '{"beans":[{"tag.HAState":"active"}]}'
            name = path.split("=")[-1]
            value = {"dfs.replication": "3", "dfs.nameservices": "hdfscluster"}[name]
            return f"<configuration><property><name>{name}</name><value>{value}</value></property></configuration>"

        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, LAB_HDFS_CONFIG_DIR=directory):
            for site, value in (("yarn", "1"), ("mapred", "<!-- ignored -->3")):
                Path(directory, site + "-site.xml").write_text(
                    f"<configuration><property><name>dfs.replication</name><value>{value}</value></property></configuration>"
                )
            with self.assertRaisesRegex(ValueError, "requires three replicas"):
                read_capacity(read, urlsplit("hdfs://ci@hdfscluster/tmp/run"), via_gateway=True)
            Path(directory, "hdfs-site.xml").write_text(
                "<configuration><property><name>dfs.replication</name><value>2</value></property></configuration>"
            )
            with self.assertRaisesRegex(ValueError, "requires three replicas"):
                read_capacity(read, urlsplit("hdfs://ci@hdfscluster/tmp/run"), via_gateway=True)

    def test_capacity_check_counts_both_copies_and_the_replica_budget(self) -> None:
        from hdfs_memory_capacity import require_capacity

        gib = 1024**3
        self.assertEqual(require_capacity(24, 3, [78 * gib] * 3, 234 * gib),
                         3 * (73 * gib + 768 * 1024**2 + 2466))
        with self.assertRaisesRegex(ValueError, "insufficient"):
            require_capacity(100, 3, [78 * gib] * 3, 234 * gib)
        with self.assertRaisesRegex(ValueError, "insufficient"):
            require_capacity(24, 3, [90 * gib, 90 * gib, 54 * gib], 234 * gib)
        with self.assertRaisesRegex(ValueError, "insufficient"):
            require_capacity(24, 3, [90 * gib] * 3, 200 * gib)

    def test_runtime_workers_are_bound_to_the_memory_profile(self) -> None:
        for workers in (None, "", "0", "24"):
            with self.subTest(workers=workers):
                path = self._csv([(262_144, 70_000), (2_097_152, 75_000)])
                with path.open(newline="") as stream:
                    rows = list(csv.DictReader(stream))
                for row in rows:
                    if workers is None:
                        row.pop("runtime_workers", None)
                    else:
                        row["runtime_workers"] = workers
                with path.open("w", newline="") as stream:
                    writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
                    writer.writeheader()
                    writer.writerows(rows)
                with self.assertRaisesRegex(ValueError, "runtime workers"):
                    validate(path)

    def test_measured_child_overrides_inherited_runtime_workers(self) -> None:
        runner = (Path(__file__).parent / "lab/run-hdfs-memory-e2e.sh").read_text()
        start = runner.index("run_case() {")
        end = runner.index("\n}", start) + 2
        with tempfile.TemporaryDirectory(prefix="hdfs-memory-workers-") as directory:
            root = Path(directory)
            child = root / "copy"
            child.write_text(
                "#!/usr/bin/env python3\nimport os\n"
                "assert os.environ['TOKIO_WORKER_THREADS'] == '4'\n"
                "assert os.environ['DATA_MOVER_READ_INFLIGHT'] == '8'\n"
                "assert os.environ['DATA_MOVER_WRITE_INFLIGHT'] == '16'\n"
                "import sys, time\nif 'scale-24g.bin' in sys.argv: time.sleep(.3)\n"
            )
            child.chmod(0o755)
            script = r'''set -euo pipefail
run_id=unit-test commit=0000000000000000000000000000000000000000
runtime_workers=4 measurement_id=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa scale_label=scale-24g
source_root="$ROOT" destination_root="$ROOT" LAB_HDFS_RUN_ROOT=hdfs://test/run
output="$ROOT/output" trace_output="$ROOT/trace"
binary="$ROOT/copy" inspector=inspect_probe
inspect_probe() {
  if [[ "$4" == scale-24g.bin ]]; then printf '25769803913\tdigest\n'; else printf '1024\tdigest\n'; fi
}
'''
            script += runner[start:end] + """
run_case baseline high hdfs-hdfs small 1024 8 16
run_case scale high hdfs-hdfs scale-24g 25769803913 8 16
# Identical probes for a stale, wrong-size fixture cannot authorize a report row.
if run_case baseline high hdfs-hdfs small 4096 8 16; then exit 9; fi
"""
            result = subprocess.run(
                ["bash", "-c", script], cwd=Path(__file__).resolve().parents[1],
                env={**os.environ, "ROOT": directory, "TMPDIR": directory,
                     "TOKIO_WORKER_THREADS": "24"},
                capture_output=True, text=True, timeout=5,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            # Parse using the actual CSV header emitted by the runner.
            header = next(line.split("'")[1] for line in runner.splitlines()
                          if "run_id,commit,sample_set" in line)
            rows = list(csv.DictReader([header, *(root / "output").read_text().splitlines()]))
            self.assertEqual([row["bytes"] for row in rows], ["1024", "25769803913"])
            for row in rows:
                self.assertEqual(row["runtime_workers"], "4")
                self.assertEqual(row["measurement_id"], "a" * 32)
                self.assertEqual((row["read_inflight"], row["write_inflight"]), ("8", "16"))
            with (root / "trace").open() as stream:
                samples = list(csv.DictReader(stream))
            self.assertTrue(samples)
            for sample in samples:
                for field in ("measurement_id", "bytes", "run_id", "commit"):
                    self.assertEqual(sample[field], rows[-1][field])

    def test_real_runner_wires_the_exact_scale_pair(self) -> None:
        runner = (Path(__file__).parent / "lab" / "run-hdfs-memory-e2e.sh").read_text()
        self.assertIn("scale_small_size=$((1024 * 1024 * 1024 + 137))", runner)
        self.assertIn("scale_large_size=$((scale_gib * 1024 * 1024 * 1024 + 137))", runner)
        self.assertIn("run_case scale high hdfs-hdfs scale-1g", runner)
        self.assertNotIn("for scale_attempt", runner)
        self.assertIn("tests/hdfs_memory_sampler.py", runner)
        self.assertIn('--trace "$trace_output"', runner)
        self.assertIn("--report-phases", runner)
        self.assertIn('run_case scale high hdfs-hdfs "$scale_label"', runner)
        self.assertIn('--scale-gib "$scale_gib"', runner)
        self.assertIn("resuming durable partial", runner)
        root = Path(__file__).resolve().parents[1]
        for workflow in ["nightly.yml", "release-validation.yml"]:
            with self.subTest(workflow=workflow):
                contents = (root / ".github" / "workflows" / workflow).read_text()
                self.assertIn("hdfs-memory.csv.samples.csv", contents)
                self.assertIn("HDFS 1 GiB to 24 GiB bounded-memory gate", contents)
                self.assertIn('HDFS_MEMORY_SCALE_GIB: "24"', contents)

    def test_budget_is_derived_from_windows_chunks_and_file_concurrency(self) -> None:
        self.assertEqual(budget_mib(1, 2, 1, 1), 132)
        self.assertEqual(budget_mib(1, 2, 4, 1), 150)
        self.assertEqual(budget_mib(1, 2, 8, 16), 204)
        self.assertEqual(budget_mib(2, 2, 8, 16), 296)

    def test_validator_accepts_bounded_two_size_samples(self) -> None:
        path = self._csv([(262_144, 70_000), (2_097_152, 75_000)])
        validate(path)

        allocator_variance = self._csv(
            [(262_144, 113_260), (2_097_152, 179_272)],
            profile="high",
            read=8,
            write=16,
            budget=204,
        )
        validate(allocator_variance)

    def test_high_profile_headroom_keeps_an_exact_absolute_limit(self) -> None:
        for peak in [196_460, 204 * 1024, 204 * 1024 + 1]:
            with self.subTest(peak=peak):
                path = self._csv(
                    [(262_144, 160_000), (2_097_152, peak)],
                    profile="high", read=8, write=16, budget=204,
                )
                if peak <= 204 * 1024:
                    validate(path)
                else:
                    with self.assertRaisesRegex(ValueError, "exceeds budget"):
                        validate(path)

    def test_validator_rejects_absolute_budget_violations(self) -> None:
        over_budget = self._csv([(262_144, 140_000), (2_097_152, 140_000)])
        with self.assertRaisesRegex(ValueError, "exceeds budget"):
            validate(over_budget)

    def test_baseline_independent_peaks_are_not_sustained_growth(self) -> None:
        # Nightly #191: both processes satisfy the unchanged 204 MiB budget.
        # Their high-water marks are not two windows of one process's lifetime.
        for direction in ["local-hdfs", "hdfs-hdfs", "hdfs-local"]:
            with self.subTest(direction=direction):
                path = self._csv(
                    [(256 * 1024**2 + 137, 73_408),
                     (2 * 1024**3 + 137, 160_764)],
                    profile="high", read=8, write=16, budget=204,
                    direction=direction,
                )
                validate(path)

    def test_baseline_still_requires_distinct_sizes_and_identical_settings(self) -> None:
        same_size = self._csv([(262_144, 70_000), (262_144, 75_000)])
        with self.assertRaisesRegex(ValueError, "distinct sizes"):
            validate(same_size)
        mismatched = self._csv([(262_144, 70_000), (2_097_152, 75_000)])
        with mismatched.open(newline="") as stream:
            rows = list(csv.DictReader(stream))
        rows[1].update(read_inflight=4, budget_mib=150)
        with mismatched.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        with self.assertRaisesRegex(ValueError, "identical settings"):
            validate(mismatched)

    def test_validator_requires_one_real_100_gib_sample_when_requested(self) -> None:
        hundred_gib = 100 * 1024 * 1024 * 1024 + 137
        path = self._csv(
            [(1024**3 + 137, 75_000), (hundred_gib, 76_000)],
            profile="high",
            read=8,
            write=16,
            budget=204,
            direction="hdfs-hdfs",
            sample_set="scale",
        )
        self._append_complete_baseline(path)
        trace = self._trace([75_000] * 100)
        validate(path, scale_gib=100, trace=trace)
        with self.assertRaisesRegex(ValueError, "trace"):
            validate(path, scale_gib=100)

        missing = self._csv(
            [(1024**3 + 137, 70_000), (2 * 1024**3 + 137, 75_000)],
            profile="high",
            direction="hdfs-hdfs",
            sample_set="scale",
        )
        with self.assertRaisesRegex(ValueError, "100 GiB"):
            validate(missing, scale_gib=100)

        unstable = self._csv(
            [(1024**3 + 137, 75_000), (hundred_gib, 170_000)],
            profile="high",
            read=8,
            write=16,
            budget=204,
            direction="hdfs-hdfs",
            sample_set="scale",
        )
        self._append_complete_baseline(unstable)
        with self.assertRaisesRegex(ValueError, "10%"):
            validate(unstable, scale_gib=100,
                     trace=self._trace([100_000 + i * 600 for i in range(100)]))

    def test_24_gib_gate_requires_its_exact_sizes_and_stable_trace(self) -> None:
        path = self._csv(
            [(1024**3 + 137, 75_000), (24 * 1024**3 + 137, 170_000)],
            profile="high", read=8, write=16, budget=204,
            direction="hdfs-hdfs", sample_set="scale",
        )
        self._append_complete_baseline(path)
        stable = self._trace([100_000] * 100, scale=24)
        validate(path, scale_gib=24, trace=stable)
        with self.assertRaisesRegex(ValueError, "100 GiB"):
            validate(path, scale_gib=100, trace=stable)
        with self.assertRaisesRegex(ValueError, "trace"):
            validate(path, scale_gib=24)
        with self.assertRaisesRegex(ValueError, "10%"):
            validate(path, scale_gib=24, trace=self._trace([100_000 + i * 600 for i in range(100)], scale=24))

    def test_cli_binds_scale_trace_to_payload_and_attempt(self):
        reports = {}
        traces = {}
        for scale in (24, 100):
            report = self._csv(
                [(1024**3 + 137, 75_000), (scale * 1024**3 + 137, 170_000)],
                profile="high", read=8, write=16, budget=204,
                direction="hdfs-hdfs", sample_set="scale",
            )
            self._append_complete_baseline(report)
            reports[scale] = report
            traces[scale] = self._trace([100_000] * 100, scale=scale)
        retry = self._trace([100_000] * 100, measurement_id="b" * 32)
        growing = self._trace([100_000 + i * 600 for i in range(100)])
        script = Path(__file__).with_name("hdfs_memory_budget.py")
        for scale, trace, failure in (
            (24, traces[24], None), (100, traces[100], None), (100, growing, "10%"),
            (100, traces[24], "measurement"), (24, traces[100], "measurement"),
            (100, retry, "measurement"),
        ):
            with self.subTest(scale=scale, trace=trace):
                result = subprocess.run(
                    [sys.executable, script, "--scale-gib", str(scale), "--trace", trace, reports[scale]],
                    capture_output=True, text=True, timeout=5,
                )
                self.assertEqual(result.returncode, 1 if failure else 0, result)
                if failure:
                    self.assertIn(failure, result.stderr)
        for old, new in [("a" * 32, "b" * 32), ("a" * 32, ""), ("measurement_id", "legacy")]:
            with self.subTest(new=new):
                path = reports[100]
                original = path.read_text()
                path.write_text(original.replace(old, new, 1))
                with self.assertRaisesRegex(ValueError, "measurement"):
                    validate(path, scale_gib=100, trace=traces[100])
                path.write_text(original)

    def test_cross_process_peaks_are_not_used_as_a_growth_estimator(self) -> None:
        hundred_gib = 100 * 1024 * 1024 * 1024 + 137
        short = 1024**3 + 137
        path = self._csv(
            [
                (short, 75_000),
                (hundred_gib, 132_064),
            ],
            profile="high",
            read=8,
            write=16,
            budget=204,
            direction="hdfs-hdfs",
            sample_set="scale",
        )
        self._append_complete_baseline(path)

        validate(path, scale_gib=100, trace=self._trace([130_000] * 100))

    def test_full_gate_rejects_missing_baseline_coverage(self) -> None:
        path = self._csv(
            [(1024**3 + 137, 75_000),
             (100 * 1024**3 + 137, 132_064)],
            profile="high", read=8, write=16, budget=204,
            direction="hdfs-hdfs", sample_set="scale",
        )
        with self.assertRaisesRegex(ValueError, "baseline coverage"):
            validate(path, scale_gib=100,
                     trace=self._trace([130_000] * 100))

    def _append_complete_baseline(self, path: Path) -> None:
        profiles = {
            "serial": (1, 1, 132),
            "default": (4, 1, 150),
            "high": (8, 16, 204),
        }
        with path.open("a", newline="") as stream:
            writer = csv.DictWriter(
                stream,
                fieldnames=[
                    "run_id", "commit", "profile", "sample_set", "direction",
                    "bytes", "max_rss_kib", "budget_mib", "file_concurrency",
                    "chunk_mib", "read_inflight", "write_inflight",
                    "runtime_workers", "measurement_id",
                ],
            )
            for profile, (read, write, budget) in profiles.items():
                for direction in ["local-hdfs", "hdfs-hdfs", "hdfs-local"]:
                    for size in [256 * 1024**2 + 137, 2 * 1024**3 + 137]:
                        writer.writerow({
                            "run_id": "unit-test", "commit": "0" * 40,
                            "profile": profile, "sample_set": "baseline",
                            "direction": direction, "bytes": size,
                            "max_rss_kib": 70_000, "budget_mib": budget,
                            "file_concurrency": 1, "chunk_mib": 2,
                            "read_inflight": read, "write_inflight": write,
                            "runtime_workers": 4, "measurement_id": "a" * 32,
                        })

    def _csv(
        self,
        samples: list[tuple[int, int]],
        *,
        profile: str = "serial",
        read: int = 1,
        write: int = 1,
        budget: int = 132,
        sample_set: str = "baseline",
        direction: str = "local-hdfs",
    ) -> Path:
        temporary = tempfile.NamedTemporaryFile(mode="w", newline="", delete=False)
        self.addCleanup(Path(temporary.name).unlink, missing_ok=True)
        writer = csv.DictWriter(
            temporary,
            fieldnames=[
                "run_id",
                "commit",
                "profile",
                "sample_set",
                "direction",
                "bytes",
                "max_rss_kib",
                "budget_mib",
                "file_concurrency",
                "chunk_mib",
                "read_inflight",
                "write_inflight",
                "runtime_workers", "measurement_id",
            ],
        )
        writer.writeheader()
        for size, rss in samples:
            writer.writerow(
                {
                    "run_id": "unit-test",
                    "commit": "0" * 40,
                    "profile": profile,
                    "sample_set": sample_set,
                    "direction": direction,
                    "bytes": size,
                    "max_rss_kib": rss,
                    "budget_mib": budget,
                    "file_concurrency": 1,
                    "chunk_mib": 2,
                    "read_inflight": read,
                    "write_inflight": write,
                    "runtime_workers": 4, "measurement_id": "a" * 32,
                }
            )
        temporary.close()
        return Path(temporary.name)


if __name__ == "__main__":
    unittest.main()
