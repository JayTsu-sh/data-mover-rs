#!/usr/bin/env python3
"""Check active NameNode capacity before writing HDFS memory fixtures."""

import argparse
import http.client
import json
import os
import re
import ssl
import subprocess
import sys
from contextlib import closing
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

from hdfs_lab_config import addresses, client_settings, eager_rpc_resolution, ha_rpc_endpoints, rpc_addresses
from hdfs_memory_budget import (
    BASELINE_LARGE_BYTES,
    BASELINE_SETTINGS,
    BASELINE_SMALL_BYTES,
    GIB,
    SCALE_GIB_OPTIONS,
    SCALE_SMALL_BYTES,
)

GATEWAYS = ("10.128.135.164", "10.128.135.161")
SSH_QUERY_TIMEOUT = 9
CAPACITY_QUERIES = {
    "/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem": "summary",
    "/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo": "nodes",
    "/conf?name=dfs.nameservices": "nameservices",
    "/conf?name=dfs.replication": "replication",
}
RESPONSE_LIMIT = 2 * 1024 * 1024


def require_capacity(scale_gib, replication, node_remaining, cluster_remaining):
    # Each baseline file has one HDFS source and two HDFS destinations per
    # profile. Each scale file has a source and a destination.
    baseline = (1 + 2 * len(BASELINE_SETTINGS)) * (BASELINE_SMALL_BYTES + BASELINE_LARGE_BYTES)
    scale = 2 * (SCALE_SMALL_BYTES + scale_gib * GIB + 137)
    per_replica = baseline + scale + 8 * GIB
    required = replication * per_replica
    if replication < 1 or cluster_remaining < required or sum(
        remaining >= per_replica for remaining in node_remaining
    ) < replication:
        raise ValueError(
            f"insufficient HDFS capacity for {scale_gib} GiB: need {replication} live "
            f"replicas with {per_replica / GIB:.2f} GiB each and {required / GIB:.2f} GiB raw free"
        )
    return required


def fetch_https(connection, path):
    connection.request("GET", path)
    response = connection.getresponse()
    if response.status != 200:
        raise ValueError(f"NameNode capacity endpoint returned HTTP {response.status}")
    payload = response.read(RESPONSE_LIMIT + 1)
    if len(payload) > RESPONSE_LIMIT:
        raise ValueError("NameNode capacity response is too large")
    return payload


def fetch_ssh(ssh_dir, gateway, node, path, *, timeout=SSH_QUERY_TIMEOUT):
    response = subprocess.run(
        [
            "ssh", "-F", "/dev/null", "-T", "-i", str(ssh_dir / "capacity_key"),
            "-o", "BatchMode=yes", "-o", "IdentitiesOnly=yes", "-o", "IdentityAgent=none",
            "-o", "ConnectTimeout=4", "-o", "StrictHostKeyChecking=yes", "-o", "ClearAllForwardings=yes",
            "-o", f"UserKnownHostsFile={ssh_dir / 'capacity_known_hosts'}",
            "-o", "GlobalKnownHostsFile=/dev/null", f"terrasync-hdfs-capacity@{gateway}",
            f"{node} {CAPACITY_QUERIES[path]}",
        ],
        stdin=subprocess.DEVNULL, capture_output=True, check=False, timeout=timeout,
    )
    if response.returncode != 0:
        diagnostics = response.stderr.decode(errors="replace").strip().splitlines()
        detail = f": {diagnostics[-1][:180]}" if diagnostics else ""
        raise ValueError(f"SSH capacity query exited {response.returncode}{detail}")
    if len(response.stdout) > RESPONSE_LIMIT:
        raise ValueError("NameNode capacity response is too large")
    return response.stdout


def jmx(read, name):
    return json.loads(read(f"/jmx?qry=Hadoop:service=NameNode,name={name}"))["beans"][0]


def conf(read, name):
    root = ElementTree.fromstring(read(f"/conf?name={name}"))
    return next((p.findtext("value", "") for p in root.findall("property") if p.findtext("name") == name), "")


def configured_rpc_endpoints(target, settings):
    if target.port is not None:
        return [(target.hostname, target.port)]
    return ha_rpc_endpoints(settings, target.hostname).values()


def check_cluster(read, target, settings, *, via_gateway=False):
    if target.port is None:
        nameservices = {name.strip() for name in conf(read, "dfs.nameservices").split(",")}
        if target.hostname not in nameservices:
            raise ValueError("NameNode capacity endpoint does not serve the HDFS run nameservice")
        if via_gateway:
            # The restricted SSH command pins both NameNodes and has no RPC status query.
            return
    rpc = urlsplit("hdfs://" + jmx(read, "NameNodeStatus")["HostAndPort"])
    if not rpc.hostname or not rpc.port:
        raise ValueError("missing NameNode RPC address or port")
    reported = addresses(rpc.hostname)
    eager = target.port is None and eager_rpc_resolution(settings, target.hostname)
    matched = False
    for host, port in configured_rpc_endpoints(target, settings):
        if not eager and port != rpc.port:
            continue
        resolved = rpc_addresses(host, eager=eager)
        if eager:
            # Native IP-only expansion retains IPv4 addresses only.
            resolved = {ip for ip in resolved if ":" not in ip}
        if port == rpc.port and reported & resolved:
            if not eager:
                return
            matched = True
    if matched:
        return
    raise ValueError("NameNode capacity endpoint does not match a configured HDFS RPC address")


def effective_replication(read, settings, shared):
    # WriteOptions::default uses the client's dfs.replication when configured.
    configured = settings.get("dfs.replication")
    if configured is None or shared:
        server_default = conf(read, "dfs.replication").strip()
        if shared and int(server_default) != 3:
            raise ValueError("hdfscluster memory acceptance requires three replicas")
        if configured is None:
            configured = server_default
    if not re.fullmatch(r"\+?[0-9]+", configured) or not 1 <= int(configured) < 2**32:
        raise ValueError("invalid HDFS replication factor")
    replication = int(configured)
    if shared and replication != 3:
        raise ValueError("hdfscluster memory acceptance requires three replicas")
    return replication


def read_capacity(read, target, *, via_gateway=False):
    summary = jmx(read, "FSNamesystem")
    if summary["tag.HAState"] != "active":
        raise ValueError("NameNode capacity endpoint is not active")
    directory = os.environ.get("LAB_HDFS_CONFIG_DIR")
    settings = client_settings(directory) if directory else {}
    check_cluster(read, target, settings, via_gateway=via_gateway)
    replication = effective_replication(read, settings, target.hostname == "hdfscluster" and target.port is None)
    nodes = json.loads(jmx(read, "NameNodeInfo")["LiveNodes"])
    node_remaining = {
        node["xferaddr"]: int(node["remaining"])
        for node in nodes.values()
        if node["adminState"] == "In Service" and int(node["volfails"]) == 0
    }
    return replication, list(node_remaining.values()), int(summary["CapacityRemaining"])


def read_https(endpoint, context, target):
    with closing(http.client.HTTPSConnection(endpoint.hostname, endpoint.port, timeout=5, context=context)) as connection:
        return read_capacity(partial(fetch_https, connection), target)


def sources(parser, args):
    if args.ssh_dir:
        if args.jmx_urls or args.ca_file or args.hdfs_root.hostname != "hdfscluster" or args.hdfs_root.port is not None:
            parser.error("SSH capacity queries require the hdfscluster nameservice and no HTTPS options")
        for file in ("capacity_key", "capacity_known_hosts"):
            if not (args.ssh_dir / file).is_file():
                parser.error(f"HDFS capacity SSH configuration is missing {file}")
        for gateway in GATEWAYS:
            for node in ("nn1", "nn2"):
                read = partial(fetch_ssh, args.ssh_dir, gateway, node)
                yield f"{gateway}/{node}", partial(read_capacity, read, args.hdfs_root, via_gateway=True)
        return

    if not args.jmx_urls:
        parser.error("configure a NameNode JMX origin or the HDFS capacity SSH directory")
    # The lab's legacy HTTPS endpoints are self-signed. Capacity requests carry no credentials.
    context = ssl.create_default_context(cafile=args.ca_file) if args.ca_file else ssl._create_unverified_context()
    for endpoint in args.jmx_urls:
        if (endpoint.scheme != "https" or not endpoint.hostname or endpoint.username is not None
                or endpoint.path not in ("", "/") or endpoint.query or endpoint.fragment):
            parser.error("expected HTTPS NameNode JMX origins without credentials")
        yield endpoint.hostname, partial(read_https, endpoint, context, args.hdfs_root)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-gib", required=True, type=int, choices=SCALE_GIB_OPTIONS)
    parser.add_argument("--hdfs-root", required=True, type=urlsplit)
    parser.add_argument("--ca-file")
    parser.add_argument("--ssh-dir", type=Path)
    parser.add_argument("jmx_urls", nargs="*", type=urlsplit)
    args = parser.parse_args()
    if args.hdfs_root.scheme != "hdfs" or not args.hdfs_root.hostname or args.hdfs_root.password is not None:
        parser.error("expected an explicit password-free HDFS run root")
    for label, probe in sources(parser, args):
        try:
            capacity = probe()
        except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, IndexError,
                ElementTree.ParseError, subprocess.TimeoutExpired) as error:
            print(f"NameNode capacity at {label} unavailable: {error}", file=sys.stderr)
            continue
        required = require_capacity(args.scale_gib, *capacity)
        print(
            f"HDFS capacity verified for {args.scale_gib} GiB gate: "
            f"{capacity[2] / GIB:.2f} GiB raw free, {required / GIB:.2f} GiB required"
        )
        return
    raise ValueError("could not verify the HDFS run against an active NameNode capacity endpoint")


if __name__ == "__main__":
    try:
        main()
    except ValueError as error:
        sys.exit(f"HDFS memory capacity check failed: {error}")
