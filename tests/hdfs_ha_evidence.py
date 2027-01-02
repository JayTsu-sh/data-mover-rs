"""Record HA observation, service restoration and cleanup for one workflow attempt."""
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path


def _matches_attempt(env, mode):
    prefixes = {"shared": ("release-ha",), "dedicated": ("nightly", "release")}
    run, attempt = env["GITHUB_RUN_ID"], env["GITHUB_RUN_ATTEMPT"]
    return (all(re.fullmatch("[1-9][0-9]*", value) for value in (run, attempt))
            and any(env["RUN_ID"] == f"{prefix}-{run}-{attempt}" for prefix in prefixes.get(mode, ())))


def has_verified_switch(record):
    """Recompute success from the original attempt's evidence, ignoring its declared outcome."""
    # Compare with the identities emitted by the dedicated controller and
    # pinned shared tunnel, independently of the validating runner's settings.
    mode = record["mode"]
    if mode == "dedicated-failover":
        fingerprints = ("hdfs-ha-kerberos/10.131.9.30+10.131.9.33",)
        restoration = "success"
        required = ("hdfs-native",)
    elif mode == "shared-maintenance":
        fingerprints = (
            "hdfscluster-kerberos/10.30.3.160+10.30.3.162/ssh-gateway-10.128.135.164",
            "hdfscluster-kerberos/10.30.3.160+10.30.3.162/ssh-gateway-10.128.135.161",
        )
        restoration = "operator-managed"
        required = ("hdfs-native", "deepsync-rs")
    else:
        return False
    dependencies = record["dependency_commits"]
    roles = record.get("active_before"), record.get("active_after")
    return (
        record["source_profile"] == record["destination_profile"] == "hdfs"
        and record["fixture_set"] == "hdfs-ha-metadata-and-readback"
        and record.get("step_outcome") == record.get("observation") == record.get("cleanup") == "success"
        and record.get("restoration") == restoration and record.get("reconciliation") == "skipped"
        and roles in (("nn1", "nn2"), ("nn2", "nn1"))
        and record["environment_fingerprint"] in fingerprints
        and all(re.fullmatch("[0-9a-f]{40}", dependencies.get(name) or "") for name in required)
    )


def gate_record(env, hdfs_commit):
    mode = env.get("LAB_HDFS_MODE", "shared")
    dedicated = mode == "dedicated"
    step = env["STEP_OUTCOME"]
    observation = env.get("OBSERVATION") or (step if step in ("cancelled", "skipped") else "unknown")
    cleanup = env.get("CLEANUP") or "unknown"
    retry = env["RECONCILIATION"]
    before, after = env.get("ACTIVE_BEFORE"), env.get("ACTIVE_AFTER")
    fingerprint = env.get("FINGERPRINT")
    dependencies = {"hdfs-native": hdfs_commit}
    if dedicated:
        restoration = env.get("RESTORATION") or "unknown"
    else:
        restoration = "operator-managed"
        tunnel = env.get("TUNNEL_COMMIT", "")
        if tunnel:
            dependencies["deepsync-rs"] = tunnel
    repository = env["GITHUB_REPOSITORY"]
    run_url = f'{env["GITHUB_SERVER_URL"]}/{repository}/actions/runs/{env["GITHUB_RUN_ID"]}'
    record = {
        "evidence_kind": "gate_result", "gate_id": "DM-HDFS-HA",
        "repository": repository, "exact_commit": env["CANDIDATE_COMMIT"],
        "dependency_commits": dependencies, "run_id": env["RUN_ID"],
        "source_profile": "hdfs", "destination_profile": "hdfs",
        "mode": "dedicated-failover" if dedicated else "shared-maintenance",
        "fixture_set": "hdfs-ha-metadata-and-readback",
        "started_at": env["STARTED_AT"], "completed_at": datetime.now(timezone.utc).isoformat(),
        "step_outcome": step,
        "artifact_links": [f'{run_url}/attempts/{env["GITHUB_RUN_ATTEMPT"]}'],
        "environment_fingerprint": fingerprint or "unavailable",
        "active_before": before, "active_after": after,
        "observation": observation, "restoration": restoration, "cleanup": cleanup, "reconciliation": retry,
    }
    verified = (re.fullmatch("[0-9a-f]{40}", record["exact_commit"]) and record["started_at"]
                and _matches_attempt(env, mode) and has_verified_switch(record))
    record["outcome"] = "passed" if verified else "failed"
    return record


def main():
    from hdfs_upstream_contract import resolved_commit

    record = gate_record(os.environ, resolved_commit(Path("Cargo.lock").read_bytes()))
    path = Path(os.environ["RUNNER_TEMP"]) / f'{record["run_id"]}-evidence.json'
    path.write_text(json.dumps(record, indent=2) + "\n")
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        print(f'DM-HDFS-HA — {record["outcome"]} ({record["mode"]})\n', file=summary)
        for field in ("step_outcome", "observation", "restoration", "cleanup", "reconciliation"):
            print(f'- {field} — {record[field]}', file=summary)
    if os.environ["STEP_OUTCOME"] == "success" and record["outcome"] != "passed":
        raise SystemExit("Missing or inconsistent HDFS HA observation evidence")


if __name__ == "__main__":
    main()
