"""Record shared HA observation and cleanup for the exact workflow attempt."""
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path


def gate_record(env, hdfs_commit):
    step = env["STEP_OUTCOME"]
    observation = env.get("OBSERVATION") or (step if step in ("cancelled", "skipped") else "unknown")
    cleanup = env.get("CLEANUP") or "unknown"
    retry = env["RECONCILIATION"]
    before, after = env.get("ACTIVE_BEFORE"), env.get("ACTIVE_AFTER")
    fingerprint = env.get("FINGERPRINT")
    dependencies = {"hdfs-native": hdfs_commit}
    if env.get("TUNNEL_COMMIT"):
        dependencies["deepsync-rs"] = env["TUNNEL_COMMIT"]
    verified = (
        step == "success" and observation == "success" and cleanup == "success" and retry == "skipped"
        and {before, after} == {"nn1", "nn2"} and fingerprint
        and re.fullmatch("[0-9a-f]{40}", env["CANDIDATE_COMMIT"])
        and re.fullmatch("[0-9a-f]{40}", env.get("TUNNEL_COMMIT", ""))
    )
    repository = env["GITHUB_REPOSITORY"]
    run_url = f'{env["GITHUB_SERVER_URL"]}/{repository}/actions/runs/{env["GITHUB_RUN_ID"]}'
    return {
        "evidence_kind": "gate_result", "gate_id": "DM-HDFS-HA",
        "repository": repository, "exact_commit": env["CANDIDATE_COMMIT"],
        "dependency_commits": dependencies, "run_id": env["RUN_ID"],
        "source_profile": "hdfs", "destination_profile": "hdfs",
        "mode": "shared-maintenance", "fixture_set": "hdfs-ha-metadata-and-readback",
        "started_at": env["STARTED_AT"], "completed_at": datetime.now(timezone.utc).isoformat(),
        "outcome": "passed" if verified else "failed",
        "artifact_links": [f'{run_url}/attempts/{env["GITHUB_RUN_ATTEMPT"]}'],
        "environment_fingerprint": fingerprint or "unavailable",
        "active_before": before, "active_after": after,
        "observation": observation, "cleanup": cleanup, "reconciliation": retry,
    }


def main():
    from hdfs_upstream_contract import resolved_commit

    record = gate_record(os.environ, resolved_commit(Path("Cargo.lock").read_bytes()))
    path = Path(os.environ["RUNNER_TEMP"]) / f'{record["run_id"]}-evidence.json'
    path.write_text(json.dumps(record, indent=2) + "\n")
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a") as summary:
        print(f'DM-HDFS-HA — {record["outcome"]} (operator initiated)\n', file=summary)
        for field in ("observation", "cleanup", "reconciliation"):
            print(f'- {field} — {record[field]}', file=summary)
    if os.environ["STEP_OUTCOME"] == "success" and record["outcome"] != "passed":
        raise SystemExit("Missing or inconsistent HDFS HA observation evidence")


if __name__ == "__main__":
    main()
