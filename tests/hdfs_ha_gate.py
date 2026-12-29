"""Identify the active NameNode through the restricted HDFS query identity."""
import argparse
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from pathlib import Path
from time import monotonic

from hdfs_memory_capacity import GATEWAYS, SSH_QUERY_TIMEOUT, fetch_ssh, jmx


def active_namenode(ssh_dir, timeout=20):
    deadline = monotonic() + timeout
    for index, gateway in enumerate(GATEWAYS):
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        # Reserve a share for each untried gateway. Join both queries before
        # falling back so a partial observation cannot outlive its gateway.
        budget = min(SSH_QUERY_TIMEOUT, remaining / (len(GATEWAYS) - index))
        with ThreadPoolExecutor(max_workers=2) as pool:
            queries = [
                pool.submit(jmx, partial(fetch_ssh, ssh_dir, gateway, node, timeout=budget), "FSNamesystem")
                for node in ("nn1", "nn2")
            ]
            try:
                first, second = (query.result()["tag.HAState"] for query in queries)
            except (OSError, ValueError, KeyError, IndexError, TypeError, subprocess.TimeoutExpired):
                continue
        if monotonic() >= deadline:
            break
        if (first, second) == ("active", "standby"):
            return "nn1"
        if (first, second) == ("standby", "active"):
            return "nn2"
    raise ValueError("no gateway observed an active/standby NameNode pair")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ssh-dir", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=20)
    args = parser.parse_args()
    try:
        print(active_namenode(args.ssh_dir, args.timeout))
    except ValueError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
