"""Identify the active NameNode through the restricted HDFS query identity."""
import argparse
import subprocess
import sys
from functools import partial
from pathlib import Path

from hdfs_memory_capacity import GATEWAYS, fetch_ssh, jmx


def active_namenode(ssh_dir):
    for gateway in GATEWAYS:
        try:
            first, second = (
                jmx(partial(fetch_ssh, ssh_dir, gateway, node), "FSNamesystem")["tag.HAState"]
                for node in ("nn1", "nn2")
            )
        except (OSError, ValueError, KeyError, IndexError, TypeError, subprocess.TimeoutExpired):
            continue
        if (first, second) == ("active", "standby"):
            return "nn1"
        if (first, second) == ("standby", "active"):
            return "nn2"
    raise ValueError("no gateway observed an active/standby NameNode pair")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ssh-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        print(active_namenode(args.ssh_dir))
    except ValueError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
