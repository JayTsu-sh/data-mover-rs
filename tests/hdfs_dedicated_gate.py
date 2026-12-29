"""Bind dedicated failover to the original two lab VMs before any service action."""
import os
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

NODES = (
    ("nn1", "10.131.9.30", "301", "hdfs-namenode"),
    ("nn2", "10.131.9.33", "304", "hdfs-namenode2"),
)


def validate(env, run):
    if env.get("LAB_HDFS_MODE") != "dedicated" or any(env.get(key) for key in (
        "LAB_HDFS_BASE_PATH", "LAB_HDFS_TUNNEL_GATEWAY", "LAB_HDFS_CLIENT_FAULT_SOCKET",
    )):
        raise ValueError("dedicated HA requires a direct isolated lab")
    if not re.fullmatch(r"(nightly|release)-[A-Za-z0-9._-]{1,80}", run) or ".." in run:
        raise ValueError("invalid run ID")
    if env.get("LAB_HDFS_ALLOW_FAILOVER") != "true":
        raise ValueError("dedicated failover must be explicitly enabled")
    if not re.fullmatch(r"[a-z_][a-z0-9_-]*", env["LAB_HDFS_SSH_USER"]):
        raise ValueError("invalid dedicated SSH user")
    if env["LAB_HDFS_PVE_HOST"] != "10.131.9.20":
        raise ValueError("unexpected lab hypervisor")
    location = urlsplit(env["LAB_HDFS_LOCATION"])
    if (location.scheme != "hdfs" or location.password is not None or location.query or location.fragment
            or location.path not in ("", "/") or (location.hostname, location.port) not in (
                ("10.131.9.30", 9000), ("hdfs-ha", None))):
        raise ValueError("unexpected dedicated HDFS endpoint")
    kind = run.split("-", 1)[0]
    ha = urlsplit(env["LAB_HDFS_HA_LOCATION"])
    if (ha.scheme != "hdfs" or not ha.username or ha.password is not None or ha.hostname != "hdfs-ha"
            or ha.port is not None or ha.query or ha.fragment
            or ha.path != f"/tmp/data-mover-{kind}/{run}/hdfs/ha"):
        raise ValueError("unexpected HA target")
    directory = Path(env["LAB_HDFS_HA_CONFIG_DIR"])
    if not directory.is_absolute() or not (directory / "core-site.xml").is_file():
        raise ValueError("invalid HA config directory")
    # Ordinary smoke, matrix and final cleanup resolve LAB_HDFS_LOCATION using
    # LAB_HDFS_CONFIG_DIR. Only direct RPC URLs can safely use a separate directory.
    if location.hostname == "hdfs-ha" and not directory.samefile(env["LAB_HDFS_CONFIG_DIR"]):
        raise ValueError("logical HDFS endpoint requires the validated HA config directory")
    props = {p.findtext("name"): (p.findtext("value") or "").strip()
             for p in ElementTree.parse(directory / "hdfs-site.xml").findall("property")}
    if props.get("dfs.nameservices") != "hdfs-ha":
        raise ValueError("expected isolated hdfs-ha nameservice")
    if set(props.get("dfs.ha.namenodes.hdfs-ha", "").replace(" ", "").split(",")) != {"nn1", "nn2"}:
        raise ValueError("unexpected dedicated HA node list")
    for number, node in enumerate(NODES, 1):
        prefix = f"LAB_HDFS_HA_NAMENODE{number}_"
        if tuple(env[prefix + k] for k in ("ID", "HOST", "VMID", "NAME", "SERVICE")) != (
                *node, "hadoop-namenode.service"):
            raise ValueError(f"unexpected dedicated NameNode {number}")
        address = props.get(f"dfs.namenode.rpc-address.hdfs-ha.{node[0]}", "")
        host, _, port = address.partition(":")
        if (host not in (node[1], node[3], node[3] + ".hdfs.local")
                or not port.isdecimal() or not 1 <= int(port) <= 65535):
            raise ValueError(f"unexpected HA RPC address for {node[0]}")


if __name__ == "__main__":
    try:
        validate(os.environ, sys.argv[1])
    except (ValueError, OSError, KeyError, ElementTree.ParseError) as exc:
        sys.exit(f"Dedicated HA preflight failed: {exc}")
