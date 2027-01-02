"""Validate dedicated storage targets and separately authorize VM operations."""
import argparse
import os
import re
import socket
import sys
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree

from hdfs_lab_config import addresses, client_settings, eager_rpc_resolution, ha_rpc_endpoints, rpc_addresses

RPC_PORT = 9000
NODES = (
    ("nn1", "10.131.9.30", "301", "hdfs-namenode"),
    ("nn2", "10.131.9.33", "304", "hdfs-namenode2"),
)


def validate_rpc_hosts(endpoints, *, restore_only, eager):
    confirmed = set()
    for member, ip, _, name in NODES:
        host, port = endpoints[member]
        if host not in (ip, name, name + ".hdfs.local"):
            raise ValueError(f"unexpected HA RPC address for {member}")
        if restore_only:
            # Service recovery connects to the pinned VM IPs and never opens a storage client.
            continue
        if port != RPC_PORT:
            raise ValueError(f"unexpected HA RPC port for {member}")
        resolved = {ip} if host == ip else rpc_addresses(host, eager=eager)
        if not resolved and not eager:
            continue
        if resolved != {ip}:
            raise ValueError(f"HA RPC host for {member} must resolve only to {ip}")
        confirmed.add(member)
    if not restore_only and not confirmed:
        raise ValueError("no dedicated HA RPC host could be resolved")
    return confirmed


def check_canonical_names(rpc_members, *, switching=False):
    usable = set()
    for member, ip, _, name in NODES:
        try:
            resolved = addresses(name + ".hdfs.local")
        except socket.gaierror:
            continue
        if resolved != {ip}:
            raise ValueError(f"canonical Kerberos name for {member} must resolve only to {ip}")
        if member in rpc_members:
            usable.add(member)
    if not usable or (switching and len(usable) != len(NODES)):
        raise ValueError("insufficient verified NameNodes for the requested HDFS operation")


def dedicated_location(env):
    if env.get("LAB_HDFS_MODE") != "dedicated" or any(env.get(key) for key in (
        "LAB_HDFS_BASE_PATH", "LAB_HDFS_TUNNEL_GATEWAY", "LAB_HDFS_CLIENT_FAULT_SOCKET",
    )):
        raise ValueError("dedicated HA requires a direct isolated lab")
    location = urlsplit(env["LAB_HDFS_LOCATION"])
    if (location.scheme != "hdfs" or location.password is not None or location.query or location.fragment
            or location.path not in ("", "/") or (location.hostname, location.port) not in (
                (NODES[0][1], RPC_PORT), ("hdfs-ha", None))):
        raise ValueError("unexpected dedicated HDFS endpoint")
    return location


def validate_ha_config(env, location, directory, *, restore_only=False, switching=False):
    directory = Path(directory)
    if not directory.is_absolute() or not all(
        (directory / name).is_file() for name in ("core-site.xml", "hdfs-site.xml")
    ):
        raise ValueError("invalid HA config directory")
    # Ordinary smoke, matrix and final cleanup resolve LAB_HDFS_LOCATION using
    # LAB_HDFS_CONFIG_DIR. Only direct RPC URLs can safely use a separate directory.
    if location.hostname == "hdfs-ha" and not directory.samefile(env["LAB_HDFS_CONFIG_DIR"]):
        raise ValueError("logical HDFS endpoint requires the validated HA config directory")
    props = client_settings(directory, topology_only=restore_only)
    if props.get("dfs.nameservices") != "hdfs-ha":
        raise ValueError("expected isolated hdfs-ha nameservice")
    endpoints = ha_rpc_endpoints(props, "hdfs-ha", hosts_only=restore_only)
    if set(endpoints) != {"nn1", "nn2"}:
        raise ValueError("unexpected dedicated HA node list")
    members = validate_rpc_hosts(endpoints, restore_only=restore_only,
                                 eager=eager_rpc_resolution(props, "hdfs-ha"))
    if not restore_only:
        check_canonical_names(members, switching=switching)


def validate_storage(env):
    location = dedicated_location(env)
    if location.hostname == "hdfs-ha":
        directory = env.get("LAB_HDFS_HA_CONFIG_DIR") or env["LAB_HDFS_CONFIG_DIR"]
        validate_ha_config(env, location, directory)
    else:
        check_canonical_names({"nn1"})  # Direct RPC cannot fail over to nn2.


def validate(env, run, *, restore_only=False, switching=False):
    location = dedicated_location(env)
    if env.get("LAB_HDFS_ALLOW_FAILOVER") != "true":
        raise ValueError("dedicated failover must be explicitly enabled")
    if not re.fullmatch(r"[a-z_][a-z0-9_-]*", env["LAB_HDFS_SSH_USER"]):
        raise ValueError("invalid dedicated SSH user")
    if env["LAB_HDFS_PVE_HOST"] != "10.131.9.20":
        raise ValueError("unexpected lab hypervisor")
    kind = run.split("-", 1)[0]
    ha = urlsplit(env["LAB_HDFS_HA_LOCATION"])
    if (ha.scheme != "hdfs" or not ha.username or ha.password is not None or ha.hostname != "hdfs-ha"
            or ha.port is not None or ha.query or ha.fragment
            or ha.path != f"/tmp/data-mover-{kind}/{run}/hdfs/ha"):
        raise ValueError("unexpected HA target")
    for number, node in enumerate(NODES, 1):
        prefix = f"LAB_HDFS_HA_NAMENODE{number}_"
        if tuple(env[prefix + k] for k in ("ID", "HOST", "VMID", "NAME", "SERVICE")) != (
                *node, "hadoop-namenode.service"):
            raise ValueError(f"unexpected dedicated NameNode {number}")
    validate_ha_config(env, location, env["LAB_HDFS_HA_CONFIG_DIR"],
                       restore_only=restore_only, switching=switching)


def main():
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("run", nargs="?")
    modes = parser.add_mutually_exclusive_group()
    for option in ("storage-only", "health", "switch", "restore-only"):
        modes.add_argument("--" + option, action="store_true")
    args = parser.parse_args()
    if args.health:
        validate_storage(os.environ)
        return
    run = args.run or ""
    if not re.fullmatch(r"(nightly|release)-[A-Za-z0-9._-]{1,80}", run) or ".." in run:
        raise ValueError("invalid run ID")
    if args.storage_only:
        validate_storage(os.environ)
    else:
        validate(os.environ, run, restore_only=args.restore_only, switching=args.switch)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, OSError, KeyError, ElementTree.ParseError) as exc:
        sys.exit(f"Dedicated HA preflight failed: {exc}")
