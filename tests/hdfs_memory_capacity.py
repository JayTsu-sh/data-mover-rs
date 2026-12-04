#!/usr/bin/env python3
"""Check active NameNode capacity before writing HDFS memory fixtures."""

import argparse
import http.client
import json
import socket
import ssl
import sys
from urllib.parse import urlsplit
from xml.etree import ElementTree

from hdfs_memory_budget import (
    BASELINE_LARGE_BYTES,
    BASELINE_SETTINGS,
    BASELINE_SMALL_BYTES,
    GIB,
    SCALE_GIB_OPTIONS,
    SCALE_SMALL_BYTES,
)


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


def fetch(connection, path):
    connection.request("GET", path)
    response = connection.getresponse()
    if response.status != 200:
        raise ValueError(f"NameNode capacity endpoint returned HTTP {response.status}")
    limit = 2 * 1024 * 1024
    payload = response.read(limit + 1)
    if len(payload) > limit:
        raise ValueError("NameNode capacity response is too large")
    return payload


def jmx(connection, name):
    return json.loads(fetch(connection, f"/jmx?qry=Hadoop:service=NameNode,name={name}"))["beans"][0]


def conf(connection, name):
    root = ElementTree.fromstring(fetch(connection, f"/conf?name={name}"))
    return next((p.findtext("value", "") for p in root.findall("property") if p.findtext("name") == name), "")


def addresses(host):
    return {record[4][0] for record in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)}


def check_cluster(connection, target):
    if target.port is None:
        nameservices = {name.strip() for name in conf(connection, "dfs.nameservices").split(",")}
        if target.hostname not in nameservices:
            raise ValueError("NameNode capacity endpoint does not serve the HDFS run nameservice")
    else:
        status = jmx(connection, "NameNodeStatus")
        rpc = urlsplit("hdfs://" + status["HostAndPort"])
        if rpc.port != target.port or not addresses(rpc.hostname) & addresses(target.hostname):
            raise ValueError("NameNode capacity endpoint does not match the direct HDFS run address")


def read_capacity(connection, target):
    summary = jmx(connection, "FSNamesystem")
    if summary["tag.HAState"] != "active":
        raise ValueError("NameNode capacity endpoint is not active")
    check_cluster(connection, target)
    replication = int(conf(connection, "dfs.replication"))
    if target.hostname == "hdfscluster" and target.port is None and replication != 3:
        raise ValueError("hdfscluster memory acceptance requires three replicas")
    nodes = json.loads(jmx(connection, "NameNodeInfo")["LiveNodes"])
    node_remaining = {
        node["xferaddr"]: int(node["remaining"])
        for node in nodes.values()
        if node["adminState"] == "In Service" and int(node["volfails"]) == 0
    }
    return replication, list(node_remaining.values()), int(summary["CapacityRemaining"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale-gib", required=True, type=int, choices=SCALE_GIB_OPTIONS)
    parser.add_argument("--hdfs-root", required=True, type=urlsplit)
    parser.add_argument("--ca-file")
    parser.add_argument("jmx_urls", nargs="+", type=urlsplit)
    args = parser.parse_args()
    if args.hdfs_root.scheme != "hdfs" or not args.hdfs_root.hostname or args.hdfs_root.password is not None:
        parser.error("expected an explicit password-free HDFS run root")
    # Like the existing HDFS lab readiness probe, support the lab's self-signed
    # HTTPS endpoints. The NameNode capacity requests carry no credentials.
    context = ssl.create_default_context(cafile=args.ca_file) if args.ca_file else ssl._create_unverified_context()
    for endpoint in args.jmx_urls:
        if (endpoint.scheme != "https" or not endpoint.hostname or endpoint.username is not None
                or endpoint.path not in ("", "/") or endpoint.query or endpoint.fragment):
            parser.error("expected HTTPS NameNode JMX origins without credentials")
        connection = http.client.HTTPSConnection(endpoint.hostname, endpoint.port, timeout=5, context=context)
        try:
            capacity = read_capacity(connection, args.hdfs_root)
        except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, IndexError,
                ElementTree.ParseError) as error:
            print(f"NameNode capacity at {endpoint.hostname} unavailable: {error}", file=sys.stderr)
            continue
        finally:
            connection.close()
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
