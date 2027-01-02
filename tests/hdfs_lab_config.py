"""Read the HDFS client settings used to scope lab operations."""
import re
import socket
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree


RESOLVE_NEEDED = "dfs.client.failover.resolve-needed."
USE_FQDN = "dfs.client.failover.resolver.useFQDN."


def addresses(host):
    return {record[4][0] for record in socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)}


def client_settings(directory, *, topology_only=False):
    # Match HdfsConfig::settings file order and whitespace normalization.
    # A later file may override an earlier file, but ambiguous definitions
    # within one file must not select a different cluster at cleanup time.
    # Fixed-IP VM recovery and run-root construction need only the topology.
    # Client-only settings must not prevent restarting a stopped NameNode.
    settings = {} if topology_only else _native_defaults(directory)
    for filename in ("core-site.xml", "hdfs-site.xml"):
        path = Path(directory) / filename
        if not path.exists():
            continue
        current = {}
        # quick-xml deserializes each element by its local name.
        for prop in ElementTree.parse(path).findall("{*}property"):
            name = prop.findtext("{*}name", "").strip()
            topology = name == "dfs.nameservices" or name.startswith(
                ("dfs.ha.namenodes.", "dfs.namenode.rpc-address.")
            )
            client = name == "dfs.replication" or name.startswith((RESOLVE_NEEDED, USE_FQDN))
            if not topology and (topology_only or not client):
                continue
            value = prop.findtext("{*}value", "").strip()
            if name in current and current[name] != value:
                raise ValueError(f"conflicting {name} in {filename}")
            current[name] = value
        settings.update(current)
    return settings


def _native_defaults(directory):
    # ClientBuilder loads native defaults first, then applies core/hdfs
    # overrides independently for each key. Topology must still be explicit.
    settings = {}
    for filename in ("yarn-site.xml", "mapred-site.xml"):
        path = Path(directory) / filename
        if not path.exists():
            continue
        # roxmltree reads only the first text child, preserving whitespace
        # for booleans. Only replication() trims ASCII whitespace.
        parser = ElementTree.XMLParser(target=ElementTree.TreeBuilder(
            insert_comments=True, insert_pis=True,
        ))
        root = ElementTree.parse(path, parser=parser).getroot()
        if root.tag.split("}")[-1] != "configuration":
            continue
        for prop in root.findall("{*}property"):
            name = prop.findtext("{*}name", "")
            value = prop.findtext("{*}value")
            if not value:
                continue
            if name == "dfs.replication":
                settings[name] = value.strip(" \t\n\r\f")
            elif name.startswith((RESOLVE_NEEDED, USE_FQDN)):
                settings[name] = value
    return settings


def eager_rpc_resolution(settings, service):
    return settings.get(RESOLVE_NEEDED + service, "false").lower() == "true"


def rpc_addresses(host, *, eager):
    try:
        return addresses(host)
    except socket.gaierror as error:
        # hdfs-native resolves every RPC URL before it tries any peer in eager mode.
        if eager:
            raise ValueError(f"cannot resolve HA RPC host {host}") from error
        return set()


def ha_rpc_endpoints(settings, service, *, hosts_only=False):
    # With both flags enabled hdfs-native replaces each IP with its PTR name.
    # Checking the original address cannot establish where that name connects.
    if (eager_rpc_resolution(settings, service)
            and settings.get(USE_FQDN + service, "true").lower() == "true"):
        raise ValueError(f"cannot verify HA RPC targets with {RESOLVE_NEEDED}{service} and useFQDN enabled")
    # hdfs-native uses each comma-separated ID verbatim in the RPC property key.
    nodes = settings.get(f"dfs.ha.namenodes.{service}", "").split(",")
    if len(set(nodes)) != len(nodes) or any(not node or node.strip() != node for node in nodes):
        raise ValueError("invalid or duplicate HA NameNode ID")
    endpoints = {}
    for node in nodes:
        address = settings.get(f"dfs.namenode.rpc-address.{service}.{node}", "")
        # Fixed-IP recovery needs a single unambiguous host, but never uses
        # the port. Only storage clients and pre-switch checks parse it.
        match = re.fullmatch(r"(\[[^\]]+\]|[^:/?#@\s]+)(?::([^:/?#@]*))?", address)
        if not match:
            raise ValueError("invalid HA NameNode RPC address")
        host, port = match.groups()
        if hosts_only:
            endpoints[node] = (urlsplit("hdfs://" + host).hostname, None)
            continue
        if not re.fullmatch(r"[0-9]+", port or ""):
            raise ValueError("invalid HA NameNode RPC port")
        endpoint = urlsplit("hdfs://" + address)
        if not endpoint.hostname or not endpoint.port:
            raise ValueError("missing HA NameNode RPC address or port")
        endpoints[node] = (endpoint.hostname, endpoint.port)
    return endpoints
