"""Read the HDFS client settings used to scope lab operations."""
import re
from pathlib import Path
from urllib.parse import urlsplit
from xml.etree import ElementTree


def client_settings(directory):
    # Match HdfsConfig::settings file order and whitespace normalization.
    # A later file may override an earlier file, but ambiguous definitions
    # within one file must not select a different cluster at cleanup time.
    settings = {}
    for filename in ("core-site.xml", "hdfs-site.xml"):
        path = Path(directory) / filename
        if not path.exists():
            continue
        current = {}
        for prop in ElementTree.parse(path).findall("property"):
            name = prop.findtext("name", "").strip()
            if name not in ("dfs.nameservices", "dfs.replication") and not name.startswith(
                ("dfs.ha.namenodes.", "dfs.namenode.rpc-address.")
            ):
                continue
            value = prop.findtext("value", "").strip()
            if name in current and current[name] != value:
                raise ValueError(f"conflicting {name} in {filename}")
            current[name] = value
        settings.update(current)
    return settings


def ha_rpc_endpoints(settings, service):
    # hdfs-native uses each comma-separated ID verbatim in the RPC property key.
    nodes = settings.get(f"dfs.ha.namenodes.{service}", "").split(",")
    if len(set(nodes)) != len(nodes) or any(not node or node.strip() != node for node in nodes):
        raise ValueError("invalid or duplicate HA NameNode ID")
    endpoints = {}
    for node in nodes:
        address = settings.get(f"dfs.namenode.rpc-address.{service}.{node}", "")
        if not re.fullmatch(r"(?:\[[^\]]+\]|[^:/?#@\s]+):[0-9]+", address):
            raise ValueError("invalid HA NameNode RPC address")
        endpoint = urlsplit("hdfs://" + address)
        if not endpoint.hostname or not endpoint.port:
            raise ValueError("missing HA NameNode RPC address or port")
        endpoints[node] = (endpoint.hostname, endpoint.port)
    return endpoints
