#!/usr/bin/env bash
set -euo pipefail

LAB_SSH_USER="${LAB_SSH_USER:-ci-runner}"
LAB_ROOT_SSH_USER="${LAB_ROOT_SSH_USER:-root}"
LAB_SSH_KEY="${LAB_SSH_KEY:-/home/github-runner/.ssh/terrasync_lab}"
LAB_SOURCE_MGMT="${LAB_SOURCE_MGMT:-10.131.9.12}"
LAB_DEST_MGMT="${LAB_DEST_MGMT:-10.131.9.13}"
LAB_WORKER_MGMT="${LAB_WORKER_MGMT:-10.131.9.14}"
LAB_SOURCE_DATA="${LAB_SOURCE_DATA:-10.10.1.12}"
LAB_DEST_DATA="${LAB_DEST_DATA:-10.10.1.13}"
LAB_WORKER_DATA="${LAB_WORKER_DATA:-10.10.1.14}"
LAB_NFS3_EXPORT="${LAB_NFS3_EXPORT:-/srv/nfs/v3}"
LAB_NFS40_DATA="${LAB_NFS40_DATA:-10.128.135.141}"
LAB_NFS40_EXPORT="${LAB_NFS40_EXPORT:-/labenv-nfs}"
LAB_NFS41_EXPORT="${LAB_NFS41_EXPORT:-/srv/nfs/v4}"
LAB_S3_BUCKET="${LAB_S3_BUCKET:-terrasync-ci}"
LAB_HDFS_LOCATION="${LAB_HDFS_LOCATION:-hdfs://root@10.131.9.30:9000/}"
LAB_HDFS_ADMIN_USER="${LAB_HDFS_ADMIN_USER:-hdfs/hdfs-namenode@HDFS.LOCAL}"
LAB_HDFS_CONFIG_DIR="${LAB_HDFS_CONFIG_DIR:-}"
LAB_HDFS_KEYTAB="${LAB_HDFS_KEYTAB:-}"
LAB_HDFS_NAMENODE_HOST="${LAB_HDFS_NAMENODE_HOST:-10.131.9.30}"
LAB_HDFS_NAMENODE_HTTPS_PORT="${LAB_HDFS_NAMENODE_HTTPS_PORT:-9871}"
LAB_HDFS_DATANODE1_HOST="${LAB_HDFS_DATANODE1_HOST:-10.131.9.31}"
LAB_HDFS_DATANODE2_HOST="${LAB_HDFS_DATANODE2_HOST:-10.131.9.32}"
LAB_HDFS_DATANODE1_DATA="${LAB_HDFS_DATANODE1_DATA:-10.10.1.31}"
LAB_HDFS_DATANODE2_DATA="${LAB_HDFS_DATANODE2_DATA:-10.10.1.32}"

load_s3_credentials_from_rustfs() {
  if [[ -n "${LAB_S3_ACCESS_KEY:-}" || -n "${LAB_S3_SECRET_KEY:-}" ]]; then
    return
  fi

  local -a source_credentials destination_credentials
  mapfile -t source_credentials < <(
    ssh_lab_root "$LAB_SOURCE_MGMT" \
      ". /etc/default/rustfs; printf '%s\\n%s\\n' \"\$RUSTFS_ACCESS_KEY\" \"\$RUSTFS_SECRET_KEY\""
  )
  mapfile -t destination_credentials < <(
    ssh_lab_root "$LAB_DEST_MGMT" \
      ". /etc/default/rustfs; printf '%s\\n%s\\n' \"\$RUSTFS_ACCESS_KEY\" \"\$RUSTFS_SECRET_KEY\""
  )
  [[ "${#source_credentials[@]}" == 2 && "${#destination_credentials[@]}" == 2 ]] || {
    echo "failed to load complete RustFS credentials" >&2
    return 2
  }
  [[ "${source_credentials[0]}" == "${destination_credentials[0]}" &&
    "${source_credentials[1]}" == "${destination_credentials[1]}" ]] || {
    echo "source and destination RustFS credentials differ" >&2
    return 2
  }
  export LAB_S3_ACCESS_KEY="${source_credentials[0]}"
  export LAB_S3_SECRET_KEY="${source_credentials[1]}"
}

require_s3_credentials() {
  load_s3_credentials_from_rustfs || return 2
  if [[ -z "${LAB_S3_ACCESS_KEY:-}" || -z "${LAB_S3_SECRET_KEY:-}" ]]; then
    echo "Both LAB_S3_ACCESS_KEY and LAB_S3_SECRET_KEY are required" >&2
    return 2
  fi

  # S3 lab traffic uses private data-plane addresses and must not traverse the
  # runner's optional outbound HTTP proxy.
  local lab_no_proxy="$LAB_SOURCE_DATA,$LAB_DEST_DATA,$LAB_WORKER_DATA"
  export no_proxy="${no_proxy:+$no_proxy,}$lab_no_proxy"
  export NO_PROXY="${NO_PROXY:+$NO_PROXY,}$lab_no_proxy"
}

# Callers supply a validated run prefix. Attempt both operations even after a partial failure.
cleanup_s3_prefix() {
  local helper status=0
  helper="$(dirname "${BASH_SOURCE[0]}")/s3_helper.py"
  local -a scope=(--endpoint "$1" --bucket "$2" --prefix "${3:?run prefix required}/")
  shift 3
  python3 "$helper" abort-multipart-prefix "${scope[@]}" "$@" || status=1
  python3 "$helper" delete-prefix "${scope[@]}" "$@" || status=1
  return "$status"
}

# Some S3 servers list multipart uploads only when Prefix is the entire object key.
cleanup_s3_contract() {
  local endpoint="$1" bucket="$2" prefix="$3" key="$4"
  shift 4
  # Small contract fixtures avoid bulk deletes that require legacy Content-MD5.
  cleanup_s3_prefix "$endpoint" "$bucket" "$prefix" --single-delete --upload-key "$key" \
    --upload-key "$key.restart" --upload-key "copy-target/$key" "$@"
}

require_hdfs_kerberos_credentials() {
  : "${LAB_HDFS_CONFIG_DIR:?LAB_HDFS_CONFIG_DIR is required}"
  : "${LAB_HDFS_KEYTAB:?LAB_HDFS_KEYTAB is required}"
  [[ -d "$LAB_HDFS_CONFIG_DIR" ]] || {
    echo "LAB_HDFS_CONFIG_DIR is not a readable directory" >&2
    return 2
  }
  [[ -r "$LAB_HDFS_KEYTAB" ]] || {
    echo "LAB_HDFS_KEYTAB is not readable" >&2
    return 2
  }
}

isolate_hdfs_process_cache() {
  local run_id="$1"
  local runtime_dir="${RUNNER_TEMP:-/tmp}"
  export KRB5CCNAME="FILE:$runtime_dir/data-mover-invalid-$run_id.ccache"
}

hdfs_restore_pending() {
  local home=~
  [[ -f "/tmp/data-mover-lab/$1/hdfs-fault/restore-required" ||
     -f "$home/.local/state/data-mover-hdfs-ha/$1" ]]
}

require_hdfs_run_available() {
  if hdfs_restore_pending "$1"; then
    echo "Restore HDFS services before reusing or cleaning run $1" >&2
    return 1
  fi
}

cleanup_hdfs_run_root() {
  require_hdfs_run_available "$1" || return 1
  cargo test --test hdfs_native_contract nightly_lab_cleanup_confined_run_root -- \
    --ignored --exact --test-threads=1
}

prepare_hdfs_kerberos() {
  local run_id="$1"
  require_hdfs_run_available "$run_id"
  require_hdfs_kerberos_credentials
  isolate_hdfs_process_cache "$run_id"
  export LAB_HDFS_LOCATION LAB_HDFS_ADMIN_USER LAB_HDFS_CONFIG_DIR LAB_HDFS_KEYTAB KRB5CCNAME
}

ssh_lab() {
  local host="$1"
  shift
  local -a identity=()
  [[ -r "$LAB_SSH_KEY" ]] && identity=(-i "$LAB_SSH_KEY")
  ssh "${identity[@]}" \
    -o BatchMode=yes \
    -o ConnectTimeout=10 \
    -o StrictHostKeyChecking=accept-new \
    "$LAB_SSH_USER@$host" "$@"
}

ssh_lab_root() {
  local host="$1"
  shift
  local -a identity=()
  [[ -r "$LAB_SSH_KEY" ]] && identity=(-i "$LAB_SSH_KEY")
  ssh "${identity[@]}" \
    -o BatchMode=yes \
    -o ConnectTimeout=10 \
    -o StrictHostKeyChecking=accept-new \
    "$LAB_ROOT_SSH_USER@$host" "$@"
}

record_nfs40_mount() {
  local receipt="$1" mount_url="$2" pending
  pending="$(mktemp "${receipt}.XXXXXXXX")" || return 1
  # Publish a complete receipt without overwriting an earlier or concurrent run.
  if printf '%s\n' "$mount_url" >"$pending" &&
     { ln -T -- "$pending" "$receipt" 2>/dev/null ||
       { [[ -f "$receipt" && ! -L "$receipt" ]] && cmp -s -- "$pending" "$receipt"; }; }; then
    unlink "$pending"
  else
    unlink "$pending"
    echo "Cannot record NFSv4.0 target or previous target differs; reconcile the original run first" >&2
    return 1
  fi
}

nfs40_mount_url() {
  printf 'nfs://%s%s?version=4.0&noresvport=true&uid=0&gid=0' "$LAB_NFS40_DATA" "$LAB_NFS40_EXPORT"
}

validate_run_id() {
  local run_id="$1"
  [[ "$run_id" =~ ^(nightly|release)-[A-Za-z0-9._-]{1,80}$ ]] || {
    echo "unsafe run id: $run_id" >&2
    return 2
  }
  [[ "$run_id" != *..* ]] || {
    echo "unsafe run id: $run_id" >&2
    return 2
  }
}

hdfs_run_root() {
  local run_id="$1"
  validate_run_id "$run_id"
  python3 - "$LAB_HDFS_LOCATION" "$LAB_HDFS_ADMIN_USER" "$run_id" "$LAB_HDFS_CONFIG_DIR" \
    "${LAB_HDFS_BASE_PATH:-}" <<'PY'
import pathlib
import re
import sys
import urllib.parse
import xml.etree.ElementTree as ET

location, admin_user, run_id, config_dir, base_path = sys.argv[1:]
parsed = urllib.parse.urlsplit(location)
if (
    parsed.scheme != "hdfs"
    or parsed.password is not None
    or parsed.hostname is None
    or parsed.query
    or parsed.fragment
):
    raise SystemExit("LAB_HDFS_LOCATION must be an explicit password-free HDFS URL")
if parsed.port is None:
    # A configured HA nameservice has no port. Preserve it so the client uses
    # its failover addresses and the cluster's Kerberos service principal.
    site = pathlib.Path(config_dir) / "hdfs-site.xml"
    nameservices = set()
    if config_dir and site.is_file():
        for prop in ET.parse(site).getroot().findall("property"):
            if prop.findtext("name") == "dfs.nameservices":
                nameservices.update(
                    name.strip() for name in (prop.findtext("value") or "").split(",")
                )
    if parsed.hostname not in nameservices:
        raise SystemExit("port-free HDFS URL must name a configured HA nameservice")
kind = run_id.split("-", 1)[0]
if kind not in {"nightly", "release"}:
    raise SystemExit("invalid HDFS lab run kind")
shared_cluster = parsed.hostname == "hdfscluster" and parsed.port is None
expected_base = "/tmp/terrasync-nightly/terrasync-lab-ci" if shared_cluster else ""
if base_path != expected_base:
    raise SystemExit("LAB_HDFS_BASE_PATH must match the configured HDFS lab cluster")
user = urllib.parse.quote(admin_user, safe="")
host = f"[{parsed.hostname}]" if ":" in parsed.hostname else parsed.hostname
root = f"{base_path or '/tmp'}/data-mover-{kind}/{run_id}/hdfs"
authority = f"{host}:{parsed.port}" if parsed.port is not None else host
print(f"hdfs://{user}@{authority}{root}")
PY
}
