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

read_s3_credentials() {
  local host="$1" raw
  local -n pair="$2"
  if [[ -n "${LAB_S3_ACCESS_KEY:-}" || -n "${LAB_S3_SECRET_KEY:-}" ]]; then
    pair=("${LAB_S3_ACCESS_KEY:-}" "${LAB_S3_SECRET_KEY:-}")
  else
    raw="$(ssh_lab_root "$host" \
      ". /etc/default/rustfs && printf '%s\\n%s\\n' \"\$RUSTFS_ACCESS_KEY\" \"\$RUSTFS_SECRET_KEY\"")" || return 2
    mapfile -t pair <<<"$raw"
  fi
  if [[ "${#pair[@]}" != 2 || -z "${pair[0]}" || -z "${pair[1]}" ]]; then
    echo "Both LAB_S3_ACCESS_KEY and LAB_S3_SECRET_KEY are required" >&2
    return 2
  fi
}

s3_credentials_match() {
  local -n source_pair="$1" destination_pair="$2"
  [[ "${source_pair[0]}" == "${destination_pair[0]}" &&
     "${source_pair[1]}" == "${destination_pair[1]}" ]] || {
    echo "source and destination RustFS credentials differ" >&2
    return 2
  }
}

export_s3_credentials() {
  local -n pair="$1"
  export LAB_S3_ACCESS_KEY="${pair[0]}" LAB_S3_SECRET_KEY="${pair[1]}"

  # S3 lab traffic uses private data-plane addresses and must not traverse the
  # runner's optional outbound HTTP proxy.
  local lab_no_proxy="$LAB_SOURCE_DATA,$LAB_DEST_DATA,$LAB_WORKER_DATA"
  export no_proxy="${no_proxy:+$no_proxy,}$lab_no_proxy"
  export NO_PROXY="${NO_PROXY:+$NO_PROXY,}$lab_no_proxy"
}

# Single-endpoint callers pass their management host. Matrix callers need a shared pair.
require_s3_credentials() {
  local -a credentials other
  read_s3_credentials "${1:-$LAB_SOURCE_MGMT}" credentials || return 2
  if (( $# == 0 )); then
    read_s3_credentials "$LAB_DEST_MGMT" other || return 2
    s3_credentials_match credentials other || return 2
  fi
  export_s3_credentials credentials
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

# Both the contract trap and the workflow finalizer must query complete upload
# keys on servers that omit them from broader prefix listings.
s3_contract_key=objects/published.bin
standard_s3_contract_dir=s3-architecture
cleanup_s3_with_contract_uploads() {
  local endpoint="$1" bucket="$2" prefix="$3" relative_dir="$4"
  shift 4
  local base="${relative_dir:+$relative_dir/}"
  cleanup_s3_prefix "$endpoint" "$bucket" "$prefix" \
    --upload-key "$base$s3_contract_key" --upload-key "$base$s3_contract_key.restart" \
    --upload-key "${base}copy-target/$s3_contract_key" "$@"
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

require_hdfs_storage_target() {
  require_hdfs_run_available "$1" || return 1
  if [[ "${LAB_HDFS_MODE:-shared}" == dedicated ]]; then
    python3 tests/hdfs_dedicated_gate.py "$1" --storage-only || return 1
  fi
}

cleanup_hdfs_run_root() {
  require_hdfs_storage_target "$1" || return 1
  cargo test --test hdfs_native_contract nightly_lab_cleanup_confined_run_root -- \
    --ignored --exact --test-threads=1
}

prepare_hdfs_kerberos() {
  local run_id="$1"
  export LAB_HDFS_LOCATION LAB_HDFS_ADMIN_USER LAB_HDFS_CONFIG_DIR LAB_HDFS_KEYTAB
  require_hdfs_storage_target "$run_id" || return 1
  require_hdfs_kerberos_credentials
  isolate_hdfs_process_cache "$run_id"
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
  if [[ -v RUN_ID && "$run_id" != "$RUN_ID" ]]; then
    echo 'Run argument must match RUN_ID' >&2
    return 2
  fi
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
  validate_run_id "$run_id" || return 2
  PYTHONPATH="$(dirname "${BASH_SOURCE[0]}")/.." \
    python3 - "$LAB_HDFS_LOCATION" "$LAB_HDFS_ADMIN_USER" "$run_id" "$LAB_HDFS_CONFIG_DIR" \
    "${LAB_HDFS_BASE_PATH:-}" <<'PY'
import os
import sys
import urllib.parse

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
    from hdfs_lab_config import client_settings
    # Dedicated storage has its own preflight. Its launcher also constructs
    # this root for fixed-IP recovery when the client configuration is broken.
    dedicated = os.environ.get("LAB_HDFS_MODE") == "dedicated"
    settings = client_settings(config_dir, topology_only=dedicated) if config_dir else {}
    nameservices = {name.strip() for name in settings.get("dfs.nameservices", "").split(",")}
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
