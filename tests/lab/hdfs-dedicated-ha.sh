#!/usr/bin/env bash
# Sourced only by the dedicated lab controller. The shared tunnel never loads this file.
ha_ssh() {
  local budget="$1" login="$2"
  shift 2
  timeout --kill-after=2s "${budget}s" ssh -o BatchMode=yes -o StrictHostKeyChecking=yes \
    -o ConnectTimeout=5 -i "$LAB_SSH_KEY" -- "$login" "$@"
}

ha_node() {
  local key="LAB_HDFS_HA_NAMENODE${1}_${2}"
  printf '%s' "${!key}"
}

ha_check_node() {
  local n="$1" host name config
  host="$(ha_node "$n" HOST)"
  name="$(ha_node "$n" NAME)"
  config="$(ha_ssh 30 "$LAB_ROOT_SSH_USER@$LAB_HDFS_PVE_HOST" "qm config '$(ha_node "$n" VMID)'")" || return 1
  grep -Fxq "name: $name" <<<"$config" || return 1
  grep -Eq "^ipconfig0: .*ip=${host//./\\.}/" <<<"$config" || return 1
  ha_ssh 30 "$LAB_HDFS_SSH_USER@$host" \
    "test \"\$(hostname)\" = '$name' && sudo -n systemctl cat hadoop-namenode.service hadoop-zkfc.service >/dev/null"
}

ha_admin() {
  local budget="$1" n="$2"
  shift 2
  ha_ssh "$budget" "$LAB_HDFS_SSH_USER@$(ha_node "$n" HOST)" \
    "sudo -n -u hdfs env JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 HADOOP_CONF_DIR=/etc/hadoop HADOOP_LOG_DIR=/var/log/hadoop bash -se -- $*" <<'REMOTE'
set -eu
cache="$(mktemp -d)"
export KRB5CCNAME="FILE:$cache/ticket"
trap 'kdestroy >/dev/null 2>&1 || true; rmdir "$cache" || true' EXIT
hdfs=/opt/hadoop/bin/hdfs
nameservice="$("$hdfs" getconf -confKey dfs.nameservices)"
[[ "$nameservice" == hdfs-ha ]]
principal="$("$hdfs" getconf -confKey dfs.namenode.kerberos.principal)"
kinit -kt /etc/security/keytabs/hdfs.service.keytab "$principal"
"$hdfs" haadmin -ns hdfs-ha "$@"
REMOTE
}

ha_pair() {
  local end="${1:-}" n remaining budget=30
  local -a states
  for n in 1 2; do
    if [[ -n "$end" ]]; then
      remaining=$((end - SECONDS))
      (( remaining > 0 )) || return 1
      budget=$((remaining < 30 ? remaining : 30))
    fi
    states[n]="$(ha_admin "$budget" "$n" -getServiceState "nn$n")" || return 1
  done
  case "${states[1]}:${states[2]}" in
    active:standby) echo nn1 ;;
    standby:active) echo nn2 ;;
    *) return 1 ;;
  esac
}

ha_check_service_target() {
  local n="$1" gate_mode="$2"
  [[ "$n" == 1 || "$n" == 2 ]] || return 2
  timeout --kill-after=2s 30s python3 tests/hdfs_dedicated_gate.py "$run_id" "$gate_mode" || return 2
  ha_check_node "$n"
}

ha_start() {
  local n="$1" host
  ha_check_service_target "$n" --restore-only || return 1
  host="$(ha_node "$n" HOST)" || return 1
  ha_ssh 30 "$LAB_HDFS_SSH_USER@$host" "sudo -n systemctl start hadoop-namenode.service" || return 1
  ha_ssh 30 "$LAB_HDFS_SSH_USER@$host" 'sudo -n systemctl reset-failed hadoop-zkfc.service; sudo -n systemctl start hadoop-zkfc.service'
}

ha_wait_pair() {
  local end=$((SECONDS + 120)) current remaining
  while (( SECONDS < end )); do
    if current="$(ha_pair "$end")" && (( SECONDS < end )) && [[ -z "${1:-}" || "$current" == "$1" ]]; then
      echo "$current"
      return 0
    fi
    remaining=$((end - SECONDS))
    (( remaining > 0 )) || break
    sleep "$((remaining < 2 ? remaining : 2))"
  done
  return 1
}

ha_restore() {
  local original current peer
  [[ -f "$restore_file" ]] || return 0
  original="$(<"$restore_file")"
  [[ "$original" == nn1 || "$original" == nn2 ]] || return 2
  peer=$((3 - ${original#nn}))
  ha_start "${original#nn}" || return 1
  # Restart the original even if the peer has drifted. Recovery can run in
  # a fresh process, so verify the peer before using its admin credentials.
  ha_check_node "$peer" || return 1
  current="$(ha_wait_pair)" || return 1
  if [[ "$current" != "$original" ]]; then
    ha_admin 30 "$peer" -failover "$current" "$original" || return 1
  fi
  ha_wait_pair "$original" >/dev/null || return 1
  # The EXIT trap calls this under `ha_restore || cleanup_status=1`, where errexit
  # is suspended, so the unlink status must be checked explicitly.
  unlink "$restore_file" || {
    echo "Cannot clear the HA restore receipt $restore_file" >&2
    return 1
  }
  echo "Dedicated HA restored $original and verified active/standby"
}

ha_stop_active() {
  local original="$1" current host
  [[ "$original" == nn1 || "$original" == nn2 ]] || return 2
  ha_check_service_target "${original#nn}" --switch || return 1
  host="$(ha_node "${original#nn}" HOST)" || return 1
  # No receipt until every check passes. A failed SSH stop may already have
  # changed the service, so record the recovery target before sending it.
  current="$(ha_pair)" || return 1
  [[ "$current" == "$original" ]] || return 1
  kill -0 "$observer_pid" 2>/dev/null || return 1
  (set -C; printf '%s\n' "$original" >"$restore_file") || return 1
  ha_ssh 30 "$LAB_HDFS_SSH_USER@$host" "sudo -n systemctl stop hadoop-namenode.service"
}
