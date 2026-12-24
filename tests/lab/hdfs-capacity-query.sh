#!/bin/bash
# 供网关上的受限 SSH 身份读取 NameNode 容量信息。
set -euo pipefail

request="${SSH_ORIGINAL_COMMAND:-}"
case "${request%% *}" in
  nn1) address=10.30.3.160 ;;
  nn2) address=10.30.3.162 ;;
  *) exit 2 ;;
esac
case "${request#* }" in
  summary) path='/jmx?qry=Hadoop:service=NameNode,name=FSNamesystem' ;;
  nodes) path='/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo' ;;
  nameservices) path='/conf?name=dfs.nameservices' ;;
  replication) path='/conf?name=dfs.replication' ;;
  *) exit 2 ;;
esac

exec /usr/bin/curl --noproxy '*' --proto '=https' --insecure --fail --silent --show-error \
  --connect-timeout 2 --max-time 5 --max-filesize 2097152 "https://$address:9871$path"
