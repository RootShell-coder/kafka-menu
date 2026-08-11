#!/usr/bin/env bash
set -euo pipefail

restart_marker=/tmp/kafkamenu-connect-restart
/usr/local/bin/kafkamenu-connect-installer &
installer_pid=$!
trap 'kill "$installer_pid" 2>/dev/null || true' EXIT TERM INT

while true; do
  rm -f "$restart_marker"
  /etc/confluent/docker/run &
  connect_pid=$!
  restart_requested=false
  while kill -0 "$connect_pid" 2>/dev/null; do
    if [[ -f "$restart_marker" ]]; then
      restart_requested=true
      rm -f "$restart_marker"
      kill -TERM "$connect_pid" 2>/dev/null || true
      break
    fi
    sleep 1
  done
  set +e
  wait "$connect_pid"
  status=$?
  set -e
  if [[ "$restart_requested" == true ]]; then
    sleep 2
    continue
  fi
  exit "$status"
done
