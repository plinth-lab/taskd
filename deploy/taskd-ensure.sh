#!/usr/bin/env bash
# Single-host process watchdog for environments without systemd/Supervisor.
# Crontab example:
#   * * * * * /usr/local/bin/taskd-ensure.sh >> /var/log/taskd-watch.log 2>&1
set -euo pipefail

BIN="${TASKD_BIN:-/usr/local/bin/taskd}"
CONFIG="${TASKD_CONFIG:-/etc/taskd/config.json}"
PID_FILE="${TASKD_PID_FILE:-/var/run/taskd.pid}"
LOG_FILE="${TASKD_LOG_FILE:-/var/log/taskd.log}"
LOCK_FILE="${TASKD_LOCK_FILE:-/tmp/taskd-ensure.lock}"

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
  exit 0
fi

if [ -f "${PID_FILE}" ]; then
  PID="$(cat "${PID_FILE}" 2>/dev/null || true)"
  if [ -n "${PID}" ] && kill -0 "${PID}" 2>/dev/null; then
    exit 0
  fi
fi

nohup "${BIN}" -config "${CONFIG}" >> "${LOG_FILE}" 2>&1 < /dev/null &
echo "$!" > "${PID_FILE}"
echo "[$(date '+%Y-%m-%d %H:%M:%S')] started taskd pid=$(cat "${PID_FILE}")"
