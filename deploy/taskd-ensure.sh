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

LOCK_DIR=""
USING_FLOCK=0
release_lock() {
  if [ -n "${LOCK_DIR}" ]; then
    rmdir "${LOCK_DIR}" 2>/dev/null || true
    LOCK_DIR=""
  fi
}

acquire_lock() {
  mkdir -p "$(dirname "${LOCK_FILE}")" 2>/dev/null || true
  if command -v flock >/dev/null 2>&1; then
    exec 9>"${LOCK_FILE}"
    if ! flock -n 9; then
      exit 0
    fi
    USING_FLOCK=1
  else
    # Fallback atomic lock for macOS/BSD where flock is unavailable
    local dir="${LOCK_FILE}.d"
    if ! mkdir "${dir}" 2>/dev/null; then
      exit 0
    fi
    LOCK_DIR="${dir}"
    trap release_lock EXIT
  fi
}

find_running_pid() {
  if [ -f "${PID_FILE}" ]; then
    local pid
    pid="$(cat "${PID_FILE}" 2>/dev/null || true)"
    if [ -n "${pid}" ] && kill -0 "${pid}" 2>/dev/null; then
      if ps -p "${pid}" -o comm= 2>/dev/null | grep -qi "taskd"; then
        echo "${pid}"
        return 0
      fi
    fi
  fi

  # Recover live process if PID file is missing or stale (use -eww to avoid truncating long paths)
  local matched_pid
  matched_pid="$(ps -eww -o pid=,args= 2>/dev/null | awk -v bin="${BIN}" -v cfg="${CONFIG}" '
    $2 == bin && index($0, cfg) > 0 {
      print $1
      exit
    }
  ' || true)"
  if [ -n "${matched_pid}" ] && ps -p "${matched_pid}" >/dev/null 2>&1; then
    echo "${matched_pid}"
    return 0
  fi
  return 1
}

acquire_lock

LIVE_PID="$(find_running_pid || true)"
if [ -n "${LIVE_PID}" ]; then
  FILE_PID=""
  if [ -f "${PID_FILE}" ]; then
    FILE_PID="$(cat "${PID_FILE}" 2>/dev/null || true)"
  fi
  if [ "${FILE_PID}" != "${LIVE_PID}" ]; then
    mkdir -p "$(dirname "${PID_FILE}")" 2>/dev/null || true
    printf '%s\n' "${LIVE_PID}" > "${PID_FILE}" 2>/dev/null || true
  fi
  exit 0
fi

mkdir -p "$(dirname "${PID_FILE}")" "$(dirname "${LOG_FILE}")" 2>/dev/null || true
# Close flock fd 9 in the child so the long-running daemon never holds the watchdog lock.
if [ "${USING_FLOCK}" = "1" ]; then
  nohup "${BIN}" -config "${CONFIG}" >> "${LOG_FILE}" 2>&1 < /dev/null 9>&- &
else
  nohup "${BIN}" -config "${CONFIG}" >> "${LOG_FILE}" 2>&1 < /dev/null &
fi
NEW_PID=$!
printf '%s\n' "${NEW_PID}" > "${PID_FILE}"
sleep 0.6
if kill -0 "${NEW_PID}" 2>/dev/null; then
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] started taskd pid=${NEW_PID}"
else
  if [ -f "${PID_FILE}" ] && [ "$(cat "${PID_FILE}" 2>/dev/null || true)" = "${NEW_PID}" ]; then
    rm -f "${PID_FILE}"
  fi
  echo "[$(date '+%Y-%m-%d %H:%M:%S')] failed to start taskd (see ${LOG_FILE})" >&2
  exit 1
fi
