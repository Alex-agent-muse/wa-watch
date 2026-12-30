#!/bin/bash
# start/stop/status wrapper for `wa watch` daemon
# The daemon's own lock (data/watch.lock, JSON {pid,...} or legacy bare
# pid) is the source of truth (N11); data/watch.pid only records that
# the daemon is *supposed* to be running (hook heartbeat check, N4)
# and is removed by stop.
# Identity checks: a recorded pid is only signalled / counted as
# running if it is alive AND, when the lock recorded procStart, the
# process start-time still matches (pid reuse must not get an
# unrelated process killed, nor count as "already running"). The
# watch.pid fallback in stop has no procStart, so it additionally
# requires the cmdline to look like the wa daemon.
cd "$(dirname "$0")" || exit 1
mkdir -p data
chmod 700 data 2>/dev/null || true
PID_FILE="data/watch.pid"
LOCK_FILE="data/watch.lock"

# Print "pid procStart command" from the lock (procStart/command may
# be "-" when absent), or nothing if there is no parseable lock.
lock_info() {
  [ -f "$LOCK_FILE" ] || return 1
  python3 - "$LOCK_FILE" <<'PY' 2>/dev/null
import json, sys
raw = open(sys.argv[1]).read().strip()
try:
    j = json.loads(raw)
    print(j["pid"], j.get("procStart") or "-", j.get("command") or "-")
except Exception:
    print(int(raw), "-", "-")
PY
}
alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }
proc_start() {
  python3 - "$1" <<'PY' 2>/dev/null
import sys
stat = open(f"/proc/{sys.argv[1]}/stat", "rb").read()
print(stat.rsplit(b")", 1)[1].split()[19].decode())
PY
}
# identity_ok <pid> <recorded-procStart-or->: alive and not reused.
identity_ok() {
  alive "$1" || return 1
  if [ -n "$2" ] && [ "$2" != "-" ]; then
    now_start="$(proc_start "$1" || true)"
    [ -z "$now_start" ] || [ "$now_start" = "$2" ] || return 1
  fi
  return 0
}
# Print the lock holder pid only if it is a live, non-reused process.
holder_pid() {
  read -r pid start _cmd <<EOF
$(lock_info || true)
EOF
  if [ -n "$pid" ] && identity_ok "$pid" "$start"; then echo "$pid"; fi
}

case "$1" in
  start)
    pid="$(holder_pid || true)"
    if [ -n "$pid" ]; then
      echo "already running (pid $pid)"; exit 0
    fi
    nohup node wa.js watch >> data/wa.log 2>&1 &
    child=$!
    # Verify it actually took the lock and stayed up (N11): a daemon
    # refused by the lock or bad rules must not report "started".
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      sleep 0.5
      if ! alive "$child"; then
        echo "watch failed to start (pid $child exited); last log lines:"
        tail -n 5 data/wa.log
        exit 1
      fi
      if [ "$(holder_pid || true)" = "$child" ]; then break; fi
    done
    echo "$child" > "$PID_FILE"
    echo "started (pid $child), log: $(pwd)/data/wa.log"
    ;;
  stop)
    read -r pid start _cmd <<EOF
$(lock_info || true)
EOF
    if [ -n "$pid" ] && identity_ok "$pid" "$start"; then
      kill "$pid" && echo "stopped (pid $pid)"
    else
      # Fallback: watch.pid. No procStart recorded there, so verify
      # the cmdline really is the wa daemon before signalling -
      # a reused pid must never be killed.
      pid="$(cat "$PID_FILE" 2>/dev/null || true)"
      if alive "$pid" && tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | grep -q "wa\.js"; then
        kill "$pid" && echo "stopped (pid $pid)"
      elif alive "$pid"; then
        echo "not running (watch.pid $pid is not the wa daemon; pid reused, not signalling)"
      else
        echo "not running"
      fi
    fi
    rm -f "$PID_FILE"
    ;;
  status)
    pid="$(holder_pid || true)"
    if [ -n "$pid" ]; then
      echo "watch running (pid $pid)"
    else
      echo "watch not running"
    fi
    if [ -f data/heartbeat ]; then
      echo "heartbeat: $(cat data/heartbeat)"
    fi
    node wa.js status
    ;;
  *) echo "usage: $0 {start|stop|status}"; exit 1 ;;
esac
