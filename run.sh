#!/bin/bash
# start/stop/status wrapper for `wa watch` daemon
# The daemon's own lock (data/watch.lock, JSON {pid,...} or legacy bare
# pid) is the source of truth (N11); data/watch.pid only records that
# the daemon is *supposed* to be running (hook heartbeat check, N4)
# and is removed by stop.
cd "$(dirname "$0")" || exit 1
mkdir -p data
chmod 700 data 2>/dev/null || true
PID_FILE="data/watch.pid"
LOCK_FILE="data/watch.lock"

lock_pid() {
  [ -f "$LOCK_FILE" ] || return 1
  python3 - "$LOCK_FILE" <<'PY' 2>/dev/null
import json, sys
raw = open(sys.argv[1]).read().strip()
try:
    print(json.loads(raw)["pid"])
except Exception:
    print(int(raw))
PY
}
alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }

case "$1" in
  start)
    pid="$(lock_pid || true)"
    if alive "$pid"; then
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
      if [ "$(lock_pid || true)" = "$child" ]; then break; fi
    done
    echo "$child" > "$PID_FILE"
    echo "started (pid $child), log: $(pwd)/data/wa.log"
    ;;
  stop)
    pid="$(lock_pid || true)"
    if ! alive "$pid"; then pid="$(cat "$PID_FILE" 2>/dev/null || true)"; fi
    if alive "$pid"; then
      kill "$pid" && echo "stopped (pid $pid)"
    else
      echo "not running"
    fi
    rm -f "$PID_FILE"
    ;;
  status)
    pid="$(lock_pid || true)"
    if alive "$pid"; then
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
