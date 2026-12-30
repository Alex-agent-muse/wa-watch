#!/bin/bash
# start/stop/status wrapper for `wa watch` daemon
# The daemon's own lock (data/watch.lock, JSON {pid,...} or legacy bare
# pid) is the source of truth (N11); data/watch.pid only records that
# the daemon is *supposed* to be running (watchdog check, N4) and is
# removed by stop. Stop also removes a dead holder's stale lock, so
# neither file keeps the watchdog restarting a stopped daemon (the
# watchdog keys "supposed" off watch.pid or a *live* lock holder,
# never off a stale lock file alone).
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
alive() {
  [ -n "$1" ] || return 1
  kill -0 "$1" 2>/dev/null || return 1
  # A zombie still answers kill -0 but is dead (same check as
  # watchdog.py); without /proc, the kill -0 result stands.
  python3 - "$1" <<'PY' 2>/dev/null
import sys
try:
    stat = open(f"/proc/{sys.argv[1]}/stat", "rb").read()
except Exception:
    sys.exit(0)
sys.exit(1 if stat.rsplit(b")", 1)[1].split()[0] == b"Z" else 0)
PY
}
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
    # setsid: the daemon must not share the caller's process
    # group - a hook timeout killing the watchdog's group would
    # otherwise take the just-started daemon down with it.
    if command -v setsid >/dev/null 2>&1; then
      setsid nohup node wa.js watch >> data/wa.log 2>&1 &
    else
      nohup node wa.js watch >> data/wa.log 2>&1 &
    fi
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
    lock_raw="$(cat "$LOCK_FILE" 2>/dev/null || true)"
    read -r pid start _cmd <<EOF
$(lock_info || true)
EOF
    signalled=""
    if [ -n "$pid" ] && identity_ok "$pid" "$start"; then
      if kill "$pid"; then echo "stopped (pid $pid)"; signalled="$pid"; fi
    else
      # Fallback: watch.pid. No procStart recorded there, so verify
      # the cmdline really is the wa daemon before signalling -
      # a reused pid must never be killed.
      pid="$(cat "$PID_FILE" 2>/dev/null || true)"
      if alive "$pid" && tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | grep -q "wa\.js"; then
        if kill "$pid"; then echo "stopped (pid $pid)"; signalled="$pid"; fi
      elif alive "$pid"; then
        echo "not running (watch.pid $pid is not the wa daemon; pid reused, not signalling)"
      else
        echo "not running"
      fi
    fi
    # Give a signalled holder a moment to exit (and drop its own
    # lock) before deciding the lock is stale.
    if [ -n "$signalled" ]; then
      for _ in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25; do
        alive "$signalled" || break
        sleep 0.2
      done
    fi
    rm -f "$PID_FILE"
    # Remove a dead holder's stale lock: left behind, it must not
    # keep the watchdog treating the daemon as supposed-to-run
    # after an explicit stop. Only remove the exact lock content
    # seen at entry (a new daemon may have taken a fresh lock in
    # the meantime) and only when its holder is not a live,
    # non-reused process.
    if [ -f "$LOCK_FILE" ] && [ "$(cat "$LOCK_FILE" 2>/dev/null || true)" = "$lock_raw" ]; then
      read -r pid start _cmd <<EOF
$(lock_info || true)
EOF
      if [ -z "$pid" ] || ! identity_ok "$pid" "$start"; then
        rm -f "$LOCK_FILE"
      fi
    fi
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
