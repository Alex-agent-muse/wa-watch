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
#
# Env name collision (2026-12-30 incident): watchdog/hook define
# WA_HOME as the *install* dir and WA_DATA as the data dir, while
# wa.js historically took WA_HOME as the *data* dir. Passing the
# hook environment through a watchdog restart therefore started
# the daemon with data dir = install root (empty auth, no rules,
# lock/heartbeat in the wrong place) and verification failed.
# So: this wrapper owns the data dir via WA_DATA, exports it
# (absolute) for wa.js, and never passes WA_HOME to the daemon.
cd "$(dirname "$0")" || exit 1
DATA_DIR="${WA_DATA:-data}"
mkdir -p "$DATA_DIR"
chmod 700 "$DATA_DIR" 2>/dev/null || true
WA_DATA="$(cd "$DATA_DIR" && pwd)"
export WA_DATA
unset WA_HOME
PID_FILE="$DATA_DIR/watch.pid"
LOCK_FILE="$DATA_DIR/watch.lock"
LOG_FILE="$DATA_DIR/wa.log"
TERM_WAIT="${WA_STOP_TERM_SECS:-5}"
case "$TERM_WAIT" in ''|*[!0-9]*) TERM_WAIT=5 ;; esac
KILL_WAIT="${WA_STOP_KILL_SECS:-5}"
case "$KILL_WAIT" in ''|*[!0-9]*) KILL_WAIT=5 ;; esac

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

cmdline_is_wa() {
  tr '\0' ' ' < "/proc/$1/cmdline" 2>/dev/null | grep -q "wa\.js"
}
# wait_dead <pid> <recorded-procStart-or-> <secs>: 0 once the
# recorded identity is gone (dead, zombie, or pid reused).
wait_dead() {
  _n=$(( $3 * 5 ))
  while [ "$_n" -gt 0 ]; do
    identity_ok "$1" "$2" || return 0
    sleep 0.2
    _n=$(( _n - 1 ))
  done
  identity_ok "$1" "$2" && return 1 || return 0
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
      setsid nohup node wa.js watch >> "$LOG_FILE" 2>&1 &
    else
      nohup node wa.js watch >> "$LOG_FILE" 2>&1 &
    fi
    child=$!
    # Verify it actually took the lock and stayed up (N11): a daemon
    # refused by the lock or bad rules must not report "started".
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      sleep 0.5
      if ! alive "$child"; then
        echo "watch failed to start (pid $child exited); last log lines:"
        tail -n 5 "$LOG_FILE"
        exit 1
      fi
      if [ "$(holder_pid || true)" = "$child" ]; then break; fi
    done
    echo "$child" > "$PID_FILE"
    echo "started (pid $child), log: $WA_DATA/wa.log"
    ;;
  stop)
    lock_raw="$(cat "$LOCK_FILE" 2>/dev/null || true)"
    read -r pid start cmd <<EOF
$(lock_info || true)
EOF
    target=""; target_start="-"; via_lock=""
    if [ -n "$pid" ] && identity_ok "$pid" "$start"; then
      if [ -n "$cmd" ] && [ "$cmd" != "-" ] && [ "$cmd" != "watch" ]; then
        # Session lock held by wa login / status --online, not the
        # daemon: never signal it. The daemon is not running;
        # dropping watch.pid honours the stop intent (watchdog
        # will not restart the daemon once the session ends).
        rm -f "$PID_FILE"
        echo "not running (session lock held by wa $cmd, pid $pid; not signalling it)"
        exit 0
      fi
      target="$pid"; target_start="$start"; via_lock=1
    else
      # Fallback: watch.pid. No procStart recorded there, so verify
      # the cmdline really is the wa daemon before signalling -
      # a reused pid must never be killed. Also never signal the
      # pid a non-watch lock names, even via the fallback.
      fb_pid="$(cat "$PID_FILE" 2>/dev/null || true)"
      if alive "$fb_pid" && [ "$fb_pid" != "$pid" ] && cmdline_is_wa "$fb_pid"; then
        target="$fb_pid"
        target_start="$(proc_start "$fb_pid" || echo "-")"
      elif alive "$fb_pid"; then
        echo "not running (watch.pid $fb_pid is not the wa daemon; pid reused, not signalling)"
      else
        echo "not running"
      fi
    fi
    if [ -n "$target" ]; then
      # wa.js handles SIGTERM in JS: a deadlocked event loop never
      # receives it. TERM, wait, re-verify identity, then KILL -
      # and only report "stopped" once the process is actually
      # gone. Reporting stopped for a live hung holder (the old
      # behaviour) left the watchdog to KILL+restart it, undoing
      # the operator's stop.
      if ! kill "$target" 2>/dev/null; then
        echo "failed to stop (cannot signal pid $target)" >&2
        exit 1
      fi
      if ! wait_dead "$target" "$target_start" "$TERM_WAIT"; then
        if identity_ok "$target" "$target_start" \
           && { [ -n "$via_lock" ] || cmdline_is_wa "$target"; }; then
          kill -9 "$target" 2>/dev/null || true
        fi
        if ! wait_dead "$target" "$target_start" "$KILL_WAIT"; then
          echo "failed to stop (pid $target still alive after TERM+KILL; watch.pid/watch.lock left in place)" >&2
          exit 1
        fi
      fi
      echo "stopped (pid $target)"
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
    if [ -f "$DATA_DIR/heartbeat" ]; then
      echo "heartbeat: $(cat "$DATA_DIR/heartbeat")"
    fi
    node wa.js status
    ;;
  *) echo "usage: $0 {start|stop|status}"; exit 1 ;;
esac
