#!/usr/bin/env bash
# wa-notify-watch: zero-token screen of the wa local notification queue
# + daemon watchdog. Poll every ~90s from a hook.
# - New queue entries past the watermark -> wake with them as payload.
# - watchdog.py checks heartbeat/process health each poll: daemon
#   dead, heartbeat >5 min stale/unreadable, or connected=false
#   >10 min -> auto-restart (a live-but-hung holder is stopped
#   first; run.sh start alone is a no-op while a holder lives).
#   Cooldown 5 min, max 3/hour, then gave-up backoff with periodic
#   re-alerts. A single clean self-heal stays silent; restart
#   failure, repeated flapping, give-up, or a terminal stop
#   (logged out / forbidden / replaced - never auto-restarted)
#   wakes, and terminal/gave-up re-wake every few hours while the
#   condition persists. A missing/failed watchdog.py also alerts
#   instead of silently disabling supervision; synthetic alerts
#   (missing/failed watchdog, unreadable state) dedupe on the
#   marker file but re-alert every WA_WATCHDOG_REALERT_SECS
#   (default 3h) while the condition persists.
# - "Supposed to be running" = data/watch.pid exists (run.sh start)
#   or a live watch.lock holder; a stale lock from a dead holder
#   does not count, and run.sh stop removes watch.pid plus any
#   stale lock, so stop really stops supervision. After a VM
#   reboot watch.pid survives, so the first poll restarts the daemon.
# - Otherwise silent. Watermark advances only before a wake.
#
# Env: WA_HOME (install dir, default ~/.wa), WA_DATA (default
# $WA_HOME/data), WA_WATCHDOG (default $WA_HOME/watchdog.py).
# NOTE: WA_HOME here is the install dir, but wa.js historically
# took WA_HOME as its data dir - watchdog.py strips WA_HOME and
# sets WA_DATA for its restart child, and wa.js prefers WA_DATA,
# so this hook environment cannot point a restarted daemon at
# the install root as its data dir.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

WA_HOME="${WA_HOME:-$HOME/.wa}"
DATA_DIR="${WA_DATA:-$WA_HOME/data}"
QUEUE="$DATA_DIR/notifications.jsonl"
WATERMARK="$DATA_DIR/notify-watermark"
WATCHDOG="${WA_WATCHDOG:-$WA_HOME/watchdog.py}"

# Watchdog first: if the daemon is down, restart it before reading
# the queue, so notifications it writes on startup are not missed
# until the next poll. A watchdog failure must not break queue
# screening - it degrades to an alert payload instead.
wd='{"action":"missing","alert":true,"alert_key":"watchdog_missing","reason":"watchdog.py not found; daemon supervision is OFF"}'
if [ -f "$WATCHDOG" ]; then
  # Timeout must exceed the watchdog's worst case (stop hung
  # holder TERM 10s + KILL 5s, restart command 60s, verify 20s
  # = ~95s + overhead), or the hook kills it mid-restart. The
  # daemon itself is setsid'd by run.sh and the restart command
  # runs in its own session, so even a timeout kill here does
  # not take the just-started daemon down.
  wd=$(WA_HOME="$WA_HOME" WA_DATA="$DATA_DIR" \
       timeout 150 python3 "$WATCHDOG" 2>/dev/null) \
    || wd='{"action":"watchdog_failed","alert":true,"alert_key":"watchdog_failed","reason":"watchdog.py exited non-zero or timed out"}'
fi

out=$(python3 - "$QUEUE" "$WATERMARK" "$wd" <<'PYEOF'
import json, sys
queue, wm_file, wd_raw = sys.argv[1:4]
try:
    lines = open(queue, encoding='utf-8').read().splitlines()
except FileNotFoundError:
    lines = []
try:
    wm = int(open(wm_file).read().strip() or 0)
except Exception:
    wm = 0
if wm > len(lines):  # queue rotated/truncated: restart from 0
    wm = 0
new = []
for line in lines[wm:]:
    line = line.strip()
    if not line:
        continue
    try:
        new.append(json.loads(line))
    except Exception:
        new.append({"type": "unparsed", "text": line})
try:
    watchdog = json.loads(wd_raw)
except Exception:
    watchdog = {"action": "watchdog_unparsed", "alert": True}
print(json.dumps({"new_count": len(new), "entries": new,
                  "queue_lines": len(lines),
                  "watchdog": watchdog}, ensure_ascii=False))
PYEOF
) || { log "check_failed" '{}'; silent "check failed" '{}'; exit 0; }

count=$(printf '%s' "$out" | python3 -c 'import json,sys; print(json.load(sys.stdin)["new_count"])')
wd_alert=$(printf '%s' "$out" | python3 -c 'import json,sys; print(1 if json.load(sys.stdin).get("watchdog",{}).get("alert") else 0)')
# watchdog.py dedupes/periodically re-alerts its own alerts; this
# marker dedupes synthetic alerts (missing/failed watchdog, state
# unreadable) that watchdog.py itself cannot dedupe. Dedupe on the
# stable alert_key, not the whole JSON (ages/timestamps vary per
# poll and would defeat dedupe). The marker clears on the first
# non-alert poll, so watchdog.py periodic re-alerts still wake.
# A synthetic alert that persists re-alerts every
# WA_WATCHDOG_REALERT_SECS (default 3h) by marker mtime, instead
# of waking once and then going permanently silent.
WD_MARKER="$DATA_DIR/watchdog-hook-alerted"
REALERT_SECS="${WA_WATCHDOG_REALERT_SECS:-10800}"
case "$REALERT_SECS" in ''|*[!0-9]*) REALERT_SECS=10800 ;; esac
wd_key=$(printf '%s' "$wd" | python3 -c 'import json,sys; w=json.load(sys.stdin); print(w.get("alert_key") or (str(w.get("action")) + ":" + str(w.get("reason"))))' 2>/dev/null || echo unparsed)
if [ "$wd_alert" = "1" ]; then
  marker_age=$(python3 -c 'import os,sys,time; print(int(time.time()-os.path.getmtime(sys.argv[1])))' "$WD_MARKER" 2>/dev/null || echo -1)
  if [ "$count" -eq 0 ] && [ -f "$WD_MARKER" ] \
     && [ "$(cat "$WD_MARKER")" = "$wd_key" ] \
     && [ "$marker_age" -ge 0 ] && [ "$marker_age" -lt "$REALERT_SECS" ]; then
    wd_alert=0
  else
    printf '%s' "$wd_key" > "$WD_MARKER"
  fi
else
  rm -f "$WD_MARKER"
fi
if [ "$count" -gt 0 ] || [ "$wd_alert" = "1" ]; then
  if [ "$count" -gt 0 ]; then
    total=$(printf '%s' "$out" | python3 -c 'import json,sys; print(json.load(sys.stdin)["queue_lines"])')
    printf '%s\n' "$total" > "$WATERMARK"
  fi
  wake "wa whatsapp notification" "$out"
else
  silent "no new wa notifications" "$out"
fi
