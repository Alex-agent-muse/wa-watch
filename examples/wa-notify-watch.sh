#!/usr/bin/env bash
# wa-notify-watch: zero-token screen of the wa local notification queue.
# New entries past the watermark -> wake Muse with them as payload.
# No new entries -> silent. Watermark advances only after successful output.
# Heartbeat (N4/R7): watch is "supposed to be running" iff
# data/watch.lock exists (the daemon's own lock - works for run.sh,
# direct `node wa.js watch`, and systemd alike; a clean stop removes
# it). Wake with heartbeat_alert - once per episode - when the lock
# holder is dead, data/heartbeat is >5 min old, or the heartbeat
# says connected=false for >5 min. Watermark mechanism untouched.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

DATA_DIR="${WA_DATA:-$HOME/.wa/data}"
QUEUE="$DATA_DIR/notifications.jsonl"
WATERMARK="$DATA_DIR/notify-watermark"
HEARTBEAT="$DATA_DIR/heartbeat"
LOCK_FILE="$DATA_DIR/watch.lock"
ALERTED="$DATA_DIR/heartbeat-alerted"

out=$(python3 - "$QUEUE" "$WATERMARK" "$HEARTBEAT" "$LOCK_FILE" "$ALERTED" <<'PYEOF'
import json, os, sys, time
queue, wm_file, heartbeat, lock_file, alerted_file = sys.argv[1:6]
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

# Heartbeat staleness (R7): only when watch should be running,
# i.e. the daemon lock exists. Lock holder dead = daemon died
# without cleanup. Fresh heartbeat but connected=false for >5 min
# = long disconnect (heartbeat carries connected/disconnectedSince).
hb_alert = False
hb_age = None
hb_connected = None
hb_reason = None
if os.path.exists(lock_file):
    lock_pid = None
    try:
        raw = open(lock_file).read().strip()
        try:
            lock_pid = int(json.loads(raw)["pid"])
        except Exception:
            lock_pid = int(raw)
    except Exception:
        lock_pid = None
    holder_alive = False
    if lock_pid:
        try:
            os.kill(lock_pid, 0)
            holder_alive = True
        except ProcessLookupError:
            holder_alive = False
        except PermissionError:
            holder_alive = True
        except Exception:
            holder_alive = False
    try:
        hb_mtime = os.path.getmtime(heartbeat)
        hb_age = int(time.time() - hb_mtime)
        key = str(int(hb_mtime))
        try:
            hb = json.loads(open(heartbeat, encoding='utf-8').read())
            hb_connected = hb.get("connected")
            disc = hb.get("disconnectedSince")
            if hb_connected is False and disc:
                from datetime import datetime, timezone
                disc_ts = datetime.fromisoformat(
                    disc.replace("Z", "+00:00")).timestamp()
                if time.time() - disc_ts > 300:
                    hb_reason = "disconnected>5m"
                    key = "disc:" + str(int(disc_ts))
        except Exception:
            pass
    except Exception:
        hb_age = None
        key = "missing:" + str(int(os.path.getmtime(lock_file)))
    if not holder_alive:
        hb_reason = "lock-holder-dead"
        key = "dead:" + str(lock_pid) + ":" + str(int(os.path.getmtime(lock_file)))
    stale = hb_age is None or hb_age > 300 or hb_reason is not None
    if stale:
        if hb_reason is None:
            hb_reason = "heartbeat-stale"
        try:
            already = open(alerted_file).read().strip()
        except Exception:
            already = ""
        if already != key:
            hb_alert = True
            with open(alerted_file, "w") as f:
                f.write(key + "\n")
    else:
        try:
            os.unlink(alerted_file)
        except Exception:
            pass

print(json.dumps({"new_count": len(new), "entries": new,
                  "queue_lines": len(lines),
                  "heartbeat_alert": hb_alert,
                  "heartbeat_age_secs": hb_age,
                  "heartbeat_connected": hb_connected,
                  "heartbeat_reason": hb_reason}, ensure_ascii=False))
PYEOF
) || { log "check_failed" '{}'; silent "check failed" '{}'; exit 0; }

count=$(printf '%s' "$out" | python3 -c 'import json,sys; print(json.load(sys.stdin)["new_count"])')
hb_alert=$(printf '%s' "$out" | python3 -c 'import json,sys; print(1 if json.load(sys.stdin).get("heartbeat_alert") else 0)')
if [ "$count" -gt 0 ] || [ "$hb_alert" = "1" ]; then
  if [ "$count" -gt 0 ]; then
    # wake is terminal: advance watermark after payload is computed,
    # immediately before the wake output
    total=$(printf '%s' "$out" | python3 -c 'import json,sys; print(json.load(sys.stdin)["queue_lines"])')
    printf '%s\n' "$total" > "$WATERMARK"
  fi
  wake "wa whatsapp notification" "$out"
else
  silent "no new wa notifications" "$out"
fi
