#!/usr/bin/env bash
# wa-notify-watch: zero-token screen of the wa local notification queue.
# New entries past the watermark -> wake Muse with them as payload.
# No new entries -> silent. Watermark advances only after successful output.
# Heartbeat (N4): if watch is supposed to be running (watch.pid exists,
# removed by `run.sh stop`) but data/heartbeat is >5 min old, wake with
# a heartbeat_alert - once per stale heartbeat, not every poll. The
# watermark mechanism is untouched by the heartbeat check.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

DATA_DIR="${WA_DATA:-$HOME/.wa/data}"
QUEUE="$DATA_DIR/notifications.jsonl"
WATERMARK="$DATA_DIR/notify-watermark"
HEARTBEAT="$DATA_DIR/heartbeat"
PID_FILE="$DATA_DIR/watch.pid"
ALERTED="$DATA_DIR/heartbeat-alerted"

out=$(python3 - "$QUEUE" "$WATERMARK" "$HEARTBEAT" "$PID_FILE" "$ALERTED" <<'PYEOF'
import json, os, sys, time
queue, wm_file, heartbeat, pid_file, alerted_file = sys.argv[1:6]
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

# Heartbeat staleness: only when watch should be running.
hb_alert = False
hb_age = None
if os.path.exists(pid_file):
    try:
        hb_mtime = os.path.getmtime(heartbeat)
        hb_age = int(time.time() - hb_mtime)
        key = str(int(hb_mtime))
    except Exception:
        hb_age = None
        key = "missing:" + str(int(os.path.getmtime(pid_file)))
    stale = hb_age is None or hb_age > 300
    if stale:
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
                  "heartbeat_age_secs": hb_age}, ensure_ascii=False))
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
