#!/usr/bin/env python3
"""wa-watch watchdog: heartbeat expiry check + auto-restart + alert.

Zero-token screen meant to be polled by a hook (e.g. every 90s):
healthy or intentionally stopped -> one JSON line, alert=false.
Daemon dead / heartbeat stale / long disconnect -> restart it via
run.sh, with cooldown + hourly cap so a crash loop cannot spin.
Restart failure, repeated restarts, give-up and terminal stops
(logged out / forbidden / replaced / repeated 500, marked by the
daemon in data/terminal-stop.json) set alert=true exactly once per
episode, so the hook wakes the agent once and then stays silent.

"Supposed to be running" is keyed off data/watch.pid (written by
run.sh start, removed by run.sh stop) OR a live watch.lock holder.
Keying off the lock alone misses the incident this fixes: a daemon
that exits cleanly removes its lock, so lock-absence looked like an
intentional stop for ~21 hours. After a VM reboot watch.pid
survives while the process does not, so the first poll restarts it.

Env:
  WA_HOME                  install dir (default: this file's dir)
  WA_DATA                  data dir (default: $WA_HOME/data)
  WA_RESTART_CMD           restart command (default: $WA_HOME/run.sh start)
  WA_WATCHDOG_STALE_SECS   heartbeat stale threshold (default 300;
                           daemon beats every 30s, so 10 missed beats)
  WA_WATCHDOG_DISC_SECS    connected=false threshold (default 600;
                           in-daemon reconnect backoff caps at 60s)
  WA_WATCHDOG_COOLDOWN_SECS  min seconds between restarts (default 300)
  WA_WATCHDOG_MAX_PER_HOUR   restart cap per rolling hour (default 3)
  WA_WATCHDOG_GRACE_SECS   startup grace after lock/pid appears (120)
  WA_WATCHDOG_VERIFY_SECS  wait for fresh heartbeat after restart (20)

State: data/watchdog-state.json (atomic rename, 0600). A corrupt
state file is moved aside, never silently overwritten. Read errors
on heartbeat/lock are treated as unknown, not as healthy, and never
delete the files being read.
"""
import fcntl
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

HOME = os.environ.get("WA_HOME") or os.path.dirname(os.path.abspath(__file__))
DATA = os.environ.get("WA_DATA") or os.path.join(HOME, "data")
STALE = int(os.environ.get("WA_WATCHDOG_STALE_SECS", "300"))
DISC = int(os.environ.get("WA_WATCHDOG_DISC_SECS", "600"))
COOLDOWN = int(os.environ.get("WA_WATCHDOG_COOLDOWN_SECS", "300"))
MAX_PER_HOUR = int(os.environ.get("WA_WATCHDOG_MAX_PER_HOUR", "3"))
GRACE = int(os.environ.get("WA_WATCHDOG_GRACE_SECS", "120"))
VERIFY = int(os.environ.get("WA_WATCHDOG_VERIFY_SECS", "20"))


def p(name):
    return os.path.join(DATA, name)


def read_json(path):
    """(value, error) - missing is (None, 'missing'), never raises."""
    try:
        with open(path, encoding="utf-8") as f:
            return json.loads(f.read()), None
    except FileNotFoundError:
        return None, "missing"
    except Exception as e:  # corrupt / unreadable: unknown, not healthy
        return None, f"{type(e).__name__}: {e}"


def mtime(path):
    try:
        return os.path.getmtime(path)
    except OSError:
        return None


def proc_start(pid):
    """Linux /proc start-time ticks; distinguishes a reused pid."""
    try:
        with open(f"/proc/{pid}/stat", "rb") as f:
            return f.read().rsplit(b")", 1)[1].split()[19].decode()
    except Exception:
        return None


def holder_alive():
    """(alive, pid, lock_mtime). Unparseable lock -> alive=None."""
    raw_mtime = mtime(p("watch.lock"))
    if raw_mtime is None:
        return False, None, None
    lock, err = read_json(p("watch.lock"))
    pid = None
    if isinstance(lock, dict):
        pid = lock.get("pid")
    elif err == "missing":
        return False, None, None
    else:
        try:
            with open(p("watch.lock"), encoding="utf-8") as f:
                pid = int(f.read().strip())
        except Exception:
            return None, None, raw_mtime
    if not pid:
        return None, None, raw_mtime
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False, int(pid), raw_mtime
    except PermissionError:
        pass
    except Exception:
        return False, int(pid), raw_mtime
    if isinstance(lock, dict) and lock.get("procStart"):
        now_start = proc_start(int(pid))
        if now_start and str(now_start) != str(lock["procStart"]):
            return False, int(pid), raw_mtime  # pid reused
    return True, int(pid), raw_mtime


def load_state(now):
    state, err = read_json(p("watchdog-state.json"))
    if isinstance(state, dict):
        return state
    if err and err != "missing":
        # Preserve the corrupt file for inspection; start fresh.
        try:
            os.rename(p("watchdog-state.json"),
                      p(f"watchdog-state.json.corrupt-{int(now)}"))
        except OSError:
            pass
    return {"restarts": [], "alerted": [], "episode": None}


def save_state(state):
    tmp = p(f"watchdog-state.json.tmp-{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
        f.write("\n")
    os.chmod(tmp, 0o600)
    os.rename(tmp, p("watchdog-state.json"))


def parse_ts(s):
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def health(now):
    """Classify daemon health. Returns dict with status/reason fields.

    status: ok | not_supposed | starting | terminal | unhealthy
    """
    alive, pid, lock_mtime = holder_alive()
    pid_mtime = mtime(p("watch.pid"))
    supposed = pid_mtime is not None or lock_mtime is not None
    hb, hb_err = read_json(p("heartbeat"))
    hb_mtime = mtime(p("heartbeat"))
    hb_age = int(now - hb_mtime) if hb_mtime else None
    connected = hb.get("connected") if isinstance(hb, dict) else None
    disc_since = parse_ts(hb.get("disconnectedSince")) \
        if isinstance(hb, dict) else None
    info = {"holder_alive": alive, "holder_pid": pid,
            "heartbeat_age_secs": hb_age, "connected": connected}
    if not supposed:
        return {**info, "status": "not_supposed", "reason": "no watch.pid/lock"}
    # Terminal stop marker: daemon deliberately stopped (401/403/440/
    # repeated 500 / bad rules). Restarting would fight another
    # session or hammer a banned/logged-out account: alert, never
    # auto-restart. Marker only counts while the daemon is dead.
    term, _ = read_json(p("terminal-stop.json"))
    if alive is not True and isinstance(term, dict) and term.get("at"):
        return {**info, "status": "terminal",
                "reason": f"terminal stop: {term.get('alert') or term.get('reason')}",
                "terminal": term}
    newest_signal = max([t for t in (lock_mtime, pid_mtime) if t] or [0])
    if alive is not True and now - newest_signal < GRACE \
            and (hb_age is None or hb_age > STALE):
        return {**info, "status": "starting", "reason": "within startup grace"}
    if alive is False:
        return {**info, "status": "unhealthy", "reason": "daemon process dead"}
    if hb_age is None or hb_age > STALE:
        return {**info, "status": "unhealthy",
                "reason": f"heartbeat stale ({hb_age}s, err={hb_err})"}
    if connected is False and disc_since and now - disc_since > DISC:
        return {**info, "status": "unhealthy",
                "reason": f"disconnected {int(now - disc_since)}s"}
    if alive is None:
        # Lock unreadable but heartbeat fresh: do not kill/restart a
        # daemon that is demonstrably beating.
        return {**info, "status": "ok", "reason": "heartbeat fresh, lock unreadable"}
    return {**info, "status": "ok", "reason": "healthy"}


def restart(now):
    cmd = os.environ.get("WA_RESTART_CMD") or f"{HOME}/run.sh start"
    try:
        r = subprocess.run(cmd, shell=True, timeout=60,
                           capture_output=True, text=True)
        out = (r.stdout + r.stderr).strip()[-500:]
        rc = r.returncode
    except subprocess.TimeoutExpired:
        return False, "restart command timed out after 60s"
    except Exception as e:
        return False, f"restart command failed: {e}"
    if rc != 0:
        return False, f"restart exit {rc}: {out}"
    # Verify: live holder + heartbeat written after we started.
    deadline = now + VERIFY
    while time.time() < deadline:
        alive, pid, _ = holder_alive()
        hb_mtime = mtime(p("heartbeat"))
        if alive and hb_mtime and hb_mtime >= now - 5:
            return True, f"restarted pid {pid}: {out}"
        time.sleep(0.5)
    return False, f"restart ran but no live holder/fresh heartbeat in {VERIFY}s: {out}"


def main():
    now = time.time()
    os.makedirs(DATA, exist_ok=True)
    # Single-flight: overlapping hook polls must not double-restart.
    lock_fd = open(p("watchdog.lock"), "a+")
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print(json.dumps({"action": "busy", "alert": False,
                          "reason": "another watchdog run in progress"}))
        return 0
    state = load_state(now)
    state.setdefault("restarts", [])
    state.setdefault("alerted", [])
    h = health(now)
    result = {"action": "none", "alert": False, **h}

    def alert_once(key, action, reason):
        result.update(action=action, reason=reason)
        if key not in state["alerted"]:
            state["alerted"] = (state["alerted"] + [key])[-20:]
            result["alert"] = True
            result["alert_key"] = key

    if h["status"] in ("ok", "not_supposed"):
        if h["status"] == "ok" and state.get("episode"):
            state["episode"] = None  # recovered: next failure is a new episode
        result["action"] = h["status"]
    elif h["status"] == "starting":
        result["action"] = "starting"
    elif h["status"] == "terminal":
        term = h.get("terminal") or {}
        alert_once(f"terminal:{term.get('at')}", "terminal", h["reason"])
    else:  # unhealthy
        if not state.get("episode"):
            state["episode"] = int(now)
        episode = state["episode"]
        recent = [t for t in state["restarts"] if now - t < 3600]
        state["restarts"] = recent
        last = recent[-1] if recent else None
        if len(recent) >= MAX_PER_HOUR:
            alert_once(f"gave-up:{episode}", "gave_up",
                       f"{h['reason']}; {len(recent)} restarts in last hour, "
                       f"cap {MAX_PER_HOUR} reached, manual check needed")
        elif last and now - last < COOLDOWN:
            result.update(action="cooldown",
                          reason=f"{h['reason']}; last restart "
                                 f"{int(now - last)}s ago, cooldown {COOLDOWN}s")
        else:
            ok, detail = restart(now)
            state["restarts"] = recent + [now]
            if ok:
                result.update(action="restarted", reason=f"{h['reason']}; {detail}",
                              restarts_last_hour=len(state["restarts"]))
                if len(state["restarts"]) >= 2:
                    # Repeated flapping is worth one wake; a single
                    # clean self-heal stays silent (zero token).
                    alert_once(f"flapping:{episode}", "restarted",
                               f"daemon restarted {len(state['restarts'])}x in "
                               f"an hour; latest: {detail}")
            else:
                alert_once(f"restart-failed:{episode}",
                           "restart_failed", f"{h['reason']}; {detail}")
    save_state(state)
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
