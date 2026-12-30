#!/usr/bin/env python3
"""wa-watch watchdog: heartbeat expiry check + auto-restart + alert.

Zero-token screen meant to be polled by a hook (e.g. every 90s):
healthy or intentionally stopped -> one JSON line, alert=false.
Daemon dead / heartbeat stale or unreadable / long disconnect ->
restart it, with cooldown + hourly cap so a crash loop cannot spin.
A live-but-hung holder is stopped first (TERM, then KILL after a
timeout, identity re-verified by pid+procStart before each signal):
run.sh start alone is a no-op while a holder lives ("already
running"), so reporting that as a successful restart would leave a
hung daemon hung forever. Restart success is verified strictly:
the new lock holder must differ from the pre-restart holder and
the fresh heartbeat's pid must equal the new holder's pid.

Restart intent is persisted to the state file BEFORE the restart
runs, so a watchdog killed mid-restart (hook timeout, crash) or a
failed state write afterwards cannot bypass cooldown/cap. If the
intent cannot be persisted, the restart does not run.

Terminal stops (logged out / forbidden / replaced / repeated 500 /
bad rules, marked by the daemon in data/terminal-stop.json) are
never auto-restarted: restarting would fight another session or
hammer a banned/logged-out account. An unreadable or malformed
terminal marker (corrupt / IO error / valid JSON without the `at`
field the daemon always writes - i.e. anything but simply missing
or a well-formed record) is treated the same way - alert, never
restart - because "cannot read the marker" must not be read as
"no marker". The daemon also records the terminal
stop in the heartbeat file if the marker write itself fails.

Terminal and gave-up states re-alert periodically (default every
3h) instead of going permanently silent after one wake. Gave-up
additionally backs off: after the hourly cap, automatic retries
stop for a growing interval (6h, 12h, 24h cap) with one probe
restart when it expires, instead of burning 3 restarts every hour
forever on a permanent failure.

"Supposed to be running" is keyed off data/watch.pid (written by
run.sh start, removed by run.sh stop) OR a live watch.lock holder.
A stale lock file left by a dead holder does NOT count: keying off
lock existence alone would make run.sh stop unable to stop the
watchdog (stop removes watch.pid, the stale lock would keep
"supposed" true and the daemon would be restarted against the
operator's intent). run.sh stop also removes a dead holder's stale
lock. Keying off the lock alone also misses the incident this
fixes: a daemon that exits cleanly removes its lock, so
lock-absence looked like an intentional stop for ~21 hours. After
a VM reboot watch.pid survives while the process does not, so the
first poll restarts it.
Coverage limit: a daemon started directly (`node wa.js watch`,
no run.sh) has no watch.pid, so after a clean exit nothing marks
it as supposed-to-run and the watchdog will not restart it; while
it lives, the lock holder still gets health checks. Once the
watchdog intervenes on a live-but-unhealthy holder it first
writes watch.pid, so if the restart then fails supervision (and
periodic gave-up alerts) continues instead of the daemon
vanishing into not_supposed after one restart_failed alert.

Env collision warning: here WA_HOME is the install dir and
WA_DATA the data dir, but wa.js historically took WA_HOME as
its data dir. The restart child therefore gets WA_DATA set to
the real data dir and WA_HOME removed - passing the hook
environment through verbatim started a daemon whose data dir
was the install root (empty auth, no rules, lock/heartbeat in
the wrong place; 2026-12-30 incident). wa.js now also prefers
WA_DATA over WA_HOME, and run.sh sanitizes the same way. A lock held
by `wa login` / `wa status --online` (lock carries a command
field) is never killed or restarted over.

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
  WA_WATCHDOG_GRACE_SECS   startup grace after lock/pid appears (120;
                           applies whether or not the holder is alive:
                           a new daemon holds the lock before its
                           first heartbeat)
  WA_WATCHDOG_VERIFY_SECS  wait for fresh heartbeat after restart (20)
  WA_WATCHDOG_TERM_SECS    wait after TERM before KILL (default 10)
  WA_WATCHDOG_REALERT_SECS re-alert interval for terminal/gave-up
                           states (default 10800 = 3h)
  WA_WATCHDOG_BACKOFF_SECS first gave-up backoff (default 21600 = 6h,
                           doubling per consecutive gave-up, 24h cap)

State: data/watchdog-state.json (atomic rename, 0600). A corrupt
(JSON-unparseable) state file is moved aside, never silently
overwritten. A transient IO read error is different: the file is
left untouched, no restart is attempted (intent could not be
recorded), and an alert is raised - resetting state on a transient
error would lose cooldown/cap history. Read errors on
heartbeat/lock/terminal marker are treated as unknown, not as
healthy, and never delete the files being read.
"""
import fcntl
import json
import os
import signal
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
TERM_WAIT = int(os.environ.get("WA_WATCHDOG_TERM_SECS", "10"))
REALERT = int(os.environ.get("WA_WATCHDOG_REALERT_SECS", "10800"))
BACKOFF = int(os.environ.get("WA_WATCHDOG_BACKOFF_SECS", "21600"))
BACKOFF_CAP = 24 * 3600


def p(name):
    return os.path.join(DATA, name)


def read_json(path):
    """(value, error) - missing is (None, 'missing'), never raises.

    error is 'missing', 'corrupt: ...' for unparseable JSON, or
    'io: ...' for other read failures; callers must not treat the
    latter two as absence.
    """
    try:
        with open(path, encoding="utf-8") as f:
            return json.loads(f.read()), None
    except FileNotFoundError:
        return None, "missing"
    except json.JSONDecodeError as e:
        return None, f"corrupt: {e}"
    except Exception as e:
        return None, f"io: {type(e).__name__}: {e}"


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


def pid_alive(pid):
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except Exception:
        return False
    # A zombie still answers kill(0) and keeps its procStart, but
    # it is dead: without this, stop_holder would TERM+KILL a
    # zombie forever and report failure.
    try:
        with open(f"/proc/{int(pid)}/stat", "rb") as f:
            state = f.read().rsplit(b")", 1)[1].split()[0]
        if state == b"Z":
            return False
    except Exception:
        pass
    return True


def holder_info():
    """Lock holder: {alive, pid, proc_start, command, lock_mtime}.

    alive is True/False, or None when the lock exists but cannot be
    parsed (unknown - never kill or restart over an unknown holder
    without verification catching it).
    """
    info = {"alive": False, "pid": None, "proc_start": None,
            "command": None, "lock_mtime": mtime(p("watch.lock"))}
    if info["lock_mtime"] is None:
        return info
    lock, err = read_json(p("watch.lock"))
    if isinstance(lock, dict) and lock.get("pid"):
        info["pid"] = int(lock["pid"])
        info["proc_start"] = lock.get("procStart")
        info["command"] = lock.get("command")
    elif err == "missing":
        info["lock_mtime"] = None
        return info
    else:
        try:
            with open(p("watch.lock"), encoding="utf-8") as f:
                info["pid"] = int(f.read().strip())
        except Exception:
            info["alive"] = None
            return info
    if not info["pid"]:
        info["alive"] = None
        return info
    if not pid_alive(info["pid"]):
        return info
    if info["proc_start"]:
        now_start = proc_start(info["pid"])
        if now_start and str(now_start) != str(info["proc_start"]):
            return info  # pid reused: holder is dead
    info["alive"] = True
    return info


def holder_alive():
    h = holder_info()
    return h["alive"], h["pid"], h["lock_mtime"]


def load_state(now):
    """(state, error). Corrupt JSON is moved aside and state starts
    fresh; an IO read error returns (None, error) and leaves the
    file untouched so cooldown/cap history is not lost."""
    state, err = read_json(p("watchdog-state.json"))
    if isinstance(state, dict):
        return state, None
    if err == "missing":
        return {"restarts": [], "alerted": {}, "episode": None}, None
    if err and err.startswith("corrupt"):
        try:
            os.rename(p("watchdog-state.json"),
                      p(f"watchdog-state.json.corrupt-{int(now)}"))
        except OSError:
            pass
        return {"restarts": [], "alerted": {}, "episode": None}, None
    if state is not None:
        # Valid JSON but not an object: corrupt for our purposes.
        try:
            os.rename(p("watchdog-state.json"),
                      p(f"watchdog-state.json.corrupt-{int(now)}"))
        except OSError:
            pass
        return {"restarts": [], "alerted": {}, "episode": None}, None
    return None, err


def save_state(state):
    tmp = p(f"watchdog-state.json.tmp-{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    os.chmod(tmp, 0o600)
    os.rename(tmp, p("watchdog-state.json"))


def parse_ts(s):
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def health(now):
    """Classify daemon health. Returns dict with status/reason fields.

    status: ok | not_supposed | starting | session_busy | terminal |
            terminal_unknown | unhealthy
    """
    holder = holder_info()
    alive, pid, lock_mtime = holder["alive"], holder["pid"], holder["lock_mtime"]
    pid_mtime = mtime(p("watch.pid"))
    # A stale lock from a dead holder is not "supposed": run.sh
    # stop removes watch.pid, and a leftover lock must not keep
    # the watchdog restarting a daemon the operator stopped.
    supposed = pid_mtime is not None or alive is True
    hb, hb_err = read_json(p("heartbeat"))
    hb_mtime = mtime(p("heartbeat"))
    hb_age = int(now - hb_mtime) if hb_mtime else None
    connected = hb.get("connected") if isinstance(hb, dict) else None
    disc_since = parse_ts(hb.get("disconnectedSince")) \
        if isinstance(hb, dict) else None
    info = {"holder_alive": alive, "holder_pid": pid,
            "holder_proc_start": holder["proc_start"],
            "lock_command": holder["command"],
            "heartbeat_age_secs": hb_age, "connected": connected}
    if not supposed:
        return {**info, "status": "not_supposed",
                "reason": "no watch.pid and no live lock holder"}
    # A login/status process holding the session lock is not the
    # daemon: never kill it, never restart over it, stay silent.
    if alive is True and holder["command"] in ("login", "status"):
        return {**info, "status": "session_busy",
                "reason": f"session lock held by wa {holder['command']} "
                          f"(pid {pid}), not the watch daemon"}
    # Terminal stop: daemon deliberately stopped (401/403/440/
    # repeated 500 / bad rules). Restarting would fight another
    # session or hammer a banned/logged-out account: alert, never
    # auto-restart. Only counts while the daemon is dead. An
    # unreadable marker is NOT absence of a marker: same handling.
    if alive is not True:
        term, term_err = read_json(p("terminal-stop.json"))
        if isinstance(term, dict) and term.get("at"):
            return {**info, "status": "terminal",
                    "reason": f"terminal stop: {term.get('alert') or term.get('reason')}",
                    "terminal": term}
        if term_err and term_err != "missing":
            return {**info, "status": "terminal_unknown",
                    "reason": f"terminal-stop marker unreadable ({term_err}); "
                              f"not restarting over an unreadable marker"}
        if term_err is None:
            # Marker file exists and parses, but is not a terminal
            # record (no `at`, e.g. {}): malformed, not absence.
            # The daemon always writes `at`; anything else means
            # the marker state is unknown - alert, never restart.
            return {**info, "status": "terminal_unknown",
                    "reason": "terminal-stop marker malformed (no `at` "
                              "field); not restarting over a malformed marker"}
        if isinstance(hb, dict) and hb.get("terminal"):
            # Marker write failed in the daemon; it recorded the
            # terminal stop in the heartbeat instead.
            return {**info, "status": "terminal",
                    "reason": f"terminal stop (heartbeat record): "
                              f"{hb.get('terminalAlert') or hb.get('terminalReason')}",
                    "terminal": {"at": hb.get("at"),
                                 "alert": hb.get("terminalAlert")}}
    unhealthy = None
    if alive is False:
        unhealthy = "daemon process dead"
    elif hb_err and hb_err != "missing":
        unhealthy = f"heartbeat unreadable ({hb_err})"
    elif hb_age is None or hb_age > STALE:
        unhealthy = f"heartbeat stale ({hb_age}s)"
    elif connected is False and disc_since and now - disc_since > DISC:
        unhealthy = f"disconnected {int(now - disc_since)}s"
    if unhealthy:
        # Startup grace applies whether or not the holder is alive:
        # a new daemon takes the lock before its first heartbeat,
        # and a login/status holder without a command field (old
        # lock) must not be killed in its first minutes either.
        newest_signal = max([t for t in (lock_mtime, pid_mtime) if t] or [0])
        if now - newest_signal < GRACE:
            return {**info, "status": "starting",
                    "reason": f"within startup grace ({unhealthy})"}
        return {**info, "status": "unhealthy", "reason": unhealthy}
    if alive is None:
        # Lock unreadable but heartbeat fresh: do not kill/restart a
        # daemon that is demonstrably beating.
        return {**info, "status": "ok", "reason": "heartbeat fresh, lock unreadable"}
    return {**info, "status": "ok", "reason": "healthy"}


def identity_matches(pid, recorded_proc_start):
    """True if pid is alive and is still the recorded process."""
    if not pid or not pid_alive(pid):
        return False
    if recorded_proc_start:
        now_start = proc_start(pid)
        if now_start and str(now_start) != str(recorded_proc_start):
            return False  # pid reused by someone else: do not signal
    return True


def stop_holder(holder):
    """TERM the live holder, KILL after TERM_WAIT. Identity
    (pid+procStart) is re-verified before every signal. Returns
    (stopped, detail). Does not touch watch.pid: removing it before
    a successful start would flip the daemon to not_supposed and
    silence the watchdog permanently if the start then fails."""
    pid = holder["pid"]
    recorded = holder["proc_start"]
    if not recorded:
        # Legacy lock without procStart: only signal a process that
        # still looks like the wa daemon.
        try:
            with open(f"/proc/{pid}/cmdline", "rb") as f:
                cmdline = f.read().decode(errors="replace")
        except Exception:
            cmdline = ""
        if "wa.js" not in cmdline:
            return False, (f"holder pid {pid} has no recorded procStart and "
                           f"cmdline does not look like wa.js; not signalling")
    for sig, wait in ((signal.SIGTERM, TERM_WAIT), (signal.SIGKILL, 5)):
        if not identity_matches(pid, recorded):
            return True, f"holder pid {pid} already gone"
        try:
            os.kill(pid, sig)
        except ProcessLookupError:
            return True, f"holder pid {pid} already gone"
        except Exception as e:
            return False, f"cannot signal holder pid {pid}: {e}"
        deadline = time.time() + wait
        while time.time() < deadline:
            if not identity_matches(pid, recorded):
                return True, f"holder pid {pid} stopped via {sig.name}"
            time.sleep(0.2)
    return False, f"holder pid {pid} still alive after TERM+KILL"


def restart(now, before):
    """Stop a live-but-unhealthy holder, start a fresh daemon, and
    verify strictly: new holder identity differs from `before` and
    the fresh heartbeat belongs to the new holder."""
    if before["alive"] is True:
        # Preserve "supposed to run" across the restart: a daemon
        # started without run.sh has no watch.pid, so killing its
        # hung holder and then failing to start would leave only
        # a stale lock -> not_supposed -> one alert, then silence.
        # run.sh start rewrites watch.pid on success anyway.
        if not os.path.exists(p("watch.pid")):
            try:
                tmp = p("watch.pid.tmp")
                with open(tmp, "w") as f:
                    f.write(f"{before['pid']}\n")
                    f.flush()
                    os.fsync(f.fileno())
                os.rename(tmp, p("watch.pid"))
            except Exception:
                pass  # start may still succeed and write it
        stopped, detail = stop_holder(before)
        if not stopped:
            return False, f"could not stop hung holder: {detail}"
    cmd = os.environ.get("WA_RESTART_CMD") or f"{HOME}/run.sh start"
    cmd_started = time.time()
    try:
        # Own session: a hook timeout killing the watchdog's
        # process group must not take the just-started daemon
        # (or the restart command still starting it) down with it.
        # Sanitize env for the child: WA_HOME means install dir
        # here but legacy data dir in wa.js - passing it through
        # pointed the new daemon at the install root as its data
        # dir. WA_DATA is the one name both sides agree on.
        child_env = dict(os.environ)
        child_env.pop("WA_HOME", None)
        child_env["WA_DATA"] = DATA
        r = subprocess.run(cmd, shell=True, timeout=60,
                           capture_output=True, text=True,
                           start_new_session=True, env=child_env)
        out = (r.stdout + r.stderr).strip()[-500:]
        rc = r.returncode
    except subprocess.TimeoutExpired:
        return False, "restart command timed out after 60s"
    except Exception as e:
        return False, f"restart command failed: {e}"
    if rc != 0:
        return False, f"restart exit {rc}: {out}"
    before_id = (before["pid"], str(before["proc_start"]))
    # Verify window runs from the restart command's return, not
    # from watchdog start: stopping a hung holder (TERM+KILL) and
    # a slow start can eat most of VERIFY before the new daemon
    # even exists, and it still deserves the full window to beat.
    deadline = time.time() + VERIFY
    while time.time() < deadline:
        holder = holder_info()
        hb, _ = read_json(p("heartbeat"))
        hb_mtime = mtime(p("heartbeat"))
        if holder["alive"] and hb_mtime and hb_mtime >= cmd_started - 5 \
                and isinstance(hb, dict) and hb.get("pid") == holder["pid"]:
            holder_id = (holder["pid"], str(holder["proc_start"]))
            if holder_id != before_id:
                return True, f"restarted pid {holder['pid']}: {out}"
            return False, (f"restart command reported success but holder "
                           f"unchanged (pid {holder['pid']}); "
                           f"start was a no-op: {out}")
        time.sleep(0.5)
    return False, (f"restart ran but no new live holder with matching "
                   f"fresh heartbeat in {VERIFY}s: {out}")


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
    h = health(now)
    state, state_err = load_state(now)
    if state is None:
        # State unreadable (transient IO): do not reset it, do not
        # restart (intent/cooldown could not be recorded). Alert;
        # the hook dedupes on alert_key.
        print(json.dumps({"action": "state_unreadable", "alert": True,
                          "alert_key": "state_unreadable",
                          "reason": f"watchdog state unreadable ({state_err}); "
                                    f"not restarting, state left untouched",
                          **h}, ensure_ascii=False))
        return 0
    state.setdefault("restarts", [])
    if isinstance(state.get("alerted"), list):  # migrate old format
        state["alerted"] = {k: 0 for k in state["alerted"]}
    state.setdefault("alerted", {})
    result = {"action": "none", "alert": False, **h}

    def alert_periodic(key, action, reason):
        """Alert now, then re-alert every REALERT secs while the
        condition persists (never permanently silent)."""
        result.update(action=action, reason=reason, alert_key=key)
        last = state["alerted"].get(key)
        if last is None or now - last >= REALERT:
            state["alerted"][key] = now
            result["alert"] = True

    def alert_once(key, action, reason):
        result.update(action=action, reason=reason, alert_key=key)
        if key not in state["alerted"]:
            state["alerted"][key] = now
            result["alert"] = True

    if h["status"] in ("ok", "not_supposed", "session_busy"):
        if h["status"] == "ok":
            # Recovered: next failure is a new episode, backoff reset.
            state["episode"] = None
            state["backoff_level"] = 0
            state["backoff_until"] = None
            state["probe"] = False
        result["action"] = h["status"]
    elif h["status"] == "starting":
        result["action"] = "starting"
    elif h["status"] in ("terminal", "terminal_unknown"):
        term = h.get("terminal") or {}
        key = f"terminal:{term.get('at')}" if term.get("at") \
            else "terminal:unreadable-marker"
        alert_periodic(key, h["status"], h["reason"])
    else:  # unhealthy
        if not state.get("episode"):
            state["episode"] = int(now)
        episode = state["episode"]
        recent = [t for t in state["restarts"] if now - t < 3600]
        state["restarts"] = recent
        last = recent[-1] if recent else None
        backoff_until = state.get("backoff_until") or 0
        if backoff_until > now:
            alert_periodic(
                f"gave-up:{episode}", "gave_up",
                f"{h['reason']}; automatic retries backed off until "
                f"{datetime.fromtimestamp(backoff_until, timezone.utc).isoformat()} "
                f"after repeated restart failure, manual check needed")
        elif len(recent) >= MAX_PER_HOUR and not state.get("probe"):
            level = int(state.get("backoff_level") or 0) + 1
            state["backoff_level"] = level
            wait = min(BACKOFF * (2 ** (level - 1)), BACKOFF_CAP)
            state["backoff_until"] = now + wait
            alert_periodic(
                f"gave-up:{episode}", "gave_up",
                f"{h['reason']}; {len(recent)} restarts in last hour, "
                f"cap {MAX_PER_HOUR} reached; backing off {wait}s "
                f"before one probe restart, manual check needed")
        elif last and now - last < COOLDOWN:
            result.update(action="cooldown",
                          reason=f"{h['reason']}; last restart "
                                 f"{int(now - last)}s ago, cooldown {COOLDOWN}s")
        else:
            # Backoff expired (or never entered): this attempt is a
            # probe if we have given up before in this episode.
            probing = bool(state.get("backoff_level"))
            # Persist intent BEFORE restarting: a watchdog killed
            # mid-restart or a later save failure must not bypass
            # cooldown/cap. If intent cannot be saved, do not run.
            state["restarts"] = recent + [now]
            state["probe"] = probing
            try:
                save_state(state)
            except Exception as e:
                print(json.dumps(
                    {"action": "state_unwritable", "alert": True,
                     "alert_key": "state_unwritable",
                     "reason": f"cannot persist restart intent ({e}); "
                               f"restart not attempted", **h},
                    ensure_ascii=False))
                return 0
            before = holder_info()
            ok, detail = restart(now, before)
            if ok:
                state["probe"] = False
                result.update(action="restarted",
                              reason=f"{h['reason']}; {detail}",
                              restarts_last_hour=len(state["restarts"]))
                if len(state["restarts"]) >= 2:
                    # Repeated flapping is worth one wake; a single
                    # clean self-heal stays silent (zero token).
                    alert_once(f"flapping:{episode}", "restarted",
                               f"daemon restarted {len(state['restarts'])}x in "
                               f"an hour; latest: {detail}")
            elif probing:
                # Probe failed: re-enter gave-up with longer backoff
                # instead of resuming hourly retries.
                level = int(state.get("backoff_level") or 0) + 1
                state["backoff_level"] = level
                wait = min(BACKOFF * (2 ** (level - 1)), BACKOFF_CAP)
                state["backoff_until"] = now + wait
                state["probe"] = False
                state["alerted"].pop(f"gave-up:{episode}", None)
                alert_periodic(
                    f"gave-up:{episode}", "gave_up",
                    f"{h['reason']}; probe restart failed ({detail}); "
                    f"backing off {wait}s, manual check needed")
            else:
                alert_once(f"restart-failed:{episode}",
                           "restart_failed", f"{h['reason']}; {detail}")
    # Prune alert history older than a week, keep the file small.
    state["alerted"] = {k: v for k, v in state["alerted"].items()
                        if now - v < 7 * 86400}
    try:
        save_state(state)
    except Exception as e:
        result["state_save_error"] = str(e)
        if not result["alert"]:
            result.update(alert=True, alert_key="state_unwritable")
    print(json.dumps(result, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
