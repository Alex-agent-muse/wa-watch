#!/usr/bin/env python3
"""watchdog.py tests: fake daemon files + fake restart command.

Run: python3 -m unittest discover -s tests -v
No real WhatsApp, no real daemon: restart is a shell script that
writes a fresh lock (own pid) + heartbeat, or fails on demand.
"""
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WATCHDOG = os.path.join(ROOT, "watchdog.py")


def _kill_quiet(pid):
    try:
        os.kill(pid, 9)
    except Exception:
        pass


class WatchdogTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="wa-watchdog-test-")
        self.data = os.path.join(self.tmp, "data")
        os.makedirs(self.data)
        self.restart_log = os.path.join(self.tmp, "restarts.log")
        # Fake restart: record the call, then (unless FAIL file exists)
        # write lock with a live pid (sleep) + fresh heartbeat.
        self.fake = os.path.join(self.tmp, "fake-restart.sh")
        with open(self.fake, "w") as f:
            f.write(f"""#!/bin/bash
echo restart >> "{self.restart_log}"
python3 -c "import json,sys; print(len(json.load(open(sys.argv[1])).get('restarts',[])))" "{self.data}/watchdog-state.json" >> "{self.tmp}/intent.log" 2>/dev/null || echo none >> "{self.tmp}/intent.log"
if [ -f "{self.tmp}/FAIL" ]; then echo "boom" >&2; exit 1; fi
sleep 30 >/dev/null 2>&1 & echo $! > "{self.tmp}/daemon.pid"
python3 - "{self.data}" "$(cat {self.tmp}/daemon.pid)" <<'PY'
import json, sys, time
data, pid = sys.argv[1], int(sys.argv[2])
open(data + "/watch.lock", "w").write(json.dumps({{"pid": pid}}))
open(data + "/heartbeat", "w").write(json.dumps(
    {{"at": "now", "pid": pid, "connected": True,
      "disconnectedSince": None}}))
PY
echo started
""")
        os.chmod(self.fake, 0o755)
        self.env = {**os.environ, "WA_HOME": self.tmp, "WA_DATA": self.data,
                    "WA_RESTART_CMD": self.fake,
                    "WA_WATCHDOG_GRACE_SECS": "0",
                    "WA_WATCHDOG_VERIFY_SECS": "5"}

    def tearDown(self):
        pid_file = os.path.join(self.tmp, "daemon.pid")
        if os.path.exists(pid_file):
            try:
                os.kill(int(open(pid_file).read()), 9)
            except Exception:
                pass

    def write(self, name, content, age_secs=0):
        path = os.path.join(self.data, name)
        with open(path, "w") as f:
            f.write(content if isinstance(content, str) else json.dumps(content))
        if age_secs:
            t = time.time() - age_secs
            os.utime(path, (t, t))
        return path

    def run_wd(self, **env):
        r = subprocess.run([sys.executable, WATCHDOG], env={**self.env, **env},
                           capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        return json.loads(r.stdout.strip().splitlines()[-1])

    def restarts(self):
        try:
            return len(open(self.restart_log).read().splitlines())
        except FileNotFoundError:
            return 0

    def proc_start(self, pid):
        with open(f"/proc/{pid}/stat", "rb") as f:
            return f.read().rsplit(b")", 1)[1].split()[19].decode()

    def spawn_holder(self, command=None, lock_age=3600):
        proc = subprocess.Popen(["sleep", "30"])
        self.addCleanup(lambda: proc.poll() is None and proc.kill())
        lock = {"pid": proc.pid, "procStart": self.proc_start(proc.pid)}
        if command:
            lock["command"] = command
        self.write("watch.lock", lock, age_secs=lock_age)
        return proc

    def supposed_dead(self, hb_age=3600):
        self.write("watch.pid", "999999\n", age_secs=3600)
        self.write("watch.lock", {"pid": 999999}, age_secs=3600)
        self.write("heartbeat", {"connected": False,
                                 "disconnectedSince": "2020-01-01T00:00:00Z"},
                   age_secs=hb_age)

    def test_not_supposed_is_silent(self):
        out = self.run_wd()
        self.assertEqual(out["action"], "not_supposed")
        self.assertFalse(out["alert"])
        self.assertEqual(self.restarts(), 0)

    def test_healthy_is_silent(self):
        self.write("watch.pid", f"{os.getpid()}\n")
        self.write("watch.lock", {"pid": os.getpid()})
        self.write("heartbeat", {"connected": True, "disconnectedSince": None})
        out = self.run_wd()
        self.assertEqual(out["action"], "ok")
        self.assertFalse(out["alert"])
        self.assertEqual(self.restarts(), 0)

    def test_dead_daemon_auto_restarts_silently(self):
        self.supposed_dead()
        out = self.run_wd()
        self.assertEqual(out["action"], "restarted")
        self.assertFalse(out["alert"])  # single clean self-heal: no wake
        self.assertEqual(self.restarts(), 1)
        # Next poll: healthy again, no second restart.
        out = self.run_wd()
        self.assertEqual(out["action"], "ok")
        self.assertEqual(self.restarts(), 1)

    def test_lock_removed_but_pid_file_remains_restarts(self):
        # The 2026-12-29 incident shape: clean exit removed the lock,
        # watch.pid remained, heartbeat went stale for ~21h.
        self.write("watch.pid", "999999\n", age_secs=3600)
        self.write("heartbeat", {"connected": False}, age_secs=3600)
        out = self.run_wd()
        self.assertEqual(out["action"], "restarted")
        self.assertEqual(self.restarts(), 1)

    def test_terminal_stop_alerts_once_never_restarts(self):
        self.supposed_dead()
        self.write("terminal-stop.json",
                   {"at": "2026-01-01T00:00:00Z", "alert": "logged_out",
                    "code": 401, "reason": "logged out"})
        out = self.run_wd()
        self.assertEqual(out["action"], "terminal")
        self.assertTrue(out["alert"])
        out = self.run_wd()
        self.assertEqual(out["action"], "terminal")
        self.assertFalse(out["alert"])  # deduped
        self.assertEqual(self.restarts(), 0)

    def test_restart_failure_alerts_once_then_cooldown_then_cap(self):
        open(os.path.join(self.tmp, "FAIL"), "w").close()
        self.supposed_dead()
        out = self.run_wd()
        self.assertEqual(out["action"], "restart_failed")
        self.assertTrue(out["alert"])
        out = self.run_wd()  # within cooldown: no spin, no re-alert
        self.assertEqual(out["action"], "cooldown")
        self.assertFalse(out["alert"])
        self.assertEqual(self.restarts(), 1)
        # Cooldown 0: two more failures hit the hourly cap of 3,
        # then gave_up alerts once and stops trying.
        self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        out = self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        self.assertEqual(out["action"], "gave_up")
        self.assertTrue(out["alert"])
        # Gave-up backs off: further polls neither restart nor
        # re-alert until the re-alert interval, even with cooldown 0.
        out = self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        self.assertEqual(out["action"], "gave_up")
        self.assertFalse(out["alert"])
        self.assertEqual(self.restarts(), 3)

    def test_corrupt_state_preserved_not_overwritten(self):
        self.write("watchdog-state.json", "{not json")
        out = self.run_wd()
        self.assertEqual(out["action"], "not_supposed")
        preserved = [n for n in os.listdir(self.data)
                     if n.startswith("watchdog-state.json.corrupt-")]
        self.assertEqual(len(preserved), 1)

    def test_stale_corrupt_heartbeat_restarts(self):
        holder = self.spawn_holder()
        self.write("watch.pid", f"{holder.pid}\n", age_secs=3600)
        self.write("heartbeat", "{broken", age_secs=3600)
        out = self.run_wd()
        self.assertEqual(out["action"], "restarted")


    # --- review round: hung holder, marker/state read errors,
    # --- periodic re-alert, gave-up backoff, grace, hook, run.sh

    def test_hung_live_holder_is_stopped_and_replaced(self):
        holder = self.spawn_holder()
        self.write("watch.pid", f"{holder.pid}\n", age_secs=3600)
        self.write("heartbeat", {"connected": False, "pid": holder.pid,
                                 "disconnectedSince": "2020-01-01T00:00:00Z"},
                   age_secs=3600)
        out = self.run_wd()
        self.assertEqual(out["action"], "restarted")
        self.assertIsNotNone(holder.poll())  # old holder was stopped
        self.assertEqual(self.restarts(), 1)

    def test_already_running_restart_is_not_success(self):
        # Blocker: run.sh start is a no-op while a holder lives and
        # exits 0 saying "already running". That must not verify.
        holder = self.spawn_holder()
        self.write("watch.pid", f"{holder.pid}\n", age_secs=3600)
        self.write("heartbeat", {"connected": False, "pid": holder.pid,
                                 "disconnectedSince": "2020-01-01T00:00:00Z"},
                   age_secs=3600)
        noop = os.path.join(self.tmp, "noop-restart.sh")
        with open(noop, "w") as f:
            f.write("#!/bin/bash\necho 'already running'\n")
        os.chmod(noop, 0o755)
        out = self.run_wd(WA_RESTART_CMD=noop)
        self.assertEqual(out["action"], "restart_failed")
        self.assertTrue(out["alert"])
        self.assertIsNotNone(holder.poll())  # hung holder was stopped

    def test_restart_intent_persisted_before_restart_runs(self):
        self.supposed_dead()
        out = self.run_wd()
        self.assertEqual(out["action"], "restarted")
        intent = open(os.path.join(self.tmp, "intent.log")).read().split()
        self.assertEqual(intent, ["1"])  # state already had the restart

    def test_unreadable_terminal_marker_never_restarts(self):
        self.supposed_dead()
        self.write("terminal-stop.json", "{corrupt")
        out = self.run_wd()
        self.assertEqual(out["action"], "terminal_unknown")
        self.assertTrue(out["alert"])
        out = self.run_wd()
        self.assertFalse(out["alert"])  # deduped within interval
        out = self.run_wd(WA_WATCHDOG_REALERT_SECS="0")
        self.assertTrue(out["alert"])  # periodic re-alert
        self.assertEqual(self.restarts(), 0)

    def test_terminal_in_heartbeat_never_restarts(self):
        self.supposed_dead()
        self.write("heartbeat", {"connected": False, "terminal": True,
                                 "terminalAlert": "logged_out",
                                 "at": "2026-01-01T00:00:00Z"}, age_secs=3600)
        out = self.run_wd()
        self.assertEqual(out["action"], "terminal")
        self.assertEqual(self.restarts(), 0)

    def test_terminal_realerts_periodically(self):
        self.supposed_dead()
        self.write("terminal-stop.json",
                   {"at": "2026-01-01T00:00:00Z", "alert": "logged_out"})
        self.assertTrue(self.run_wd()["alert"])
        self.assertFalse(self.run_wd()["alert"])
        self.assertTrue(self.run_wd(WA_WATCHDOG_REALERT_SECS="0")["alert"])

    def test_gave_up_probe_after_backoff_failure_rebacks_off(self):
        open(os.path.join(self.tmp, "FAIL"), "w").close()
        self.supposed_dead()
        for _ in range(3):
            self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        out = self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        self.assertEqual(out["action"], "gave_up")
        # Simulate backoff expiry: one probe restart is allowed,
        # its failure re-enters gave-up instead of hourly retries.
        state_path = os.path.join(self.data, "watchdog-state.json")
        state = json.load(open(state_path))
        state["backoff_until"] = time.time() - 1
        state["restarts"] = [time.time() - 7200] * 3
        json.dump(state, open(state_path, "w"))
        out = self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        self.assertEqual(out["action"], "gave_up")
        self.assertTrue(out["alert"])
        self.assertEqual(self.restarts(), 4)  # exactly one probe
        out = self.run_wd(WA_WATCHDOG_COOLDOWN_SECS="0")
        self.assertEqual(out["action"], "gave_up")
        self.assertEqual(self.restarts(), 4)  # backed off again

    def test_state_io_error_preserves_state_and_blocks_restart(self):
        self.supposed_dead()
        os.makedirs(os.path.join(self.data, "watchdog-state.json"))
        out = self.run_wd()
        self.assertEqual(out["action"], "state_unreadable")
        self.assertTrue(out["alert"])
        self.assertEqual(self.restarts(), 0)
        # Not moved aside / reset: the directory is still there.
        self.assertTrue(os.path.isdir(
            os.path.join(self.data, "watchdog-state.json")))

    def test_startup_grace_applies_to_live_holder(self):
        holder = self.spawn_holder(lock_age=0)
        self.write("watch.pid", f"{holder.pid}\n")
        self.write("heartbeat", {"connected": False}, age_secs=3600)
        out = self.run_wd(WA_WATCHDOG_GRACE_SECS="120")
        self.assertEqual(out["action"], "starting")
        self.assertFalse(out["alert"])
        self.assertIsNone(holder.poll())  # not killed
        self.assertEqual(self.restarts(), 0)

    def test_login_lock_holder_never_killed(self):
        holder = self.spawn_holder(command="login")
        self.write("heartbeat", {"connected": False}, age_secs=3600)
        out = self.run_wd()
        self.assertEqual(out["action"], "session_busy")
        self.assertFalse(out["alert"])
        self.assertIsNone(holder.poll())
        self.assertEqual(self.restarts(), 0)

    def test_fresh_corrupt_heartbeat_restarts(self):
        holder = self.spawn_holder()
        self.write("watch.pid", f"{holder.pid}\n", age_secs=3600)
        self.write("heartbeat", "{broken")  # fresh mtime, unreadable
        out = self.run_wd()
        self.assertEqual(out["action"], "restarted")

    def test_stale_lock_alone_is_not_supposed(self):
        # Dead holder left its lock, no watch.pid (explicit stop
        # removed it): the stale lock must not keep the watchdog
        # restarting a daemon the operator stopped.
        self.write("watch.lock", {"pid": 999999}, age_secs=3600)
        self.write("heartbeat", {"connected": False}, age_secs=3600)
        out = self.run_wd()
        self.assertEqual(out["action"], "not_supposed")
        self.assertFalse(out["alert"])
        self.assertEqual(self.restarts(), 0)

    def test_run_sh_stop_removes_stale_lock_and_watchdog_stays_off(self):
        import shutil
        home = os.path.join(self.tmp, "install")
        data = os.path.join(home, "data")
        os.makedirs(data)
        shutil.copy(os.path.join(ROOT, "run.sh"), home)
        # Daemon already dead, stale lock + watch.pid remain.
        with open(os.path.join(data, "watch.lock"), "w") as f:
            json.dump({"pid": 999999, "procStart": "1"}, f)
        with open(os.path.join(data, "watch.pid"), "w") as f:
            f.write("999999\n")
        with open(os.path.join(data, "heartbeat"), "w") as f:
            json.dump({"connected": False}, f)
        old = time.time() - 3600
        for name in ("watch.lock", "watch.pid", "heartbeat"):
            os.utime(os.path.join(data, name), (old, old))
        r = subprocess.run(["bash", os.path.join(home, "run.sh"), "stop"],
                           capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertFalse(os.path.exists(os.path.join(data, "watch.pid")))
        self.assertFalse(os.path.exists(os.path.join(data, "watch.lock")))
        out = self.run_wd(WA_HOME=home, WA_DATA=data)
        self.assertEqual(out["action"], "not_supposed")
        self.assertEqual(self.restarts(), 0)

    def test_malformed_terminal_marker_never_restarts(self):
        # Valid JSON but no `at` field: malformed, not absence.
        self.supposed_dead()
        self.write("terminal-stop.json", {})
        out = self.run_wd()
        self.assertEqual(out["action"], "terminal_unknown")
        self.assertTrue(out["alert"])
        self.assertEqual(self.restarts(), 0)

    def test_verify_window_runs_from_restart_return(self):
        # Restart command slower than VERIFY: the verify window
        # starts when the command returns, not at watchdog start.
        slow = os.path.join(self.tmp, "slow-restart.sh")
        with open(slow, "w") as f:
            f.write(f"""#!/bin/bash
sleep 3
sleep 30 >/dev/null 2>&1 & echo $! > "{self.tmp}/daemon.pid"
python3 - "{self.data}" "$(cat {self.tmp}/daemon.pid)" <<'PY'
import json, sys
data, pid = sys.argv[1], int(sys.argv[2])
open(data + "/watch.lock", "w").write(json.dumps({{"pid": pid}}))
open(data + "/heartbeat", "w").write(json.dumps(
    {{"pid": pid, "connected": True}}))
PY
echo started
""")
        os.chmod(slow, 0o755)
        self.supposed_dead()
        out = self.run_wd(WA_RESTART_CMD=slow, WA_WATCHDOG_VERIFY_SECS="2")
        self.assertEqual(out["action"], "restarted")

    def test_run_sh_start_setsid_and_stop_cleans_up(self):
        home = os.path.join(self.tmp, "install")
        os.makedirs(os.path.join(home, "data"))
        import shutil
        shutil.copy(os.path.join(ROOT, "run.sh"), home)
        with open(os.path.join(home, "wa.js"), "w") as f:
            f.write("""
const fs = require('fs');
const stat = fs.readFileSync(`/proc/${process.pid}/stat`, 'utf8');
const ps = stat.slice(stat.lastIndexOf(')') + 2).split(' ')[19];
fs.writeFileSync('data/watch.lock', JSON.stringify(
  {pid: process.pid, procStart: ps, command: 'watch'}));
fs.writeFileSync('data/heartbeat', JSON.stringify(
  {pid: process.pid, connected: true}));
setInterval(() => {}, 1000);
""")
        r = subprocess.run(["bash", os.path.join(home, "run.sh"), "start"],
                           capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        pid = int(open(os.path.join(home, "data", "watch.pid")).read())
        self.addCleanup(lambda: _kill_quiet(pid))
        # setsid: daemon leads its own process group, so a hook
        # timeout killing the watchdog's group cannot kill it.
        self.assertEqual(os.getpgid(pid), pid)
        r = subprocess.run(["bash", os.path.join(home, "run.sh"), "stop"],
                           capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        for _ in range(50):
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.1)
        else:
            self.fail("daemon still alive after stop")
        self.assertFalse(os.path.exists(
            os.path.join(home, "data", "watch.pid")))
        self.assertFalse(os.path.exists(
            os.path.join(home, "data", "watch.lock")))

    def test_hook_missing_watchdog_alerts_once(self):
        stub = os.path.join(self.tmp, "hook-runtime.sh")
        with open(stub, "w") as f:
            f.write('wake() { echo "WAKE $1"; }\n'
                    'silent() { echo "SILENT $1"; }\n'
                    'log() { :; }\n')
        env = {**os.environ, "HATCH_HOOK_RUNTIME": stub,
               "WA_HOME": self.tmp, "WA_DATA": self.data}
        script = os.path.join(ROOT, "examples", "wa-notify-watch.sh")
        r1 = subprocess.run(["bash", script], env=env,
                            capture_output=True, text=True, timeout=30)
        self.assertIn("WAKE", r1.stdout, r1.stderr)
        r2 = subprocess.run(["bash", script], env=env,
                            capture_output=True, text=True, timeout=30)
        self.assertIn("SILENT", r2.stdout, r2.stderr)
        # Synthetic alert persists: after the re-alert interval
        # (marker mtime) it wakes again, then dedupes again -
        # not one wake followed by permanent silence.
        marker = os.path.join(self.data, "watchdog-hook-alerted")
        old = time.time() - 4 * 3600
        os.utime(marker, (old, old))
        r3 = subprocess.run(["bash", script], env=env,
                            capture_output=True, text=True, timeout=30)
        self.assertIn("WAKE", r3.stdout, r3.stderr)
        r4 = subprocess.run(["bash", script], env=env,
                            capture_output=True, text=True, timeout=30)
        self.assertIn("SILENT", r4.stdout, r4.stderr)

    def test_run_sh_stop_does_not_kill_reused_pid(self):
        import shutil
        home = os.path.join(self.tmp, "install")
        os.makedirs(os.path.join(home, "data"))
        shutil.copy(os.path.join(ROOT, "run.sh"), home)
        victim = subprocess.Popen(["sleep", "30"])
        self.addCleanup(lambda: victim.poll() is None and victim.kill())
        # Lock records a procStart that does not match the live
        # process: pid was reused, stop must not signal it.
        with open(os.path.join(home, "data", "watch.lock"), "w") as f:
            json.dump({"pid": victim.pid, "procStart": "1"}, f)
        with open(os.path.join(home, "data", "watch.pid"), "w") as f:
            f.write(f"{victim.pid}\n")
        r = subprocess.run(["bash", os.path.join(home, "run.sh"), "stop"],
                           capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIsNone(victim.poll())
        self.assertFalse(os.path.exists(
            os.path.join(home, "data", "watch.pid")))
        # The stale lock (recorded identity dead) is removed by
        # stop, so it cannot keep the watchdog restarting.
        self.assertFalse(os.path.exists(
            os.path.join(home, "data", "watch.lock")))
        # Fallback path: only watch.pid, pointing at a non-wa
        # process - also must not be signalled.
        with open(os.path.join(home, "data", "watch.pid"), "w") as f:
            f.write(f"{victim.pid}\n")
        r = subprocess.run(["bash", os.path.join(home, "run.sh"), "stop"],
                           capture_output=True, text=True, timeout=30)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIsNone(victim.poll())


if __name__ == "__main__":
    unittest.main()
