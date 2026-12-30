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

    def test_corrupt_heartbeat_counts_stale(self):
        self.write("watch.pid", f"{os.getpid()}\n", age_secs=3600)
        self.write("watch.lock", {"pid": os.getpid()}, age_secs=3600)
        self.write("heartbeat", "{broken", age_secs=3600)
        out = self.run_wd()
        self.assertEqual(out["action"], "restarted")


if __name__ == "__main__":
    unittest.main()
