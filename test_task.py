import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import journal_task
from meshlib import journal, state, transport

HERE = Path(__file__).resolve().parent
START = "2026-12-26T07:00:00.000Z"
KEY = "j" * 64


class TaskTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.root = self.home / ".agentmemory-mesh"
        self.root.mkdir()
        am = self.home / ".agentmemory"
        am.mkdir()
        (am / "secret").write_text("local")
        self.start_patch(state, "ROOT", self.root)
        self.start_patch(state, "HOME", am)
        self.start_patch(transport, "HOME", am)
        self.start_patch(transport, "secret", lambda: "local")
        self.key = self.root / "journal.key"
        self.key.write_text(KEY)
        self.roster = self.root / "journal-peers.json"
        self.roster.write_text(json.dumps([f"https://{p}.example.ts.net" for p in "abc"]))

    def start_patch(self, obj, name, value):
        p = patch.object(obj, name, value)
        self.addCleanup(p.stop)
        p.start()

    def test_preflight(self):
        self.assertEqual(journal_task.validate(START), KEY)
        for bad in (journal.START, "2026-12-26", "2026-12-26T07:00:00Z"):
            with self.assertRaises(transport.Failure):
                journal_task.validate(bad)
        for bad in ("short", "a"*32+"!", "local"):
            self.key.write_text(bad)
            with self.assertRaises(transport.Failure):
                journal_task.validate(START)
        self.key.write_text(KEY)
        lab = self.root / "phase2"
        lab.mkdir()
        (lab / "mesh-lab.key").write_text(KEY)
        with self.assertRaises(transport.Failure):
            journal_task.validate(START)
        (lab / "mesh-lab.key").write_text("x"*64)
        self.roster.write_text(json.dumps(["https://a.example.ts.net"]*3))
        with self.assertRaises(transport.Failure):
            journal_task.validate(START)

    def test_restart_and_clean_stop(self):
        import io
        self.start_patch(sys, "stderr", io.StringIO())
        self.start_patch(sys, "argv", ["task", "--start-after", START])
        with patch.object(journal_task.journal_service, "run",
                          side_effect=[TimeoutError(KEY), 0]) as run:
            self.assertEqual(journal_task.main(), 1)
            report = (self.root / "journal-last-failure.json").read_text()
            self.assertNotIn(KEY, report)
            self.assertEqual(json.loads(report)["error"], "TimeoutError")
            self.assertEqual(journal_task.main(), 0)
            run.assert_called_with(token=KEY, start=START)

    def test_retired_entry_required(self):
        bridge = state.HOME / "bridge"
        bridge.mkdir()
        (bridge / "mesh_sync.py").touch()
        with self.assertRaises(transport.Failure):
            journal_task.validate(START)

    @unittest.skipUnless(sys.platform == "win32", "Windows only")
    def test_windowless_listener_restart(self):
        # Run the two-cycle HTTP/SSE/offline test in a real windowless interpreter.
        # The fixture uses temporary state, ephemeral ports and fake upstream APIs.
        code = (
            "import io,sys,unittest; "
            "suite=unittest.defaultTestLoader.loadTestsFromName("
            "'test_journal.Suite.test_isolated_service_lifecycle'); "
            "r=unittest.TextTestRunner(stream=io.StringIO()).run(suite); "
            "sys.exit(0 if r.testsRun==1 and r.wasSuccessful() and not r.skipped else 1)"
        )
        subprocess.run([str(Path(sys.executable).with_name("pythonw.exe")), "-B", "-E", "-s",
                        "-c", code], cwd=HERE, timeout=45, check=True,
                       creationflags=subprocess.CREATE_NO_WINDOW)

    @unittest.skipUnless(sys.platform == "win32", "Windows only")
    def test_windowless_preflight_and_failure(self):
        import os
        env = dict(os.environ, USERPROFILE=str(self.home), AGENTMEMORY_SECRET="local")
        cmd = [str(Path(sys.executable).with_name("pythonw.exe")), "-B", "-E", "-s",
               str(HERE / "journal_task.py"), "--start-after", START]
        def invoke(*args):
            return subprocess.run(cmd + list(args), env=env, cwd=self.home, timeout=20,
                                  creationflags=subprocess.CREATE_NO_WINDOW).returncode
        self.assertEqual(invoke("--check"), 0)
        self.key.unlink()
        self.assertEqual(invoke(), 1)
        self.assertTrue((self.root / "journal-last-failure.json").exists())
        self.key.write_text(KEY)
        self.assertEqual(invoke("--check"), 0)
        self.assertFalse((self.root / "journal.sqlite").exists())

    @unittest.skipUnless(sys.platform == "win32", "Windows only")
    def test_task_definition(self):
        script = """
        $ErrorActionPreference='Stop'
        $python = $env:MESH_TEST_PYTHON
        $t = & ./journal-task.ps1 plan -PythonPath $python -StartAfter '2026-12-26T07:00:00.000Z'
        $l = & ./journal-task.ps1 plan -PythonPath $python -StartAfter '2026-12-26T07:00:00.000Z' -LoginOnly
        if ($t.Triggers.Count -ne 2 -or $t.Triggers.CimClass.CimClassName -notcontains 'MSFT_TaskBootTrigger' -or
            $l.Triggers.Count -ne 1 -or $l.Triggers[0].CimClass.CimClassName -ne 'MSFT_TaskLogonTrigger' -or
            $t.Principal.LogonType -ne 'S4U' -or $l.Principal.LogonType -ne 'Interactive' -or
            $t.Settings.ExecutionTimeLimit -ne 'PT0S' -or !$t.Settings.Hidden -or
            $t.Settings.RestartCount -ne 999 -or $t.Settings.RestartInterval -ne 'PT2M' -or
            $t.Settings.MultipleInstances -ne 2 -or $t.Actions.Count -ne 1 -or
            $t.Actions[0].Execute -notlike '*pythonw.exe' -or
            $t.Actions[0].Arguments -ne ('-B -E -s "' + (Resolve-Path ./journal_task.py).Path +
              '" --start-after 2026-12-26T07:00:00.000Z')) { throw 'unexpected task' }
        """
        import os
        subprocess.run(["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
                       env=dict(os.environ, MESH_TEST_PYTHON=sys.executable),
                       cwd=HERE, timeout=40, creationflags=subprocess.CREATE_NO_WINDOW, check=True)
