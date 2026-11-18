import json
import subprocess
import sys
import unittest
from unittest.mock import patch

from redelivery.probe import ProbeError
from redelivery.restart import _child, restart_demo


class RestartReplay(unittest.TestCase):
    def test_two_real_processes_reopen_same_sqlite_file(self):
        for mode, final, exit_code in (("naive", 2, 1), ("idempotent", 1, 0)):
            with self.subTest(mode=mode):
                result = subprocess.run([sys.executable, "-m", "redelivery", "restart-demo", "--consumer", mode],
                                        capture_output=True, text=True, timeout=20)
                self.assertEqual(result.returncode, exit_code, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report["effects"], [0, 1, final])
                self.assertEqual(report["persisted_counts"], [1, final])
                self.assertEqual(report["deliveries"], ["ack_unavailable", "ack_unavailable"])
                self.assertEqual(report["restarts"], 1)
                self.assertEqual(len(report["process_ids"]), 2)
                self.assertTrue(all(type(pid) is int and pid > 0 for pid in report["process_ids"]))

    def test_invalid_mode_does_not_launch_worker(self):
        with patch("redelivery.restart.subprocess.Popen") as launch:
            with self.assertRaises(ProbeError):
                restart_demo("check-then-write")
            launch.assert_not_called()

    def test_startup_failure_is_reported_and_child_is_reaped(self):
        process = subprocess.Popen([sys.executable, "-c", "pass"], stdout=subprocess.PIPE,
                                   stderr=subprocess.DEVNULL, text=True)
        with patch("redelivery.restart.subprocess.Popen", return_value=process):
            with self.assertRaisesRegex(ProbeError, "without publishing"):
                with _child("unused.db", "naive"):
                    self.fail("worker should not become ready")
        self.assertIsNotNone(process.poll())
