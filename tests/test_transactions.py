import json
import io
import sqlite3
import subprocess
import sys
import unittest
from unittest.mock import patch

from redelivery.probe import ProbeError
from redelivery.transactions import transaction_demo
from redelivery.__main__ import main


class TransactionCrash(unittest.TestCase):
    def test_real_worker_exit_and_replay_for_three_commit_strategies(self):
        cases = [("marker-first", [0, 0, 0], [0, 1, 1], "lost_effect", 1),
                 ("effect-first", [0, 1, 2], [0, 0, 1], "duplicate_effects", 1),
                 ("atomic", [0, 1, 1], [0, 1, 1], "one_effect", 0)]
        for strategy, effects, markers, verdict, code in cases:
            with self.subTest(strategy=strategy):
                result = subprocess.run([sys.executable, "-m", "redelivery", "transaction-demo", "--strategy", strategy],
                                        capture_output=True, text=True, timeout=15)
                self.assertEqual(result.returncode, code, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report["effects"], effects)
                self.assertEqual(report["markers"], markers)
                self.assertEqual(report["verdict"], verdict)
                self.assertEqual(report["worker_exits"], [17, 0])

    def test_invalid_strategy_does_not_start_process(self):
        with patch("redelivery.transactions.subprocess.run") as worker:
            with self.assertRaises(ProbeError):
                transaction_demo("unknown")
            worker.assert_not_called()

    def test_unexpected_worker_exit_is_inconclusive(self):
        with patch("redelivery.transactions.subprocess.run", return_value=subprocess.CompletedProcess([], 0)):
            with self.assertRaisesRegex(ProbeError, "expected 17"):
                transaction_demo("atomic")

    def test_worker_timeout_is_inconclusive(self):
        with patch("redelivery.transactions.subprocess.run", side_effect=subprocess.TimeoutExpired("worker", 5)):
            with self.assertRaisesRegex(ProbeError, "exceeded 5 seconds"):
                transaction_demo("atomic")

    def test_database_failure_returns_inconclusive_not_duplicate(self):
        with patch.object(sys, "argv", ["redelivery", "transaction-demo"]), patch(
                "redelivery.transactions.sqlite3.connect", side_effect=sqlite3.OperationalError("test storage failure")), patch(
                "sys.stderr", new_callable=io.StringIO) as error:
            self.assertEqual(main(), 2)
            self.assertIn("inconclusive", error.getvalue())
