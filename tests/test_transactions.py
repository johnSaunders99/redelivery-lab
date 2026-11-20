import json
import io
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from unittest.mock import patch

from redelivery.probe import ProbeError
from redelivery.transactions import transaction_demo
from redelivery.__main__ import main


class TransactionCrash(unittest.TestCase):
    def test_atomic_crash_before_commit_rolls_back_both_rows(self):
        result = subprocess.run([sys.executable, "-m", "redelivery", "transaction-demo",
                                 "--strategy", "atomic", "--before-commit"],
                                capture_output=True, text=True, timeout=15)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["crash_point"], "before_commit")
        self.assertEqual(report["worker_exits"], [17, 0])
        self.assertEqual(report["effects"], [0, 0, 1])
        self.assertEqual(report["markers"], [0, 0, 1])
        self.assertEqual(report["verdict"], "one_effect")

    def test_before_commit_rejects_split_strategies_before_launch(self):
        for strategy in ("marker-first", "effect-first"):
            with self.subTest(strategy=strategy), patch("redelivery.transactions.subprocess.run") as worker:
                with self.assertRaisesRegex(ProbeError, "requires --strategy atomic"):
                    transaction_demo(strategy, before_commit=True)
                worker.assert_not_called()

    def test_before_commit_does_not_pass_if_a_row_survived(self):
        def worker(command, **_kwargs):
            with closing(sqlite3.connect(command[4])) as db, db:
                db.execute("INSERT INTO inbox VALUES (?)", (command[6],))
            return subprocess.CompletedProcess(command, 17)

        with patch("redelivery.transactions.subprocess.run", side_effect=worker) as run:
            with self.assertRaisesRegex(ProbeError, "rollback not verified"):
                transaction_demo("atomic", before_commit=True)
            run.assert_called_once()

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
