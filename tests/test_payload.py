import json
import sqlite3
import subprocess
import sys
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from redelivery.payload import initialize, submit
from redelivery.payload_restart import UNACKED_VARIANT, _run_worker, payload_ack_loss_race, payload_restart_demo


class PayloadIdentity(unittest.TestCase):
    def test_payload_restart_preserves_original_bytes_in_actual_sqlite(self):
        result = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo", "--restart"],
                                text=True, capture_output=True, timeout=25)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["mode"], "payload_identity_restart")
        self.assertEqual(report["effects"], [0, 1, 1])
        self.assertEqual(report["persisted_counts"], [1, 1])
        self.assertEqual(report["decisions"], ["inserted", "payload_mismatch"])
        self.assertEqual(report["stored_payloads"], ['{"copies":1}', '{"copies":1}'])
        self.assertEqual(report["verdict"], "one_effect")

    def test_payload_restart_accepts_the_original_after_rejecting_a_changed_payload(self):
        command = [sys.executable, "-m", "redelivery", "payload-demo"]
        result = subprocess.run([*command, "--restart", "--confirm-original-replay"],
                                text=True, capture_output=True, timeout=35)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["mode"], "payload_identity_restart")
        self.assertEqual(report["decisions"], ["inserted", "payload_mismatch", "replayed"])
        self.assertEqual(report["effects"], [0, 1, 1, 1])
        self.assertEqual(report["persisted_counts"], [1, 1, 1])
        self.assertEqual(report["stored_payloads"], ['{"copies":1}'] * 3)
        self.assertEqual(report["verdict"], "one_effect")
        for flags in ([], ["--concurrent"]):
            with self.subTest(flags=flags):
                invalid = subprocess.run([*command, *flags, "--confirm-original-replay"],
                                         text=True, capture_output=True, timeout=10)
                self.assertEqual(invalid.returncode, 2)
                self.assertEqual(invalid.stdout, "")

    def test_payload_restart_replays_correctly_after_committed_write_loses_ack(self):
        command = [sys.executable, "-m", "redelivery", "payload-demo"]
        result = subprocess.run([*command, "--restart", "--lose-first-ack"],
                                text=True, capture_output=True, timeout=35)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["decisions"], ["ack_unavailable", "payload_mismatch", "replayed"])
        self.assertEqual(report["effects"], [0, 1, 1, 1])
        self.assertEqual(report["stored_payloads"], ['{"copies":1}'] * 3)
        self.assertEqual(report["verdict"], "one_effect")
        invalid = subprocess.run([*command, "--lose-first-ack"], text=True, capture_output=True, timeout=10)
        self.assertEqual(invalid.returncode, 2, invalid.stderr)

    def test_payload_ack_loss_race_preserves_the_committed_original(self):
        command = [sys.executable, "-m", "redelivery", "payload-demo"]
        result = subprocess.run([*command, "--restart", "--lose-first-ack", "--race-replays"],
                                text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["mode"], "payload_ack_loss_race")
        self.assertEqual(report["first_decision"], "ack_unavailable")
        self.assertEqual(report["replay_decisions"], {"changed": "payload_mismatch", "original": "replayed"})
        self.assertEqual(report["effects"], [0, 1, 1])
        self.assertEqual(report["stored_payloads"], ['{"copies":1}'] * 2)
        self.assertEqual(report["verdict"], "one_effect")
        for flags in ([], ["--concurrent"], ["--restart"]):
            with self.subTest(flags=flags):
                r = subprocess.run([*command, *flags, "--race-replays"], text=True, capture_output=True, timeout=10)
                self.assertEqual(r.returncode, 2)
                self.assertEqual(r.stdout, "")

    def test_payload_ack_loss_race_with_new_event_checks_full_database(self):
        command = [sys.executable, "-m", "redelivery", "payload-demo", "--restart", "--lose-first-ack"]
        result = subprocess.run([*command, "--race-replays", "--with-new-event"],
                                text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["effects"], [0, 1, 2])
        self.assertEqual(report["new_event"], {"event_id": "print-2", "decision": "inserted"})
        self.assertEqual(report["replay_decisions"], {"changed": "payload_mismatch", "original": "replayed"})
        self.assertEqual(report["persisted_jobs"], [
            {"event_id": "print-1", "payload": '{"copies":1}'},
            {"event_id": "print-2", "payload": '{"copies":1}'},
        ])
        self.assertEqual(report["verdict"], "two_effects")
        invalid = subprocess.run([*command, "--with-new-event"], text=True, capture_output=True, timeout=10)
        self.assertEqual(invalid.returncode, 2)
        self.assertIn("--with-new-event requires --race-replays", invalid.stderr)

    def test_payload_ack_loss_race_replays_the_new_event_without_adding_a_third_row(self):
        command = [sys.executable, "-m", "redelivery", "payload-demo", "--restart", "--lose-first-ack", "--race-replays"]
        result = subprocess.run([*command, "--with-new-event", "--replay-new-event"],
                                text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["effects"], [0, 1, 2])
        self.assertEqual(report["new_event"]["event_id"], "print-2")
        self.assertCountEqual(report["new_event"]["decisions"], ["inserted", "replayed"])
        self.assertEqual(report["replay_decisions"], {"changed": "payload_mismatch", "original": "replayed"})
        self.assertEqual(report["persisted_jobs"], [
            {"event_id": "print-1", "payload": '{"copies":1}'},
            {"event_id": "print-2", "payload": '{"copies":1}'},
        ])
        invalid = subprocess.run([*command, "--replay-new-event"], text=True, capture_output=True, timeout=10)
        self.assertEqual(invalid.returncode, 2)
        self.assertIn("--replay-new-event requires --with-new-event", invalid.stderr)

    def test_payload_ack_loss_race_keeps_the_winner_of_a_new_id_conflict(self):
        command = [sys.executable, "-m", "redelivery", "payload-demo", "--restart", "--lose-first-ack",
                   "--race-replays", "--with-new-event"]
        result = subprocess.run([*command, "--replay-new-event", "--conflict-new-event"],
                                text=True, capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        new = report["new_event"]
        self.assertEqual(report["effects"], [0, 1, 2])
        self.assertCountEqual(new["decisions"], ["inserted", "payload_mismatch"])
        self.assertNotEqual(*new["attempted_payloads"])
        winner = new["attempted_payloads"][new["decisions"].index("inserted")]
        self.assertEqual(report["persisted_jobs"], [
            {"event_id": "print-1", "payload": '{"copies":1}'},
            {"event_id": "print-2", "payload": winner},
        ])
        incorrect = subprocess.run([*command, "--conflict-new-event"], capture_output=True, timeout=10)
        self.assertEqual(incorrect.returncode, 2)

    def test_payload_ack_loss_race_reopens_database_after_race(self):
        command = [sys.executable, "-m", "redelivery", "payload-demo", "--restart", "--lose-first-ack"]
        run = subprocess.run([*command, "--race-replays", "--with-new-event", "--replay-new-event",
                              "--conflict-new-event", "--verify-post-race"], capture_output=True, text=True, timeout=30)
        self.assertEqual(run.returncode, 0, run.stderr)
        report = json.loads(run.stdout)
        self.assertEqual(report["effects"], [0, 1, 2])
        self.assertEqual(report["post_race_replays"], {
            "decisions": {"original": "replayed", "changed": "payload_mismatch"},
            "row_counts": [2, 2], "rows_unchanged": True,
        })
        new = report["new_event"]
        winner = new["decisions"].index("inserted")
        self.assertEqual(new["post_race_replays"], {
            "decisions": {name: "replayed" if i == winner else "payload_mismatch"
                          for i, name in enumerate(("original", "changed"))},
            "row_counts": [2, 2], "rows_unchanged": True,
        })
        bad = subprocess.run([*command, "--verify-post-race"], capture_output=True, timeout=10)
        self.assertEqual(bad.returncode, 2)

    def test_post_race_json_whitespace_preserves_exact_bytes(self):
        import subprocess
        import sys
        from pathlib import Path
        from redelivery.payload import stored_jobs

        with TemporaryDirectory() as tmp:
            db = Path(tmp) / "events.sqlite"
            initialize(db)
            self.assertEqual(_run_worker(db, "original", "print-1"), "inserted")
            self.assertEqual(_run_worker(db, "original", "print-2"), "inserted")
            before = stored_jobs(db)
            replay = subprocess.run(
                [sys.executable, "-c",
                 "import sys; from redelivery.payload import submit; "
                 "print(submit(sys.argv[1], 'print-2', b'{ \"copies\": 1 }'))", str(db)],
                capture_output=True, text=True, check=True, timeout=10)
            self.assertEqual(replay.stdout.strip(), "payload_mismatch")
            self.assertEqual(stored_jobs(db), before)
            self.assertEqual(len(before), 2)

        with TemporaryDirectory() as tmp:
            db = Path(tmp) / "order.sqlite"
            initialize(db)
            original = b'{"copies":1,"tray":2}'
            reordered = b'{"tray":2,"copies":1}'
            self.assertEqual(json.loads(original), json.loads(reordered))
            self.assertEqual(submit(db, "print-2", original), "inserted")
            worker = "import sys; from redelivery.payload import submit; print(submit(sys.argv[1], 'print-2', bytes.fromhex(sys.argv[2])))"
            for data, decision in ((reordered, "payload_mismatch"), (original, "replayed")):
                run = subprocess.run([sys.executable, "-c", worker, str(db), data.hex()],
                                     capture_output=True, text=True, check=True, timeout=10)
                self.assertEqual(run.stdout.strip(), decision)
                self.assertEqual(stored_jobs(db), [("print-2", original)])

    def test_post_race_identical_bytes_insert_once_per_distinct_id(self):
        from redelivery.payload import ORIGINAL, stored_jobs

        with TemporaryDirectory() as tmp:
            db = Path(tmp) / "distinct.sqlite"
            initialize(db)
            for event in ("print-1", "print-2"):
                self.assertEqual(_run_worker(db, "original", event), "inserted")
            expected = [("print-1", ORIGINAL), ("print-2", ORIGINAL)]
            self.assertEqual(stored_jobs(db), expected)
            for event in ("print-2", "print-1"):
                self.assertEqual(_run_worker(db, "original", event), "replayed")
                self.assertEqual(stored_jobs(db), expected)

    def test_post_race_conflicting_payload_does_not_affect_other_id(self):
        from redelivery.payload import ORIGINAL, stored_jobs

        with TemporaryDirectory() as tmp:
            db = Path(tmp) / "isolation.sqlite"
            initialize(db)
            for event in ("print-1", "print-2"):
                self.assertEqual(_run_worker(db, "original", event), "inserted")
            self.assertEqual(_run_worker(db, "changed", "print-1"), "payload_mismatch")
            self.assertEqual(_run_worker(db, "original", "print-2"), "replayed")
            self.assertEqual(stored_jobs(db), [("print-1", ORIGINAL), ("print-2", ORIGINAL)])

    def test_post_race_checks_new_id_when_changed_payload_wins(self):
        # Force a specific commit order; the restart workers still use real SQLite.
        def reverse_order(database, submissions):
            return [submit(database, *attempt) for attempt in reversed(submissions)][::-1]

        with patch("redelivery.payload_restart._submit_concurrently", reverse_order):
            report = payload_ack_loss_race(with_new_event=True, replay_new_event=True,
                                           conflict_new_event=True, verify_post_race=True)
        self.assertEqual(report["verdict"], "two_effects")
        self.assertEqual(report["persisted_jobs"][1]["payload"], '{"copies":2}')
        self.assertEqual(report["new_event"]["post_race_replays"]["decisions"],
                         {"original": "payload_mismatch", "changed": "replayed"})

    def test_bad_new_id_replay_fails_even_when_row_count_is_correct(self):
        def misreport(database, variant, event_id="print-1"):
            result = _run_worker(database, variant, event_id)
            return "replayed" if event_id == "print-2" else result

        with patch("redelivery.payload_restart._run_worker", misreport):
            report = payload_ack_loss_race(with_new_event=True, verify_post_race=True)
        self.assertTrue(report["new_event"]["post_race_replays"]["rows_unchanged"])
        self.assertEqual(report["verdict"], "payload_contract_failed")

    def test_payload_restart_does_not_infer_commit_from_lost_ack(self):
        with patch("redelivery.payload_restart._run_worker",
                   side_effect=["ack_unavailable", "payload_mismatch", "replayed"]):
            report = payload_restart_demo(lose_first_ack=True)
            self.assertEqual(report["effects"], [0, 0, 0, 0])
            self.assertEqual(report["verdict"], "payload_contract_failed")
        for code, output in ((17, '{"decision":"inserted"}'), (0, ""), (1, "")):
            with self.subTest(code=code, output=output):
                with patch("redelivery.payload_restart.subprocess.run",
                           return_value=subprocess.CompletedProcess([], code, stdout=output)):
                    with self.assertRaisesRegex(ValueError, "injected post-commit"):
                        _run_worker("not-opened.db", UNACKED_VARIANT)

    def test_payload_restart_does_not_treat_worker_failure_as_rejection(self):
        with patch("redelivery.payload_restart.subprocess.run",
                   return_value=subprocess.CompletedProcess([], 1, stdout='{"decision":"payload_mismatch"}')):
            with self.assertRaisesRegex(ValueError, "worker exited with code 1"):
                _run_worker("not-opened.db", "changed")
        with patch("redelivery.payload_restart.subprocess.run", side_effect=subprocess.TimeoutExpired([], 10)):
            with self.assertRaisesRegex(ValueError, "did not finish"):
                _run_worker("not-opened.db", "changed")
        for flags in (("--concurrent",), ("--same-payload",), ("--different-event-ids",)):
            with self.subTest(flags=flags):
                run = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo", "--restart", *flags],
                                     text=True, capture_output=True, timeout=10)
                self.assertEqual(run.returncode, 2)
                self.assertEqual(run.stdout, "")

    def test_concurrent_payloads_store_only_the_inserted_content(self):
        run = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo", "--concurrent"],
                             text=True, capture_output=True, timeout=15)
        self.assertEqual(run.returncode, 0, run.stderr)
        report = json.loads(run.stdout)
        self.assertEqual(report["mode"], "payload_identity_concurrent")
        by_decision = {attempt["decision"]: attempt["payload"] for attempt in report["attempts"]}
        self.assertEqual(set(by_decision), {"inserted", "payload_mismatch"})
        self.assertEqual({json.loads(value)["copies"] for value in by_decision.values()}, {1, 2})
        self.assertEqual(report["stored_payload"], by_decision["inserted"])
        self.assertEqual(report["effects"], [0, 1])
        self.assertEqual(report["verdict"], "one_effect")

    def test_concurrent_identical_payload_is_replayed_without_second_write(self):
        run = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo", "--concurrent", "--same-payload"],
                             text=True, capture_output=True, timeout=15)
        self.assertEqual(run.returncode, 0, run.stderr)
        report = json.loads(run.stdout)
        self.assertEqual(report["mode"], "payload_identity_concurrent")
        self.assertCountEqual([attempt["decision"] for attempt in report["attempts"]], ["inserted", "replayed"])
        self.assertEqual([attempt["payload"] for attempt in report["attempts"]], [report["stored_payload"]] * 2)
        self.assertEqual(json.loads(report["stored_payload"]), {"copies": 1})
        self.assertEqual(report["effects"], [0, 1])
        self.assertEqual(report["verdict"], "one_effect")

    def test_concurrent_identical_bytes_with_distinct_ids_store_two_jobs(self):
        run = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo", "--concurrent",
                              "--different-event-ids"], text=True, capture_output=True, timeout=15)
        self.assertEqual(run.returncode, 0, run.stderr)
        report = json.loads(run.stdout)
        self.assertEqual(report["mode"], "payload_identity_distinct_events")
        self.assertEqual([x["decision"] for x in report["attempts"]], ["inserted", "inserted"])
        self.assertEqual(report["effects"], [0, 2])
        self.assertEqual(report["stored_jobs"], [
            {"event_id": event, "payload": '{"copies":1}'} for event in ("print-1", "print-2")
        ])
        self.assertEqual(report["verdict"], "two_effects")

    def test_distinct_id_variant_requires_concurrency_and_is_mutually_exclusive(self):
        for flags in (("--different-event-ids",), ("--different-event-ids", "--same-payload", "--concurrent")):
            with self.subTest(flags=flags):
                run = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo", *flags],
                                     text=True, capture_output=True, timeout=10)
                self.assertEqual(run.returncode, 2)
                self.assertEqual(run.stdout, "")

    def test_same_payload_flag_requires_concurrent_mode(self):
        run = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo", "--same-payload"],
                             text=True, capture_output=True, timeout=10)
        self.assertEqual(run.returncode, 2)
        self.assertEqual(run.stdout, "")
        self.assertIn("--same-payload requires --concurrent", run.stderr)

    def test_cli_proves_changed_payload_is_rejected_and_original_is_preserved(self):
        run = subprocess.run([sys.executable, "-m", "redelivery", "payload-demo"],
                             text=True, capture_output=True, timeout=10)
        self.assertEqual(run.returncode, 0, run.stderr)
        result = json.loads(run.stdout)
        self.assertEqual(result["decisions"], ["inserted", "replayed", "payload_mismatch"])
        self.assertEqual(result["effects"], [0, 1, 1, 1])
        self.assertEqual(result["stored_payload"], '{"copies":1}')
        self.assertEqual(result["verdict"], "one_effect")

    def test_conflict_is_key_scoped_and_compares_exact_bytes(self):
        with TemporaryDirectory() as tmp:
            database = Path(tmp) / "jobs.db"
            initialize(database)
            first, reformatted = b'{"copies":1}', b'{ "copies": 1 }'
            self.assertEqual(submit(database, "a", first), "inserted")
            self.assertEqual(submit(database, "a", reformatted), "payload_mismatch")
            self.assertEqual(submit(database, "a", first), "replayed")
            self.assertEqual(submit(database, "b", first), "inserted")
            with closing(sqlite3.connect(database)) as db:
                self.assertEqual(db.execute("SELECT * FROM jobs ORDER BY event_id").fetchall(),
                                 [("a", first), ("b", first)])

    def test_missing_identity_cannot_insert_a_job(self):
        with TemporaryDirectory() as tmp:
            database = Path(tmp) / "jobs.db"
            initialize(database)
            with self.assertRaises(sqlite3.IntegrityError):
                submit(database, None, b'{"copies":1}')
            with closing(sqlite3.connect(database)) as db:
                self.assertEqual(db.execute("SELECT COUNT(*) FROM jobs").fetchone()[0], 0)
