"""Inject a process exit between SQLite commits, then replay the same event."""
import os
import sqlite3
import subprocess
import sys
import uuid
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from .probe import ProbeError

STRATEGIES = ("marker-first", "effect-first", "atomic")
CRASH_EXIT = 17


def consume(database, strategy, key, crash, before_commit=False):
    with closing(sqlite3.connect(database)) as db:
        if db.execute("SELECT COUNT(*) FROM inbox WHERE event_id=?", (key,)).fetchone()[0]:
            return
        if strategy == "atomic":
            with db:
                db.execute("INSERT INTO inbox VALUES (?)", (key,))
                db.execute("INSERT INTO effects VALUES (?, ?)", (key, "print.test"))
                if crash and before_commit:
                    # Exit without unwinding the SQLite context manager, as a
                    # process failure would. Recovery happens on reopening.
                    os._exit(CRASH_EXIT)
            if crash:
                os._exit(CRASH_EXIT)
        else:
            first = "inbox" if strategy == "marker-first" else "effects"
            for index, table in enumerate((first, "effects" if first == "inbox" else "inbox")):
                with db:
                    if table == "inbox":
                        db.execute("INSERT INTO inbox VALUES (?)", (key,))
                    else:
                        db.execute("INSERT INTO effects VALUES (?, ?)", (key, "print.test"))
                if crash and index == 0:
                    os._exit(CRASH_EXIT)


def transaction_demo(strategy, before_commit=False):
    if strategy not in STRATEGIES:
        raise ProbeError("unknown transaction strategy")
    if before_commit and strategy != "atomic":
        raise ProbeError("--before-commit requires --strategy atomic")
    key = str(uuid.uuid4())
    effects, markers, exits = [0], [0], []
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "transactions.db"
        with closing(sqlite3.connect(database)) as db, db:
            db.execute("CREATE TABLE inbox (event_id TEXT PRIMARY KEY)")
            db.execute("CREATE TABLE effects (event_id TEXT NOT NULL, action TEXT NOT NULL)")
        for phase, expected_exit in (("crash", CRASH_EXIT), ("replay", 0)):
            if phase == "crash" and before_commit:
                phase = "crash-before-commit"
            try:
                result = subprocess.run([sys.executable, "-m", "redelivery.transactions", "--worker",
                                         str(database), strategy, key, phase],
                                        capture_output=True, text=True, timeout=5)
            except subprocess.TimeoutExpired as error:
                raise ProbeError("transaction worker exceeded 5 seconds") from error
            if result.returncode != expected_exit:
                raise ProbeError(f"transaction worker returned {result.returncode}, expected {expected_exit}")
            exits.append(result.returncode)
            # Both queries occur after that worker has exited; these are durable rows.
            with closing(sqlite3.connect(database)) as db:
                markers.append(db.execute("SELECT COUNT(*) FROM inbox WHERE event_id=?", (key,)).fetchone()[0])
                effects.append(db.execute("SELECT COUNT(*) FROM effects WHERE event_id=?", (key,)).fetchone()[0])
            if phase == "crash-before-commit" and (markers[-1] or effects[-1]):
                raise ProbeError("pre-commit crash left persisted rows; rollback not verified")
        if markers[-1] != 1:
            raise ProbeError("replay did not persist one deduplication marker")
    verdict = "lost_effect" if effects[-1] == 0 else "one_effect" if effects[-1] == 1 else "duplicate_effects"
    report = {"event_id": key, "action": "print.test", "mode": "transaction_crash", "strategy": strategy,
              "worker_exits": exits, "effects": effects, "markers": markers, "verdict": verdict}
    if before_commit:
        report["crash_point"] = "before_commit"
    return report


if __name__ == "__main__":
    if (len(sys.argv) != 6 or sys.argv[1] != "--worker" or sys.argv[3] not in STRATEGIES
            or sys.argv[5] not in {"crash", "replay", "crash-before-commit"}
            or (sys.argv[5] == "crash-before-commit" and sys.argv[3] != "atomic")):
        raise SystemExit("This module is an internal transaction-demo worker.")
    consume(Path(sys.argv[2]), sys.argv[3], sys.argv[4], sys.argv[5] != "replay",
            before_commit=sys.argv[5] == "crash-before-commit")
