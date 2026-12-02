"""Exercise event identity against a durable SQLite business row."""
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier, BrokenBarrierError


EVENT_ID = "print-1"
ORIGINAL = b'{"copies":1}'
CHANGED = b'{"copies":2}'


def initialize(database):
    with closing(sqlite3.connect(database)) as db:
        db.execute("CREATE TABLE jobs (event_id TEXT NOT NULL PRIMARY KEY, payload BLOB NOT NULL)")


def submit(database, event_id, payload):
    """Insert once; compare a replay against the stored bytes in the same transaction."""
    with closing(sqlite3.connect(database)) as db, db:
        result = db.execute("INSERT INTO jobs VALUES (?, ?) ON CONFLICT(event_id) DO NOTHING",
                            (event_id, payload))
        if result.rowcount == 1:
            return "inserted"
        stored, = db.execute("SELECT payload FROM jobs WHERE event_id = ?", (event_id,)).fetchone()
        return "replayed" if stored == payload else "payload_mismatch"


def stored_payloads(database, event_id):
    with closing(sqlite3.connect(database)) as db:
        rows = db.execute("SELECT payload FROM jobs WHERE event_id = ?", (event_id,)).fetchall()
    return [row[0] for row in rows]


def payload_demo():
    decisions = []
    effects = [0]
    observed = []
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "jobs.db"
        initialize(database)
        for payload in (ORIGINAL, ORIGINAL, CHANGED):
            decisions.append(submit(database, EVENT_ID, payload))
            rows = stored_payloads(database, EVENT_ID)
            effects.append(len(rows))
            observed.append(rows[0] if len(rows) == 1 else None)
    passed = (
        decisions == ["inserted", "replayed", "payload_mismatch"]
        and effects == [0, 1, 1, 1]
        and all(payload == ORIGINAL for payload in observed)
    )
    return {"mode": "payload_identity", "event_id": EVENT_ID, "decisions": decisions, "effects": effects,
            "stored_payload": observed[-1].decode("utf-8") if observed[-1] is not None else None,
            "verdict": "one_effect" if passed else "payload_contract_failed"}


def _submit_concurrently(database, submissions):
    gate = Barrier(len(submissions), timeout=5)

    def compete(submission):
        gate.wait()
        return submit(database, *submission)

    try:
        with ThreadPoolExecutor(max_workers=len(submissions)) as pool:
            return list(pool.map(compete, submissions))
    except BrokenBarrierError as error:
        raise ValueError("concurrent payload start barrier timed out") from error


def concurrent_payload_demo(*, same_payload=False):
    payloads = (ORIGINAL, ORIGINAL if same_payload else CHANGED)
    expected_second = "replayed" if same_payload else "payload_mismatch"
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "jobs.db"
        initialize(database)
        before = stored_payloads(database, EVENT_ID)

        decisions = _submit_concurrently(database, [(EVENT_ID, payload) for payload in payloads])
        after = stored_payloads(database, EVENT_ID)
    winner = [payload for payload, decision in zip(payloads, decisions) if decision == "inserted"]
    passed = (
        not before
        and sorted(decisions) == ["inserted", expected_second]
        and after == winner and len(after) == 1
    )
    return {
        "mode": "payload_identity_concurrent", "event_id": EVENT_ID,
        "attempts": [{"payload": payload.decode("utf-8"), "decision": decision}
                     for payload, decision in zip(payloads, decisions)],
        "effects": [len(before), len(after)],
        "stored_payload": after[0].decode("utf-8") if len(after) == 1 else None,
        "verdict": "one_effect" if passed else "payload_contract_failed",
    }


def stored_jobs(database):
    with closing(sqlite3.connect(database)) as db:
        return db.execute("SELECT event_id, payload FROM jobs ORDER BY event_id").fetchall()


def concurrent_distinct_events_demo():
    submissions = [("print-1", ORIGINAL), ("print-2", ORIGINAL)]
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "jobs.db"
        initialize(database)
        before = stored_jobs(database)
        decisions = _submit_concurrently(database, submissions)
        after = stored_jobs(database)
    passed = not before and decisions == ["inserted", "inserted"] and after == submissions
    return {
        "mode": "payload_identity_distinct_events",
        "attempts": [{"event_id": event_id, "payload": payload.decode("utf-8"), "decision": decision}
                     for (event_id, payload), decision in zip(submissions, decisions)],
        "effects": [len(before), len(after)],
        "stored_jobs": [{"event_id": event_id, "payload": payload.decode("utf-8")} for event_id, payload in after],
        "verdict": "two_effects" if passed else "payload_contract_failed",
    }
