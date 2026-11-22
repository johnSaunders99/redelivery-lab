"""Exercise event identity against a durable SQLite business row."""
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory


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


def payload_demo():
    event_id = "print-1"
    original = b'{"copies":1}'
    changed = b'{"copies":2}'
    decisions = []
    effects = [0]
    stored_payloads = []
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "jobs.db"
        initialize(database)
        for payload in (original, original, changed):
            decisions.append(submit(database, event_id, payload))
            with closing(sqlite3.connect(database)) as db:
                rows = db.execute("SELECT payload FROM jobs WHERE event_id = ?", (event_id,)).fetchall()
            effects.append(len(rows))
            stored_payloads.append(rows[0][0] if len(rows) == 1 else None)
    passed = (
        decisions == ["inserted", "replayed", "payload_mismatch"]
        and effects == [0, 1, 1, 1]
        and all(payload == original for payload in stored_payloads)
    )
    return {"mode": "payload_identity", "event_id": event_id, "decisions": decisions, "effects": effects,
            "stored_payload": stored_payloads[-1].decode("utf-8") if stored_payloads[-1] is not None else None,
            "verdict": "one_effect" if passed else "payload_contract_failed"}
