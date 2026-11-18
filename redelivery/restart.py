"""Restart disposable worker processes while preserving the same SQLite file."""
import http.client
import json
import queue
import socket
import sqlite3
import subprocess
import sys
import threading
import uuid
from contextlib import closing, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from .reference import initialize, serve
from .probe import ProbeError, endpoint, exchange, read_count


@contextmanager
def _child(database, mode):
    process = subprocess.Popen([sys.executable, "-u", "-m", "redelivery.restart", "--worker",
                                str(database), mode], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               text=True)
    ready = queue.Queue()
    reader = threading.Thread(target=lambda: ready.put(process.stdout.readline()), daemon=True)
    reader.start()
    try:
        try:
            origin = ready.get(timeout=5).strip()
        except queue.Empty as error:
            raise ProbeError("restart worker did not become ready within 5 seconds") from error
        if not origin:
            raise ProbeError("restart worker exited without publishing its loopback origin")
        endpoint(origin)
        yield origin, process.pid
    finally:
        if process.poll() is None:
            process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3)
        reader.join(timeout=1)
        process.stdout.close()


def restart_demo(mode):
    if mode not in {"naive", "idempotent"}:
        raise ProbeError("restart demo supports naive or idempotent consumers")
    key = str(uuid.uuid4())
    body = json.dumps({"event_id": key, "action": "print.test"}, sort_keys=True).encode()
    headers = {"Content-Type": "application/json", "Idempotency-Key": key}
    effects, persisted, statuses, pids = [0], [], [], []
    with TemporaryDirectory() as tmp:
        database = Path(tmp) / "effects.db"
        initialize(database, mode)
        for expected_before in (0, 1):
            with _child(database, mode) as (origin, pid):
                pids.append(pid)
                address = endpoint(origin)
                if read_count(address, key) != expected_before:
                    raise ProbeError("restarted observer does not match the confirmed database state")
                try:
                    status, _ = exchange(address, "POST", "/events", body, headers)
                except (http.client.RemoteDisconnected, ConnectionResetError, socket.timeout):
                    status = "ack_unavailable"
                if status != "ack_unavailable" and not (200 <= status < 300 or status == 409):
                    raise ProbeError(f"restart delivery returned HTTP {status}")
                statuses.append(status)
                effects.append(read_count(address, key))
                if effects[-1] < 1 or (expected_before == 0 and effects[-1] != 1):
                    raise ProbeError("first committed write must be observable before restart and replay")
            # The child is stopped before reopening SQLite from the controller.
            with closing(sqlite3.connect(database)) as db:
                count = db.execute("SELECT COUNT(*) FROM effects WHERE event_id=?", (key,)).fetchone()[0]
            persisted.append(count)
            if count != effects[-1]:
                raise ProbeError("persisted SQLite rows differ from the observed business effect")
    return {"event_id": key, "mode": "restart", "restarts": 1, "process_ids": pids,
            "deliveries": statuses, "effects": effects, "persisted_counts": persisted,
            "verdict": "one_effect" if effects[-1] == 1 else "duplicate_effects"}


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] != "--worker" or sys.argv[3] not in {"naive", "idempotent"}:
        raise SystemExit("This module is an internal restart-demo worker.")
    with serve(Path(sys.argv[2]), sys.argv[3]) as origin:
        print(origin, flush=True)
        threading.Event().wait()
