"""Disposable reference consumers. The first ACK is lost *after* SQLite commits."""
import json
import math
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory


@contextmanager
def consumer(mode, visibility_delay=0, *, concurrent=False):
    if mode not in {"naive", "idempotent", "check-then-write"}:
        raise ValueError("unknown consumer mode")
    if mode == "check-then-write" and not concurrent:
        raise ValueError("check-then-write requires the concurrent demo")
    if not math.isfinite(visibility_delay) or not 0 <= visibility_delay <= 60:
        raise ValueError("visibility_delay must be finite and between 0 and 60")
    with TemporaryDirectory() as scratch:
        database = Path(scratch) / "effects.db"
        with closing(sqlite3.connect(database)) as db:
            db.execute("CREATE TABLE effects (event_id TEXT NOT NULL, visible_at REAL NOT NULL)")
            if mode == "idempotent":
                db.execute("CREATE UNIQUE INDEX once_per_event ON effects(event_id)")
            db.commit()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if not self.path.startswith("/effects/"):
                    self.send_error(404)
                    return
                key = self.path[len("/effects/"):]
                with closing(sqlite3.connect(database)) as db:
                    row = db.execute("SELECT COUNT(*) FROM effects WHERE event_id=? AND visible_at<=?",
                                     (key, time.monotonic())).fetchone()
                data = json.dumps({"count": row[0]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self):
                if self.path != "/events":
                    self.send_error(404)
                    return
                try:
                    size = int(self.headers.get("Content-Length", "0"))
                    if not 0 < size <= 4096:
                        raise ValueError
                    key = json.loads(self.rfile.read(size))["event_id"]
                    if not isinstance(key, str) or not key or key != self.headers.get("Idempotency-Key"):
                        raise ValueError
                except (ValueError, TypeError, KeyError, UnicodeError):
                    self.send_error(400)
                    return
                if mode == "check-then-write":
                    # Deliberately split the read and write transactions. Force
                    # both handlers to see zero before either is allowed to write.
                    with closing(sqlite3.connect(database)) as db:
                        exists = db.execute("SELECT COUNT(*) FROM effects WHERE event_id=?", (key,)).fetchone()[0]
                    if exists:
                        self.send_response(204)
                        self.end_headers()
                        return
                    try:
                        self.server.write_barrier.wait()
                    except threading.BrokenBarrierError:
                        self.send_error(503)
                        return
                with closing(sqlite3.connect(database)) as db, db:
                    db.execute("INSERT INTO effects VALUES (?, ?) ON CONFLICT DO NOTHING",
                               (key, time.monotonic() + visibility_delay))
                if not concurrent and not self.server.ack_dropped:
                    self.server.ack_dropped = True
                    self.close_connection = True
                    return
                self.send_response(204)
                self.end_headers()

        server_class = ThreadingHTTPServer if concurrent else HTTPServer
        with server_class(("127.0.0.1", 0), Handler) as server:
            server.ack_dropped = False
            server.write_barrier = threading.Barrier(2, timeout=2)
            t = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True)
            t.start()
            try:
                yield f"http://127.0.0.1:{server.server_port}"
            finally:
                server.shutdown()
                t.join()
