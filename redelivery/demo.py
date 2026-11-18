"""Disposable reference consumers. The first ACK is lost after SQLite commits."""
import math
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from .reference import initialize, serve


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
        initialize(database, mode)
        with serve(database, mode, visibility_delay, concurrent) as origin:
            yield origin
