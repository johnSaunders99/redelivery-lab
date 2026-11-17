"""Two simultaneous deliveries, judged by committed business-effect rows."""
import json
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor

from .probe import ProbeError, endpoint, exchange, read_count


def concurrent_probe(url):
    address = endpoint(url)
    key = str(uuid.uuid4())
    body = json.dumps({"event_id": key, "action": "print.test"}, sort_keys=True).encode()
    headers = {"Content-Type": "application/json", "Idempotency-Key": key}
    before = read_count(address, key)
    if before != 0:
        raise ProbeError("fresh event already present; observer must count by event_id")
    start = threading.Barrier(2, timeout=3)

    def deliver():
        start.wait()
        status, _ = exchange(address, "POST", "/events", body, headers)
        return status

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(deliver) for _ in range(2)]
            statuses = [future.result() for future in futures]
    except threading.BrokenBarrierError as error:
        raise ProbeError("concurrent delivery barrier timed out") from error
    after = read_count(address, key)
    if not all(200 <= status < 300 or status == 409 for status in statuses):
        raise ProbeError(f"concurrent deliveries returned HTTP {statuses}; observed effects={after}")
    if after == 0:
        raise ProbeError("effects are not observable after concurrent delivery")
    return {"event_id": key, "mode": "concurrent", "deliveries": statuses,
            "effects": [before, after], "verdict": "one_effect" if after == 1 else "duplicate_effects"}
