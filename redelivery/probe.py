"""The observer is independent evidence: an HTTP success is not a business effect."""
import http.client
import ipaddress
import json
import math
import socket
import time
import uuid
from urllib.parse import urlsplit


class ProbeError(ValueError):
    pass


def endpoint(url):
    parts = urlsplit(url)
    if (parts.scheme != "http" or not parts.hostname or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment or parts.path not in ("", "/")):
        raise ProbeError("use a plain HTTP loopback origin, e.g. http://127.0.0.1:8080")
    host = "127.0.0.1" if parts.hostname == "localhost" else parts.hostname
    try:
        local = ipaddress.ip_address(host).is_loopback
    except ValueError:
        local = False
    if not local:
        raise ProbeError("only loopback addresses are supported; use a disposable test service")
    port = parts.port if parts.port is not None else 80
    if not port:
        raise ProbeError("port must be between 1 and 65535")
    return host, port


def exchange(address, method, path, body=None, headers=None, timeout=3):
    conn = http.client.HTTPConnection(*address, timeout=timeout)
    try:
        conn.request(method, path, body, headers or {})
        response = conn.getresponse()
        # The POST body is irrelevant; only the read model is a source of evidence.
        return response.status, response.read(65537) if method == "GET" else b""
    finally:
        conn.close()


def read_count(address, key, timeout=3):
    status, data = exchange(address, "GET", "/effects/" + key, timeout=timeout)
    if status != 200 or len(data) > 65536:
        raise ProbeError(f"observer must return a small JSON count (HTTP {status})")
    try:
        result = json.loads(data)["count"]
    except (ValueError, KeyError, TypeError, UnicodeError) as exc:
        raise ProbeError("observer must return JSON: {\"count\": <nonnegative integer>}") from exc
    if type(result) is not int or result < 0:
        raise ProbeError("observer count must be a nonnegative integer")
    return result


def probe(url, observe_seconds=0):
    if not math.isfinite(observe_seconds) or not 0 <= observe_seconds <= 60:
        raise ProbeError("observe_seconds must be finite and between 0 and 60")
    address = endpoint(url)
    key = str(uuid.uuid4())
    body = json.dumps({"event_id": key, "action": "print.test"}, sort_keys=True).encode()
    headers = {"Content-Type": "application/json", "Idempotency-Key": key}

    def count(timeout=3):
        return read_count(address, key, timeout)

    def observe(previous, wait_entire_window):
        # First confirm a write before replaying. After replay, keep watching even
        # when count=1: a delayed second effect would otherwise be a false pass.
        deadline = time.monotonic() + observe_seconds
        seen = previous
        while True:
            remaining = deadline - time.monotonic()
            final_sample = remaining <= 0
            # Take a final snapshot at the boundary. Returning the previous poll
            # would leave up to 50 ms of the requested window unobserved.
            timeout = 3 if final_sample else min(3, remaining)
            current = count(timeout)
            if current < seen:
                raise ProbeError("observer count decreased; cannot evaluate an append-only effect")
            seen = current
            if seen > 1 or (seen == 1 and not wait_entire_window) or final_sample:
                return seen
            remaining = deadline - time.monotonic()
            if remaining > 0:
                time.sleep(min(0.05, remaining))

    before = count()
    if before != 0:
        raise ProbeError("fresh event already present; observer must count by event_id")

    def deliver(allow_lost_ack):
        try:
            status, _ = exchange(address, "POST", "/events", body, headers)
            return status
        except (http.client.RemoteDisconnected, ConnectionResetError, socket.timeout):
            if allow_lost_ack:
                return "ack_unavailable"
            raise ProbeError("second delivery was not acknowledged")

    first = deliver(True)
    seen = observe(0, False)
    if not (first == "ack_unavailable" or 200 <= first < 300):
        raise ProbeError(f"first delivery returned HTTP {first}; observed effects={seen}")
    if seen == 0:
        raise ProbeError("first effect is not observable within the observation window; no replay sent")
    if seen > 1:
        return {"event_id": key, "deliveries": [first], "effects": [before, seen],
                "verdict": "duplicate_effects"}
    second = deliver(False)
    after = observe(seen, True)
    if not (200 <= second < 300 or second == 409):
        raise ProbeError(f"replay returned HTTP {second}; observed effects={after}")
    report = {"event_id": key, "deliveries": [first, second], "effects": [before, seen, after],
              "verdict": "one_effect" if after == 1 else "duplicate_effects"}
    if observe_seconds:
        report["observation_seconds"] = observe_seconds
    return report
