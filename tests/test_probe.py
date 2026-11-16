import json
import subprocess
import sys
import time
import unittest
from unittest.mock import patch

from redelivery.demo import consumer
from redelivery.probe import ProbeError, endpoint, probe


class Replay(unittest.TestCase):
    def test_reference_consumers_over_real_http(self):
        for mode, final, exit_code in [("idempotent", 1, 0), ("naive", 2, 1)]:
            with self.subTest(mode=mode):
                with consumer(mode) as url:
                    r = subprocess.run([sys.executable, "-m", "redelivery", "probe", url],
                                       capture_output=True, text=True)
                self.assertEqual(r.returncode, exit_code, r.stderr)
                data = json.loads(r.stdout)
                self.assertEqual(data["deliveries"], ["ack_unavailable", 204])
                self.assertEqual(data["effects"], [0, 1, final])

    def test_external_destinations_and_credentials_rejected(self):
        for url in ("https://example.org", "http://8.8.8.8", "http://user@127.0.0.1",
                    "http://localhost.example", "http://127.0.0.1/redirect", "http://127.0.0.1:0"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                endpoint(url)

    def test_accepted_but_not_written_is_inconclusive(self):
        with patch("redelivery.probe.exchange", side_effect=[
                (200, b'{"count":0}'), (202, b''), (200, b'{"count":0}')]) as request:
            with self.assertRaisesRegex(ProbeError, "not observable"):
                probe("http://localhost:8080")
            self.assertEqual(request.call_count, 3)

    def test_observer_must_report_a_real_count(self):
        for body in (b"{}", b'{"count":true}', b'{"count":-1}'):
            with self.subTest(body=body), patch("redelivery.probe.exchange", return_value=(200, body)):
                with self.assertRaises(ProbeError):
                    probe("http://localhost:8080")

    def test_delayed_sqlite_visibility_over_real_http(self):
        for mode, final, exit_code in [("idempotent", 1, 0), ("naive", 2, 1)]:
            with self.subTest(mode=mode):
                result = subprocess.run([
                    sys.executable, "-m", "redelivery", "demo", "--consumer", mode,
                    "--visibility-delay", "0.08", "--observe-seconds", "0.3"],
                    capture_output=True, text=True)
                self.assertEqual(result.returncode, exit_code, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report["effects"], [0, 1, final])
                self.assertEqual(report["observation_seconds"], 0.3)

    def test_timeout_before_first_visible_write_does_not_replay(self):
        calls = []

        def pending(address, method, path, *args, **kwargs):
            calls.append(method)
            return (202, b"") if method == "POST" else (200, b'{"count":0}')

        started = time.monotonic()
        with patch("redelivery.probe.exchange", side_effect=pending):
            with self.assertRaisesRegex(ProbeError, "no replay sent"):
                probe("http://localhost:8080", observe_seconds=0.06)
        self.assertEqual(calls.count("POST"), 1)
        self.assertGreaterEqual(time.monotonic() - started, 0.06)

    def test_second_delivery_is_observed_for_entire_window(self):
        posts = 0
        replay_started = None

        def delayed_duplicate(address, method, path, *args, **kwargs):
            nonlocal posts, replay_started
            if method == "POST":
                posts += 1
                if posts == 2:
                    replay_started = time.monotonic()
                return 204, b""
            count = 0 if posts == 0 else 1
            if replay_started is not None and time.monotonic() - replay_started >= 0.08:
                count = 2
            return 200, json.dumps({"count": count}).encode()

        with patch("redelivery.probe.exchange", side_effect=delayed_duplicate):
            result = probe("http://localhost:8080", observe_seconds=0.25)
        self.assertEqual(result["effects"], [0, 1, 2])

    def test_decreasing_observer_is_inconclusive(self):
        with patch("redelivery.probe.exchange", side_effect=[
                (200, b'{"count":0}'), (204, b''), (200, b'{"count":1}'),
                (204, b''), (200, b'{"count":0}')]):
            with self.assertRaisesRegex(ProbeError, "count decreased"):
                probe("http://localhost:8080", observe_seconds=0.1)

    def test_final_snapshot_covers_last_poll_interval(self):
        posts = 0
        replay_started = None

        def late_duplicate(address, method, path, *args, **kwargs):
            nonlocal posts, replay_started
            if method == "POST":
                posts += 1
                if posts == 2:
                    replay_started = time.monotonic()
                return 204, b""
            count = min(posts, 1)
            if replay_started is not None and time.monotonic() - replay_started >= 0.015:
                count = 2
            return 200, json.dumps({"count": count}).encode()

        with patch("redelivery.probe.exchange", side_effect=late_duplicate):
            result = probe("http://localhost:8080", observe_seconds=0.03)
        self.assertEqual(result["effects"], [0, 1, 2])

    def test_invalid_windows_are_rejected_before_network_use(self):
        for seconds in (-1, float("inf"), float("nan"), 61):
            with self.subTest(seconds=seconds), patch("redelivery.probe.exchange") as request:
                with self.assertRaises(ProbeError):
                    probe("http://localhost:8080", observe_seconds=seconds)
                request.assert_not_called()

    def test_real_visibility_timeout_returns_inconclusive(self):
        result = subprocess.run([
            sys.executable, "-m", "redelivery", "demo", "--visibility-delay", "0.2",
            "--observe-seconds", "0.02"], capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("no replay sent", result.stderr)


if __name__ == "__main__":
    unittest.main()
