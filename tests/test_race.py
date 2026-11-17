import json
import subprocess
import sys
import threading
import unittest
from unittest.mock import patch

from redelivery.probe import ProbeError
from redelivery.race import concurrent_probe


class ConcurrentReplay(unittest.TestCase):
    def test_real_http_sqlite_race_demo(self):
        for mode, count, exit_code in (("check-then-write", 2, 1), ("idempotent", 1, 0)):
            with self.subTest(mode=mode):
                result = subprocess.run([sys.executable, "-m", "redelivery", "race-demo", "--consumer", mode],
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, exit_code, result.stderr)
                report = json.loads(result.stdout)
                self.assertEqual(report["effects"], [0, count])
                self.assertEqual(report["deliveries"], [204, 204])

    def test_same_event_and_headers_reach_both_workers(self):
        received = []
        both = threading.Barrier(2, timeout=2)

        def exchange(address, method, path, body, headers):
            received.append((body, headers.copy()))
            both.wait()
            return 204, b""

        with patch("redelivery.race.read_count", side_effect=[0, 1]), patch(
                "redelivery.race.exchange", side_effect=exchange):
            report = concurrent_probe("http://127.0.0.1:8080")
        self.assertEqual(received[0], received[1])
        self.assertEqual(json.loads(received[0][0])["event_id"], received[0][1]["Idempotency-Key"])
        self.assertEqual(report["verdict"], "one_effect")

    def test_no_observable_effect_is_inconclusive(self):
        with patch("redelivery.race.read_count", side_effect=[0, 0]), patch(
                "redelivery.race.exchange", return_value=(202, b"")):
            with self.assertRaisesRegex(ProbeError, "not observable"):
                concurrent_probe("http://localhost:8080")

    def test_invalid_target_is_rejected_before_delivery(self):
        with patch("redelivery.race.exchange") as request:
            with self.assertRaises(ProbeError):
                concurrent_probe("http://example.org")
            request.assert_not_called()

    def test_rejected_delivery_is_inconclusive(self):
        with patch("redelivery.race.read_count", side_effect=[0, 1]), patch(
                "redelivery.race.exchange", return_value=(500, b"")):
            with self.assertRaisesRegex(ProbeError, "HTTP"):
                concurrent_probe("http://localhost:8080")
