import contextlib
import io
import json
import os
import tempfile
import unittest
from tool_rate_anomaly_circuit import (
    AnomalyPolicy,
    CircuitOpenError,
    CircuitState,
    ToolCircuitBreaker,
)
from tool_rate_anomaly_circuit.cli import main


class TestToolRateAnomalyCircuit(unittest.TestCase):
    def setUp(self):
        self.now = [100.0]
        self.policy = AnomalyPolicy(
            window_seconds=60.0,
            max_calls_per_window=5,
            repeat_call_threshold=4,
            repeat_error_threshold=3,
            consecutive_error_threshold=4,
            max_bytes_out_per_window=10_000,
            volume_spike_multiplier=5.0,
            min_baseline_samples=4,
            cooldown_seconds=20.0,
            half_open_probes=2,
        )
        self.breaker = ToolCircuitBreaker(self.policy, clock=lambda: self.now[0])

    def test_repeated_error_loop_trips_circuit(self):
        for _ in range(3):
            self.breaker.allow_call("s1", "run_sql", {"sql": "bad"})
            snap = self.breaker.record_outcome("s1", "run_sql", {"sql": "bad"}, ok=False, error_code="ERR_42")
        self.assertEqual(snap.state, CircuitState.OPEN)
        self.assertIn("REPEATED_ERROR_LOOP", snap.trip_reason)
        with self.assertRaises(CircuitOpenError):
            self.breaker.allow_call("s1", "run_sql", {"sql": "bad"})

    def test_velocity_burst_and_window_eviction(self):
        for i in range(5):
            self.breaker.allow_call("s1", "search", {"i": i})
            self.breaker.record_outcome("s1", "search", {"i": i}, ok=True)
        with self.assertRaises(CircuitOpenError):
            self.breaker.allow_call("s1", "search", {"i": 99})
        # After cooldown + window expiry, half-open probes recover circuit
        self.now[0] += 65.0
        for j in range(2):
            self.breaker.allow_call("s1", "search", {"j": j})
            snap = self.breaker.record_outcome("s1", "search", {"j": j}, ok=True)
        self.assertEqual(snap.state, CircuitState.CLOSED)

    def test_half_open_probe_failure_reopens(self):
        for _ in range(3):
            self.breaker.record_outcome("s1", "api", {"x": 1}, ok=False, error_code="500")
        self.now[0] += 25.0
        self.breaker.allow_call("s1", "api", {"x": 2})
        snap = self.breaker.record_outcome("s1", "api", {"x": 2}, ok=False, error_code="500")
        self.assertEqual(snap.state, CircuitState.OPEN)
        self.assertEqual(snap.total_trips, 2)

    def test_exfiltration_volume_spike_trips(self):
        for i in range(5):
            self.now[0] += 15.0  # keep window under max_calls_per_window
            self.breaker.allow_call("s1", "read_rows", {"page": i})
            self.breaker.record_outcome("s1", "read_rows", {"page": i}, ok=True, bytes_out=200)
        self.now[0] += 15.0
        snap = self.breaker.record_outcome("s1", "read_rows", {"page": 99}, ok=True, bytes_out=5000)
        self.assertEqual(snap.state, CircuitState.OPEN)
        self.assertIn("EXFILTRATION_VOLUME_SPIKE", snap.trip_reason)

    def test_negative_bytes_out_raises(self):
        with self.assertRaises(ValueError):
            self.breaker.record_outcome("s1", "t", {}, ok=True, bytes_out=-1)

    def test_cli_demo_and_file_mode(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = main([])
        self.assertEqual(rc, 0)
        steps = json.loads(buf.getvalue())["steps"]
        self.assertTrue(steps[-1]["blocked"])

        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as tmp:
            json.dump([{"session": "s", "tool": "ping", "args": {}, "ok": True, "bytes_out": 10}], tmp)
            path = tmp.name
        try:
            buf2 = io.StringIO()
            with contextlib.redirect_stdout(buf2):
                rc2 = main(["--file", path])
            self.assertEqual(rc2, 0)
            self.assertFalse(json.loads(buf2.getvalue())["steps"][0]["blocked"])
        finally:
            os.remove(path)
