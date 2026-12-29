"""Deterministic, concurrency, peak-handling, and reader-timeout tests for baseline_bench.py."""
import json
import threading
import unittest

import baseline_bench


class BaselineBenchTests(unittest.TestCase):
    def test_log_buffer_concurrency_and_outside_lock_parse(self):
        buf = baseline_bench.LogBuffer()
        errors = []

        def writer(worker_id):
            try:
                for i in range(200):
                    buf.append(json.dumps({"msg": "gateway_metrics_summary", "dispatch_mock_primary": worker_id * 1000 + i}))
            except Exception as exc:
                errors.append(exc)

        def reader():
            try:
                for _ in range(100):
                    snap = buf.snapshot()
                    parsed = baseline_bench.parse_metrics_lines(snap)
                    self.assertGreaterEqual(len(parsed), 0)
                    snap.append("tampered")
            except Exception as exc:
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(w,)) for w in range(4)]
        threads += [threading.Thread(target=reader) for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(len(baseline_bench.parse_metrics_lines(buf.snapshot())), 800)
        buf.clear()
        self.assertEqual(buf.snapshot(), [])

    def test_missing_metrics_and_counter_reset_never_negative(self):
        delta = baseline_bench.compute_metrics_delta(None, None)
        self.assertTrue(all(v is None for v in delta.values()))
        self.assertNotIn("cancel_complete_max_us", delta)
        partial = baseline_bench.compute_metrics_delta(
            {"dispatch_mock_primary": 10, "reject_rpm": 8},
            {"dispatch_mock_primary": 25, "reject_rpm": 2, "db_wait_count_total": 3},
        )
        self.assertEqual(partial["dispatch_mock_primary"], 15)
        self.assertIsNone(partial["reject_rpm"])  # counter reset -> None, never negative
        self.assertIsNone(partial["db_wait_count_total"])
        self.assertIsNone(partial["cancel_complete_count"])

    def test_process_peaks_never_subtracted_gap03(self):
        # Unchanged (80 -> 80) with new samples: interval_max must be N/A, never 0.
        unchanged = baseline_bench.extract_process_peaks(
            {"cancel_complete_max_us": 80, "cancel_complete_count": 5},
            {"cancel_complete_max_us": 80, "cancel_complete_count": 9},
        )["cancel_complete_max_us"]
        self.assertEqual(unchanged["status"], "unchanged")
        self.assertEqual(unchanged["interval_max"], "N/A")
        self.assertEqual(unchanged["end_process_peak"], 80)

        # Increased (80 -> 100): never report 20.
        inc = baseline_bench.extract_process_peaks(
            {"cancel_complete_max_us": 80, "cancel_complete_count": 5},
            {"cancel_complete_max_us": 100, "cancel_complete_count": 8},
        )["cancel_complete_max_us"]
        self.assertEqual(inc["status"], "increased")
        self.assertEqual(inc["interval_max"], "N/A")

        # Missing value.
        miss = baseline_bench.extract_process_peaks(
            {"cancel_complete_count": 5},
            {"cancel_complete_max_us": 100, "cancel_complete_count": 8},
        )["cancel_complete_max_us"]
        self.assertEqual(miss["status"], "missing")
        self.assertEqual(miss["interval_max"], "N/A")

        # Process restart (100 -> 20): never negative.
        rst = baseline_bench.extract_process_peaks(
            {"cancel_complete_max_us": 100, "cancel_complete_count": 5},
            {"cancel_complete_max_us": 20, "cancel_complete_count": 1},
        )["cancel_complete_max_us"]
        self.assertEqual(rst["status"], "restarted")
        self.assertEqual(rst["interval_max"], "N/A")

        # Zero new samples in interval.
        zero = baseline_bench.extract_process_peaks(
            {"cancel_complete_max_us": 80, "cancel_complete_count": 5},
            {"cancel_complete_max_us": 80, "cancel_complete_count": 5},
        )["cancel_complete_max_us"]
        self.assertEqual(zero["status"], "zero_samples")
        self.assertEqual(zero["interval_max"], "N/A")

    def test_nearest_rank_recomputed_from_raw_samples_gap01(self):
        raw = [66.67, 65.58, 74.99, 70.56, 89.26]
        self.assertEqual(baseline_bench.percentile(raw, 0.50), 70.56)
        self.assertEqual(baseline_bench.percentile(raw, 0.95), 89.26)
        self.assertEqual(round(max(raw), 2), 89.26)

    def test_stop_gateway_rejects_live_reader_thread(self):
        class FakeProc:
            def poll(self):
                return 0

        gate = threading.Event()

        def stuck():
            gate.wait(2.0)

        t = threading.Thread(target=stuck, daemon=True)
        t.start()
        try:
            with self.assertRaises(RuntimeError):
                baseline_bench.stop_gateway(FakeProc(), t, join_timeout=0.05)
            self.assertTrue(t.is_alive())
            gate.set()
            baseline_bench.stop_gateway(FakeProc(), t, join_timeout=1.0)
            self.assertFalse(t.is_alive())
        finally:
            gate.set()


if __name__ == "__main__":
    unittest.main()
