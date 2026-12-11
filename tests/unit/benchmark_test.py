#!/usr/bin/env python3
import json
import pathlib
import sys
import tempfile
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "bench"))
from analysis import memory_summary, parse_metrics, report, summarize
from run import trace


class BenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory(prefix="rpc-analysis-")
        self.directory = pathlib.Path(self.temporary.name)

    def tearDown(self):
        self.temporary.cleanup()

    def write(self, name, rows):
        path = self.directory / name
        path.write_text("".join(json.dumps(row) + "\n" for row in rows))
        return path

    def row(self, status=0, **overrides):
        row = {"status": status, "sent_us": 1000, "send_lag_us": 0, "latency_ms": 2,
               "cache_result": 1, "key": "demo", "replica": "A", "queue_us": 500, "affinity_wait_us": 0}
        row.update(overrides)
        return row

    def test_success_latency_excludes_rejections_and_missing_results_are_invalid(self):
        path = self.write("rows", [self.row(), self.row(status=8, latency_ms=.1), self.row(status=4)])
        result = summarize(path, 1, 3)
        self.assertEqual(result["successful_latency_ms"]["p99"], 2)
        self.assertEqual(result["success_rate"], 1 / 3)
        self.assertEqual(result["overload_rejection_rate"], 1 / 3)
        self.assertEqual(result["deadline_miss_rate"], 1 / 3)
        self.assertTrue(result["valid_generator_schedule"])
        self.assertFalse(summarize(path, 1, 4)["valid_generator_schedule"])

    def test_capacity_misses_and_send_lag_invalidate_generator(self):
        path = self.write("rows", [self.row(send_lag_us=6000), {"client_capacity_miss": True}])
        result = summarize(path, 1, 2)
        self.assertEqual(result["client_capacity_misses"], 1)
        self.assertFalse(result["valid_generator_schedule"])

    def test_observed_generations_and_warmup_copies_are_distinguished(self):
        warm = self.write("warm", [self.row(replica="A"), self.row(replica="B")])
        measured = self.write("measured", [self.row(cache_result=2), self.row(replica="B", cache_result=3), self.row()])
        result = summarize(measured, 1, 3, warmup_path=warm)
        self.assertEqual(result["observed_generations"], 2)
        self.assertEqual(result["second_confirmed_copy_s"]["demo"], 0)
        self.assertEqual(result["cache_hit_rate"], 1 / 3)

    def test_metric_deltas_and_prediction_error(self):
        before = parse_metrics('# comment\nrpc_predictions_total 2\nrpc_prediction_absolute_error_ms_total 10\nrpc_affinity_holds_total 1\n')
        after = parse_metrics('rpc_predictions_total 4\nrpc_prediction_absolute_error_ms_total 16\nrpc_affinity_holds_total 3\n')
        path = self.write("rows", [self.row()])
        result = summarize(path, 1, 1, before, after)
        self.assertEqual(result["prediction_mean_absolute_error_ms"], 3)
        self.assertEqual(result["proxy_metrics"]["rpc_affinity_holds_total"], 2)

    def test_sustained_memory_growth_is_flagged_but_flat_high_water_is_not(self):
        growing = [{"elapsed_s": i, "processes": {"proxy": {"rss_kib": 20000 + i * 100, "pid": 1}}} for i in range(600)]
        flat = [{"elapsed_s": i, "processes": {"proxy": {"rss_kib": 80000, "pid": 1}}} for i in range(600)]
        self.assertTrue(memory_summary(self.write("growing", growing), 0)["proxy"]["needs_investigation"])
        self.assertFalse(memory_summary(self.write("flat", flat), 0)["proxy"]["needs_investigation"])

    def test_trace_is_reproducible_sorted_and_has_real_burst_and_cancellations(self):
        a, b = self.directory / "a", self.directory / "b"
        count = trace(a, 2, 100, 42, "burst")
        trace(b, 2, 100, 42, "burst")
        self.assertEqual(a.read_bytes(), b.read_bytes())
        rows = [json.loads(line) for line in a.read_text().splitlines()]
        self.assertEqual(len(rows), count)
        self.assertGreater(count, 200)
        self.assertEqual([r["at_ms"] for r in rows], sorted(r["at_ms"] for r in rows))
        self.assertEqual(rows[0]["image_id"], "image-1")
        self.assertIn("image-0", {r["image_id"] for r in rows})
        trace(a, 1, 100, 42, "cancellation")
        self.assertTrue(any("cancel_after_ms" in json.loads(line) for line in a.read_text().splitlines()))


if __name__ == "__main__":
    unittest.main()
