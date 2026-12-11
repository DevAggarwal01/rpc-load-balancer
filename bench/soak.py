#!/usr/bin/env python3
"""Run a bounded-memory overload soak after a separate warm-up interval."""
import argparse
import json
import pathlib
import sys
import tempfile
import time
from run import ROOT, Cluster, fingerprint, replay, trace
from analysis import memory_summary, parse_metrics, read_rows, summarize


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-dir", default="build")
    parser.add_argument("--duration", type=float, default=600)
    parser.add_argument("--warmup", type=float, default=30)
    parser.add_argument("--rate", type=float, default=800)
    parser.add_argument("--policy", default="adaptive_affinity", choices=["least_in_flight", "adaptive_affinity"])
    args = parser.parse_args()
    if not (1 <= args.duration <= 3600 and 1 <= args.warmup <= 300 and 1 <= args.rate * args.duration <= 1000000):
        parser.error("invalid soak limits")
    (ROOT / "results").mkdir(exist_ok=True)
    directory = pathlib.Path(tempfile.mkdtemp(prefix="soak-", dir=ROOT / "results"))
    print(f"Soak directory: {directory}", flush=True)
    args.build_dir = fingerprint(directory, args)
    count = trace(directory / "trace.jsonl", args.duration, args.rate, 42, "uniform")
    trace(directory / "warmup.jsonl", args.warmup, args.rate, 42, "uniform")
    with Cluster(directory, args.build_dir, args.policy, delay_ms=30, cache_entries=2) as cluster:
        replay(cluster, directory / "warmup.jsonl", directory / "warmup-results.jsonl")
        before = cluster.metrics()
        replay(cluster, directory / "trace.jsonl", directory / "responses.jsonl", sample=True)
        time.sleep(.1)
        after = cluster.metrics()
        (directory / "metrics-before.txt").write_text(before)
        (directory / "metrics-after.txt").write_text(after)
        summary = summarize(directory / "responses.jsonl", args.duration, count, parse_metrics(before), parse_metrics(after))
        memory = memory_summary(directory / "responses.samples.jsonl", warmup_s=0)
        sample_rows = list(read_rows(directory / "responses.samples.jsonl"))
        bounds = {"pending": 0, "records": 0, "fills": 0, "active": 0}
        for sample in sample_rows:
            metrics = sample.get("metrics", {})
            bounds["pending"] = max(bounds["pending"], metrics.get("rpc_pending_requests", 0))
            bounds["records"] = max(bounds["records"], metrics.get("rpc_live_request_records", 0))
            bounds["fills"] = max(bounds["fills"], metrics.get("rpc_pending_cache_fills", 0))
            bounds["active"] = max(bounds["active"], sum(value for key, value in metrics.items() if key.startswith("rpc_active_attempts{")))
        bounded = bounds["pending"] <= 256 and bounds["records"] <= 273 and bounds["fills"] <= 16 and bounds["active"] <= 16
        healthy_memory = all(not row["needs_investigation"] and row["pid_count"] == 1 for name, row in memory.items() if name != "client")
        telemetry_complete = {"proxy", "A", "B", "C", "D"}.issubset(memory) and all(
            memory[name]["samples"] >= args.duration for name in ("proxy", "A", "B", "C", "D")) and max(
            [sample["elapsed_s"] for sample in sample_rows] or [0]) >= args.duration - 1.5
        conclusion = {"duration_s_after_warmup": args.duration, "warmup_s": args.warmup,
                      "workload": summary, "memory": memory, "observed_maxima": bounds,
                      "within_application_limits": bounded, "memory_trend_within_diagnostic_thresholds": healthy_memory,
                      "telemetry_complete": telemetry_complete,
                      "note": "RSS trend thresholds are diagnostic, not proof of absence of leaks. See sanitizer tests as separate evidence."}
        (directory / "summary.json").write_text(json.dumps(conclusion, indent=2) + "\n")
        print(json.dumps(conclusion, indent=2), flush=True)
        if not bounded or not healthy_memory or not telemetry_complete:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
