"""Pure result analysis shared by the runner, plots, and regression tests."""
import collections
import json
import math
import pathlib
import statistics


def percentile(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[max(0, math.ceil(len(ordered) * fraction) - 1)]


def read_rows(path):
    with pathlib.Path(path).open() as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def parse_metrics(text):
    result = {}
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        name, value = line.rsplit(" ", 1)
        if "_bucket{" not in name:
            result[name] = float(value)
    return result


def metric_total(metrics, name):
    return sum(value for key, value in metrics.items() if key == name or key.startswith(name + "{"))


def summarize(path, duration, offered_count, before=None, after=None, warmup_path=None):
    latencies, lags, queues, waits = [], [], [], []
    statuses, replicas, generations, copies = collections.Counter(), collections.Counter(), collections.Counter(), collections.defaultdict(set)
    second_copies = {}
    if warmup_path is not None:
        for row in read_rows(warmup_path):
            if row.get("status") == 0 and row.get("cache_result") in (1, 2):
                key = row.get("key", "unknown")
                copies[key].add(row["replica"])
                if len(copies[key]) >= 2:
                    second_copies[key] = 0
    count = successes = misses = hits = cache_results = cancelled = 0
    end_ms = duration * 1000
    for row in read_rows(path):
        count += 1
        if row.get("client_capacity_miss"):
            misses += 1
            continue
        statuses[str(row["status"])] += 1
        lags.append(row["send_lag_us"])
        end_ms = max(end_ms, row["sent_us"] / 1000 + row["latency_ms"])
        cancelled += bool(row.get("cancel_requested"))
        if row["status"] != 0:
            continue
        successes += 1
        latencies.append(row["latency_ms"])
        queues.append(row.get("queue_us", 0) / 1000)
        waits.append(row.get("affinity_wait_us", 0) / 1000)
        replicas[row["replica"]] += 1
        outcome = row.get("cache_result", 0)
        if outcome:
            cache_results += 1
            hits += outcome == 1
        key = row.get("key", "unknown")
        if outcome in (2, 3):
            generations[key] += 1
        if outcome in (1, 2):
            copies[key].add(row["replica"])
            if len(copies[key]) >= 2 and key not in second_copies:
                second_copies[key] = (row["sent_us"] / 1000 + row["latency_ms"]) / 1000
    lag = percentile(lags, .99)
    summary = {
        "offered_requests": offered_count, "recorded_results": count, "offered_rate": offered_count / duration,
        "successes": successes, "success_rate": successes / offered_count if offered_count else 0,
        "successful_goodput_including_drain": successes / (end_ms / 1000), "elapsed_including_drain_s": end_ms / 1000,
        "successful_latency_ms": {f"p{p}": percentile(latencies, p / 100) for p in (50, 95, 99)},
        "queue_wait_ms": {f"p{p}": percentile(queues, p / 100) for p in (50, 99)},
        "affinity_wait_ms": {f"p{p}": percentile(waits, p / 100) for p in (50, 99)},
        "status_counts": dict(statuses), "successful_replica_counts": dict(replicas),
        "deadline_miss_rate": statuses["4"] / offered_count if offered_count else 0,
        "overload_rejection_rate": statuses["8"] / offered_count if offered_count else 0,
        "client_cancellations_requested": cancelled,
        "cache_hit_rate": hits / cache_results if cache_results else None,
        "thumbnail_generations_per_key": dict(generations), "observed_generations": sum(generations.values()),
        "second_confirmed_copy_s": second_copies, "client_capacity_misses": misses,
        "p99_send_lag_us": lag, "generator_p99_lag_limit_us": 5000,
        "valid_generator_schedule": count == offered_count and not misses and lag is not None and lag <= 5000,
    }
    if before is not None and after is not None:
        def delta(name):
            return metric_total(after, name) - metric_total(before, name)
        predictions = delta("rpc_predictions_total")
        summary["proxy_metrics"] = {name: delta(name) for name in (
            "rpc_affinity_holds_total", "rpc_queue_bypasses_total", "rpc_stale_hints_total",
            "rpc_overlapping_fills_total", "rpc_hint_evictions_total", "rpc_slot_predictions_total")}
        summary["prediction_mean_absolute_error_ms"] = delta("rpc_prediction_absolute_error_ms_total") / predictions if predictions else None
    return summary


def memory_summary(path, warmup_s=30):
    samples = list(read_rows(path))
    filtered = [sample for sample in samples if sample["elapsed_s"] >= warmup_s]
    result = {}
    labels = {label for sample in filtered for label in sample.get("processes", {})}
    for label in sorted(labels):
        series = [(sample["elapsed_s"], sample["processes"][label]) for sample in filtered if label in sample.get("processes", {})]
        if len(series) < 2:
            continue
        xs = [entry[0] for entry in series]
        ys = [entry[1]["rss_kib"] for entry in series]
        mean_x, mean_y = statistics.mean(xs), statistics.mean(ys)
        denominator = sum((x - mean_x) ** 2 for x in xs)
        slope = sum((x - mean_x) * (y - mean_y) for x, y in zip(xs, ys)) / denominator if denominator else 0
        edge = max(1, len(ys) // 5)
        early, late = statistics.median(ys[:edge]), statistics.median(ys[-edge:])
        growth = late - early
        cpu_delta = cpu_interval = 0
        for (x0, previous), (x1, current) in zip(series, series[1:]):
            if previous["pid"] == current["pid"] and x1 > x0:
                cpu_delta += max(0, current.get("cpu_seconds", 0) - previous.get("cpu_seconds", 0))
                cpu_interval += x1 - x0
        result[label] = {
            "samples": len(series), "peak_rss_kib": max(ys), "early_median_rss_kib": early,
            "late_median_rss_kib": late, "median_growth_kib": growth, "linear_slope_kib_per_minute": slope * 60,
            "needs_investigation": slope * 60 > 1024 and growth > max(8192, early * .1),
            "pid_count": len({entry[1]["pid"] for entry in series}),
            "mean_cpu_percent_over_observed_intervals": 100 * cpu_delta / cpu_interval if cpu_interval else None,
        }
    return result


def report(directory, summaries):
    lines = ["# Measured benchmark results", "", "These results describe this host and the recorded traces. Successful latency is paired with success rate; invalid generator schedules are flagged and excluded from policy conclusions.", "",
             "| Workload | Policy | Run | Offered/s | Goodput/s | Success | Deadline misses | Overload rejections | p99 success ms | Generations | Valid schedule |",
             "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|"]
    for row in summaries:
        p99 = row["successful_latency_ms"]["p99"]
        latency = f"{p99:.3f}" if p99 is not None else "n/a"
        lines.append(f"| {row['workload']} | {row['policy']} | {row['repeat']} | {row['offered_rate']:.1f} | {row['successful_goodput_including_drain']:.1f} | {row['success_rate']:.1%} | {row['deadline_miss_rate']:.1%} | {row['overload_rejection_rate']:.1%} | {latency} | {row['observed_generations']} | {row['valid_generator_schedule']} |")
    lines += ["", "## Observed comparisons", ""]
    groups = collections.defaultdict(lambda: collections.defaultdict(list))
    for row in summaries:
        if row["valid_generator_schedule"]:
            groups[(row["workload"], row.get("rate_fraction", 1))][row["policy"]].append(row)
    for (workload, fraction), policies in groups.items():
        adaptive = policies.get("adaptive_affinity", [])
        baseline = policies.get("least_in_flight", [])
        if not adaptive or not baseline:
            continue
        a_good = statistics.mean(r["successful_goodput_including_drain"] for r in adaptive)
        b_good = statistics.mean(r["successful_goodput_including_drain"] for r in baseline)
        a_values = [r["successful_latency_ms"]["p99"] for r in adaptive if r["successful_latency_ms"]["p99"] is not None]
        b_values = [r["successful_latency_ms"]["p99"] for r in baseline if r["successful_latency_ms"]["p99"] is not None]
        if not a_values or not b_values:
            continue
        a_p99, b_p99 = statistics.mean(a_values), statistics.mean(b_values)
        a_gen = statistics.mean(r["observed_generations"] for r in adaptive)
        b_gen = statistics.mean(r["observed_generations"] for r in baseline)
        change = (a_p99 / b_p99 - 1) * 100 if b_p99 else 0
        lines.append(f"- {workload} (rate fraction {fraction:g}): adaptive mean run p99 {a_p99:.3f} ms versus FIFO {b_p99:.3f} ms ({change:+.1f}%); goodput {a_good:.1f}/s versus {b_good:.1f}/s; measured generations {a_gen:.1f} versus {b_gen:.1f}. These are means of run percentiles, not a pooled percentile.")
        if a_p99 >= b_p99 * .95 and a_gen >= b_gen:
            lines.append("  Adaptive routing added little measured value in this case; the simpler FIFO policy is a reasonable choice for this workload.")
    lines += ["", "## Interpretation and limitations", "", "A cache hit avoids generation but can require queueing for a particular replica. Additional copies reduce that bottleneck while increasing recomputation. Evictions, changing service times, and failed fills make predictions imperfect. Inspect per-run metrics, event timestamps, and the hot-key timeline before attributing a change to affinity.", "", "Generation counts are successful backend generation reports observed by the client. Work abandoned during cancellation, transport failure, or deadline expiry can consume CPU without producing such a report, so these counts underestimate total work in fault scenarios. A second-copy time of zero means at least two serving locations were already observed during warm-up; it does not imply a copy was created exactly at measurement start.", "", "All services run as local processes with shared host CPU, memory, and filesystem caches. The generator's schedule-validity threshold is p99 send lag <= 5 ms and zero capacity misses; it does not prove complete host isolation. Short profiles validate scenarios and reveal trade-offs but cannot establish stable production capacity. No claim of universal policy superiority is made.", "", "The full profile uses 30 seconds of warm-up, 60 seconds of measurement, and five repeats. `--calibrate --sweep` additionally tests 25%, 50%, 75%, 100%, and 125% of the measured least-in-flight reference capacity. Results from shorter settings must be reported with those settings."]
    pathlib.Path(directory, "REPORT.md").write_text("\n".join(lines) + "\n")
