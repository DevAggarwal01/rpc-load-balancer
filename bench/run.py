#!/usr/bin/env python3
"""Reproducible five-policy experiments, fault timelines, and memory soaks."""
import argparse
import hashlib
import json
import os
import pathlib
import platform
import random
import subprocess
import shutil
import sys
import tempfile
import threading
import tarfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))
from local_cluster import Cluster, environment
from analysis import memory_summary, parse_metrics, report, summarize

POLICIES = ["round_robin", "least_in_flight", "ewma", "fixed_affinity", "adaptive_affinity"]
WORKLOADS = ["uniform", "repeated", "hot-key", "burst", "mixed", "slowdown", "failure", "eviction", "overload", "cancellation", "deadlines"]


def trace(path, duration, rate, seed, workload, warmup=False):
    rng = random.Random(seed)
    segments = [(0, duration, rate)]
    if workload == "burst" and not warmup:
        segments = [(0, duration * .25, rate), (duration * .25, duration * .65, rate * 8), (duration * .65, duration, rate)]
    if workload == "overload" and not warmup:
        segments = [(0, duration, rate * 8)]
    expected_count = sum(int((end - begin) * segment_rate) for begin, end, segment_rate in segments)
    if not 1 <= expected_count <= 1000000:
        raise ValueError("trace must contain 1..1000000 requests; reduce the rate or duration")
    count = 0
    with path.open("w") as output:
        for begin, end, segment_rate in segments:
            for index in range(int((end - begin) * segment_rate)):
                key = "image-0" if workload == "hot-key" else f"image-{rng.randrange(32)}"
                if workload == "burst":
                    key = "image-1" if warmup or begin + index / segment_rate < duration * .25 else "image-0"
                if workload == "repeated":
                    key = f"image-{rng.choices(range(32), weights=[1 / (i + 1) for i in range(32)])[0]}"
                size = rng.choice([64, 128, 256, 512]) if workload == "mixed" else 128
                row = {"at_ms": (begin + index / segment_rate) * 1000, "image_id": key,
                       "width": size, "height": size, "timeout_ms": 2000}
                if workload == "cancellation" and not warmup and index % 3 == 0:
                    row["cancel_after_ms"] = 1
                if workload == "deadlines" and not warmup and index % 2 == 0:
                    row["timeout_ms"] = 1
                output.write(json.dumps(row) + "\n")
                count += 1
    if not count or count > 1000000:
        raise ValueError("trace must contain 1..1000000 requests")
    return count


def process_sample(child):
    try:
        if child.poll() is not None:
            return None
        status = pathlib.Path(f"/proc/{child.pid}/status").read_text()
        rss = next(int(line.split()[1]) for line in status.splitlines() if line.startswith("VmRSS:"))
        stat = pathlib.Path(f"/proc/{child.pid}/stat").read_text().rsplit(") ", 1)[1].split()
        return {"pid": child.pid, "rss_kib": rss, "cpu_seconds": (int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK")}
    except (OSError, StopIteration, IndexError):
        return None


class Sampler:
    def __init__(self, cluster, path):
        self.cluster, self.path = cluster, path
        self.reference = time.monotonic()
        self.client = None
        self.stop = threading.Event()
        self.errors = []
        self.thread = threading.Thread(target=self.run, daemon=True)
        self.thread.start()

    def run(self):
        with self.path.open("w") as output:
            while not self.stop.is_set():
                processes = {"proxy": self.cluster.proxy_child}
                processes.update({chr(65 + i): child for i, child in enumerate(self.cluster.backend_children)})
                if self.client is not None:
                    processes["client"] = self.client
                row = {"elapsed_s": time.monotonic() - self.reference, "processes": {}}
                for name, child in processes.items():
                    sample = process_sample(child)
                    if sample is not None:
                        row["processes"][name] = sample
                try:
                    row["metrics"] = parse_metrics(self.cluster.metrics())
                except (OSError, TimeoutError) as error:
                    row["metrics_error"] = str(error)
                    self.errors.append(str(error))
                output.write(json.dumps(row) + "\n")
                output.flush()
                self.stop.wait(.5)

    def close(self):
        self.stop.set()
        self.thread.join(timeout=5)
        if self.thread.is_alive():
            raise RuntimeError("resource sampler did not stop")


def replay(cluster, trace_path, output_path, events=(), sample=False):
    marker = output_path.with_suffix(".start.json")
    sampler = Sampler(cluster, output_path.with_suffix(".samples.jsonl")) if sample else None
    child = None
    try:
        with output_path.open("w") as output, output_path.with_suffix(".stderr.txt").open("w") as errors, output_path.with_suffix(".events.jsonl").open("w") as event_log:
            child = subprocess.Popen([str(cluster.build / "thumbnail_client"), "--address", cluster.address,
                                      "--trace", str(trace_path), "--start-file", str(marker)],
                                     stdout=output, stderr=errors, env=environment())
            if sampler:
                sampler.client = child
            until = time.monotonic() + 3700
            reference = None
            pending = list(sorted(events, key=lambda event: event["at_s"]))
            while child.poll() is None:
                cluster.check_processes()
                if time.monotonic() > until:
                    raise RuntimeError("replay exceeded time limit")
                if reference is None and marker.exists():
                    try:
                        reference = json.loads(marker.read_text())["monotonic_ns"] / 1e9
                        if sampler:
                            sampler.reference = reference
                    except json.JSONDecodeError:
                        pass
                if reference is not None:
                    while pending and time.monotonic() >= reference + pending[0]["at_s"]:
                        event = pending.pop(0)
                        actual = time.monotonic() - reference
                        action = event["action"]
                        index = event.get("replica", 0)
                        if action == "slow":
                            cluster.set_fault(index, delay_ms=100)
                        elif action == "restore":
                            cluster.set_fault(index, delay_ms=cluster.delay_ms)
                        elif action == "kill":
                            cluster.kill_backend(index)
                        elif action == "restart":
                            cluster.restart_backend(index)
                        else:
                            raise ValueError(f"unknown fault action {action}")
                        event_log.write(json.dumps({**event, "actual_s": actual, "trigger_lag_ms": (actual - event["at_s"]) * 1000}) + "\n")
                        event_log.flush()
                time.sleep(.002)
            if child.returncode not in (0, 1):
                raise RuntimeError(f"replay failed; see {output_path.with_suffix('.stderr.txt')}")
            if pending:
                raise RuntimeError("replay ended before all scheduled faults executed")
    finally:
        if child is not None and child.poll() is None:
            child.kill()
            child.wait()
        if sampler:
            sampler.close()


def events_for(workload, duration):
    if workload == "slowdown":
        return [{"at_s": duration * .3, "action": "slow"}, {"at_s": duration * .65, "action": "restore"}]
    if workload == "failure":
        return [{"at_s": duration * .3, "action": "kill"}, {"at_s": duration * .65, "action": "restart"}]
    return []


def one_run(args, directory, workload, policy, repeat, rate, fraction=1):
    run_dir = directory / f"{workload}-{repeat}-{fraction:g}-{policy}"
    run_dir.mkdir()
    count = trace(run_dir / "trace.jsonl", args.duration, rate, args.seed + repeat, workload)
    trace(run_dir / "warmup.jsonl", args.warmup, rate, args.seed + repeat, workload, warmup=True)
    delay = max(args.delay_ms, 30 if workload == "overload" else 10 if workload in ("cancellation", "deadlines") else 0)
    with Cluster(run_dir, args.build_dir, policy, delay_ms=delay, generation_delay_ms=args.generation_delay_ms,
                 cache_entries=2 if workload == "eviction" else 10000, controls=workload == "slowdown") as cluster:
        replay(cluster, run_dir / "warmup.jsonl", run_dir / "warmup-results.jsonl")
        before_text = cluster.metrics()
        (run_dir / "metrics-before.txt").write_text(before_text)
        replay(cluster, run_dir / "trace.jsonl", run_dir / "responses.jsonl", events_for(workload, args.duration), sample=True)
        time.sleep(.03)
        after_text = cluster.metrics()
        (run_dir / "metrics-after.txt").write_text(after_text)
        row = summarize(run_dir / "responses.jsonl", args.duration, count, parse_metrics(before_text), parse_metrics(after_text), run_dir / "warmup-results.jsonl")
        row.update(policy=policy, repeat=repeat, workload=workload, rate_fraction=fraction, run_directory=run_dir.name)
        resources = memory_summary(run_dir / "responses.samples.jsonl", warmup_s=0)
        row["resources"] = resources
        (run_dir / "summary.json").write_text(json.dumps(row, indent=2) + "\n")
        return row


def calibrate(args, directory):
    rates, observations = [250, 500, 1000, 2000, 4000, 8000, 16000], []
    with Cluster(directory / "calibration", args.build_dir, "least_in_flight", delay_ms=args.delay_ms,
                 generation_delay_ms=args.generation_delay_ms) as cluster:
        warmup = directory / "calibration/warmup.jsonl"
        trace(warmup, 1, 500, args.seed, "repeated")
        replay(cluster, warmup, directory / "calibration/warmup-results.jsonl")
        for rate in rates:
            path = directory / f"calibration/rate-{rate}.jsonl"
            count = trace(path, 2, rate, args.seed, "repeated")
            output = directory / f"calibration/result-{rate}.jsonl"
            replay(cluster, path, output)
            row = summarize(output, 2, count)
            observations.append(row)
            print(f"Calibration: offered {rate}/s, goodput {row['successful_goodput_including_drain']:.1f}/s, success {row['success_rate']:.1%}, schedule valid {row['valid_generator_schedule']}", flush=True)
            if row["valid_generator_schedule"] and row["overload_rejection_rate"] > .05:
                break
    valid = [row for row in observations if row["valid_generator_schedule"]]
    if not valid:
        raise RuntimeError("no calibration run maintained the offered schedule")
    reference = max(row["successful_goodput_including_drain"] for row in valid)
    result = {"reference_capacity": reference, "saturation_bracketed": any(row["overload_rejection_rate"] > .05 for row in valid), "observations": observations}
    (directory / "calibration.json").write_text(json.dumps(result, indent=2) + "\n")
    return reference


def direct_baseline(args, directory):
    from make_demo_corpus import generate
    run_dir = directory / "direct-baseline"
    run_dir.mkdir()
    generate(run_dir / "corpus")
    # Reuse the process owner for deterministic cleanup without starting a proxy.
    owner = Cluster(run_dir, args.build_dir)
    try:
        address = owner.launch("thumbnail_backend", {"listen": "127.0.0.1:0", "manifest": str(run_dir / "corpus/manifest.json"),
            "enable_test_faults": bool(args.delay_ms or args.generation_delay_ms), "test_delay_ms": args.delay_ms,
            "test_generation_delay_ms": args.generation_delay_ms}, "backend")
        owner.address = address
        warmup = run_dir / "warmup.jsonl"
        trace(warmup, min(args.warmup, 5), min(args.rate, 100), args.seed, "hot-key")
        with (run_dir / "warmup-results.jsonl").open("w") as output:
            completed = subprocess.run([str(owner.build / "thumbnail_client"), "--address", address, "--backend", "--trace", str(warmup)],
                                       stdout=output, stderr=subprocess.PIPE, text=True, env=environment(), timeout=15)
        if completed.returncode:
            raise RuntimeError("direct baseline warmup failed: " + completed.stderr)
        path = run_dir / "trace.jsonl"
        trace(path, min(args.duration, 5), min(args.rate, 100), args.seed, "hot-key")
        with (run_dir / "responses.jsonl").open("w") as output:
            completed = subprocess.run([str(owner.build / "thumbnail_client"), "--address", address, "--backend", "--trace", str(path)],
                                       stdout=output, stderr=subprocess.PIPE, text=True, env=environment(), timeout=15)
        if completed.returncode:
            raise RuntimeError("direct baseline failed: " + completed.stderr)
        row = summarize(run_dir / "responses.jsonl", min(args.duration, 5), int(min(args.duration, 5) * min(args.rate, 100)))
        (run_dir / "summary.json").write_text(json.dumps(row, indent=2) + "\n")
    finally:
        owner.close()


def fingerprint(directory, args):
    sources = {}
    for folder in ("src", "proto", "tools", "bench", "tests", "deploy", "docs"):
        for path in sorted((ROOT / folder).rglob("*")):
            if path.is_file() and "__pycache__" not in path.parts:
                sources[str(path.relative_to(ROOT))] = hashlib.sha256(path.read_bytes()).hexdigest()
    sources["CMakeLists.txt"] = hashlib.sha256((ROOT / "CMakeLists.txt").read_bytes()).hexdigest()
    for name in ("README.md", "PROJECT_PLAN.md", ".dockerignore", ".gitignore"):
        sources[name] = hashlib.sha256((ROOT / name).read_bytes()).hexdigest()
    with tarfile.open(directory / "source-snapshot.tar.gz", "w:gz") as archive:
        for name in sorted(sources):
            archive.add(ROOT / name, arcname=name)
    binaries = {}
    for name in ("thumbnail_proxy", "thumbnail_backend", "thumbnail_client"):
        path = ROOT / args.build_dir / name
        if path.exists():
            binaries[name] = hashlib.sha256(path.read_bytes()).hexdigest()
            (directory / "bin").mkdir(exist_ok=True)
            shutil.copy2(path, directory / "bin" / name)
    cache = ROOT / args.build_dir / "CMakeCache.txt"
    build_type = next((line.split("=", 1)[1] for line in cache.read_text().splitlines() if line.startswith("CMAKE_BUILD_TYPE:")), "unknown") if cache.exists() else "unknown"
    versions = {}
    for command in (["c++", "--version"], ["cmake", "--version"], ["uname", "-a"]):
        versions[command[0]] = subprocess.check_output(command, text=True).splitlines()[0]
    (directory / "environment.json").write_text(json.dumps({"platform": platform.platform(), "cpu_count": os.cpu_count(),
        "cpuinfo": pathlib.Path("/proc/cpuinfo").read_text(), "meminfo": pathlib.Path("/proc/meminfo").read_text(),
        "versions": versions, "arguments": vars(args), "source_sha256": sources, "binary_sha256": binaries, "build_type": build_type,
        "command": sys.argv, "resource_limits": "Local processes share host resources; no container limits applied."}, indent=2) + "\n")
    lock = ROOT / ".deps/package-versions.txt"
    if lock.exists():
        (directory / "package-versions.txt").write_text(lock.read_text())
    return str(directory / "bin")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-dir", default="build")
    parser.add_argument("--profile", choices=["quick", "full"], default="quick")
    parser.add_argument("--duration", type=float)
    parser.add_argument("--warmup", type=float)
    parser.add_argument("--rate", type=float, default=100)
    parser.add_argument("--repeats", type=int)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--workloads", nargs="+", choices=WORKLOADS)
    parser.add_argument("--workload", choices=WORKLOADS, help="Single-workload shorthand")
    parser.add_argument("--policies", nargs="+", choices=POLICIES, default=POLICIES)
    parser.add_argument("--delay-ms", type=int, default=2)
    parser.add_argument("--generation-delay-ms", type=int, default=20)
    parser.add_argument("--calibrate", action="store_true")
    parser.add_argument("--sweep", action="store_true")
    parser.add_argument("--no-plots", action="store_true")
    parser.add_argument("--direct-baseline", action="store_true")
    args = parser.parse_args()
    args.duration = args.duration if args.duration is not None else 60 if args.profile == "full" else 3
    args.warmup = args.warmup if args.warmup is not None else 30 if args.profile == "full" else 1
    args.repeats = args.repeats if args.repeats is not None else 5 if args.profile == "full" else 2
    args.workloads = [args.workload] if args.workload else args.workloads or ["repeated", "burst", "slowdown"]
    if not (0 < args.duration <= 3600 and 0 < args.warmup <= 3600 and 0 < args.rate <= 100000 and
            0 < args.repeats <= 20 and 0 <= args.delay_ms <= 10000 and 0 <= args.generation_delay_ms <= 10000 and
            1 <= args.duration * args.rate <= 1000000 and 1 <= args.warmup * args.rate <= 1000000):
        parser.error("invalid workload limits")
    if args.sweep and not args.calibrate:
        parser.error("--sweep requires --calibrate so rates share a measured reference")
    results = ROOT / "results"
    results.mkdir(exist_ok=True)
    directory = pathlib.Path(tempfile.mkdtemp(prefix="campaign-", dir=results))
    print(f"Experiment directory: {directory}", flush=True)
    args.build_dir = fingerprint(directory, args)
    reference = calibrate(args, directory) if args.calibrate else args.rate
    if args.direct_baseline:
        direct_baseline(args, directory)
    summary = []
    for repeat in range(args.repeats):
        for workload in args.workloads:
            for fraction in ([.25, .5, .75, 1, 1.25] if args.sweep else [1]):
                order = args.policies if repeat % 2 == 0 else list(reversed(args.policies))
                for policy in order:
                    row = one_run(args, directory, workload, policy, repeat, reference * fraction, fraction)
                    summary.append(row)
                    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
                    print(json.dumps({key: row[key] for key in ("workload", "policy", "repeat", "offered_rate", "success_rate", "successful_latency_ms", "observed_generations", "valid_generator_schedule")}), flush=True)
    report(directory, summary)
    if not args.no_plots:
        subprocess.run([sys.executable, str(ROOT / "bench/plot.py"), str(directory)], check=True)
    print(f"Report and raw evidence: {directory}", flush=True)
    return 1 if any(not row["valid_generator_schedule"] for row in summary) else 0


if __name__ == "__main__":
    sys.exit(main())
