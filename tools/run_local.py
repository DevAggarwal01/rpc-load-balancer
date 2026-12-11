#!/usr/bin/env python3
import argparse
import json
import pathlib
import subprocess
import tempfile
import time
from local_cluster import Cluster, ROOT, environment


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--build-dir", default="build")
    parser.add_argument("--policy", choices=["least_in_flight", "round_robin", "ewma", "fixed_affinity", "adaptive_affinity"], default="least_in_flight")
    parser.add_argument("--port", type=int, default=50051)
    parser.add_argument("--metrics-port", type=int, default=9090)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    results = ROOT / "results"
    results.mkdir(exist_ok=True)
    directory = pathlib.Path(tempfile.mkdtemp(prefix="demo-", dir=results))
    with Cluster(directory, args.build_dir, args.policy, args.port, args.metrics_port) as cluster:
        print(f"Proxy: {cluster.address}\nMetrics: {cluster.metrics_url}\nLogs and configs: {directory}", flush=True)
        if args.smoke:
            trace = directory / "smoke.jsonl"
            trace.write_text("".join(json.dumps({"at_ms": i * 5, "image_id": "demo"}) + "\n" for i in range(40)))
            run = subprocess.run([str(cluster.build / "thumbnail_client"), "--address", cluster.address,
                                  "--trace", str(trace)], capture_output=True, text=True, env=environment(), timeout=15)
            (directory / "responses.jsonl").write_text(run.stdout)
            (directory / "metrics.txt").write_text(cluster.metrics())
            rows = [json.loads(line) for line in run.stdout.splitlines()]
            if run.returncode or len(rows) != 40 or any(row.get("status") != 0 for row in rows):
                raise RuntimeError(f"smoke test failed: {run.stderr}; see {directory}")
            print(f"Smoke passed: 40 successful requests across {sorted(set(row['replica'] for row in rows))}.")
        else:
            print("Press Ctrl+C to stop the proxy and all four backends.", flush=True)
            while True:
                if any(child.poll() is not None for child in cluster.children):
                    raise RuntimeError(f"a service exited; see {directory}")
                time.sleep(0.5)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("Services stopped.")

