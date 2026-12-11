#!/usr/bin/env python3
"""Export standalone labeled charts from recorded observations with Matplotlib."""
import argparse
import collections
import json
import os
import pathlib
import statistics

os.environ.setdefault("MPLCONFIGDIR", "/tmp/rpc-matplotlib")
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from analysis import read_rows


def plot(directory):
    directory = pathlib.Path(directory)
    rows = json.loads((directory / "summary.json").read_text())
    groups = collections.defaultdict(list)
    for row in rows:
        groups[(row["workload"], row.get("rate_fraction", 1))].append(row)
    output = directory / "charts"
    output.mkdir(exist_ok=True)
    for (workload, fraction), runs in groups.items():
        policies = list(dict.fromkeys(row["policy"] for row in runs))
        fig, axes = plt.subplots(1, 3, figsize=(14, 4), constrained_layout=True)
        for index, (title, getter, ylabel) in enumerate([
            ("Successful p99 latency", lambda row: row["successful_latency_ms"]["p99"], "milliseconds"),
            ("Successful goodput", lambda row: row["successful_goodput_including_drain"], "responses / second"),
            ("Successful fraction", lambda row: row["success_rate"] * 100, "percent of offered requests"),
        ]):
            values = []
            deviations = []
            for policy in policies:
                samples = [getter(row) for row in runs if row["policy"] == policy and getter(row) is not None and row["valid_generator_schedule"]]
                values.append(statistics.mean(samples) if samples else float("nan"))
                deviations.append(statistics.stdev(samples) if len(samples) > 1 else 0)
            axes[index].bar(range(len(policies)), values, yerr=deviations, capsize=3)
            axes[index].set_xticks(range(len(policies)), policies, rotation=35, ha="right")
            axes[index].set_title(title)
            axes[index].set_ylabel(ylabel)
            axes[index].grid(axis="y", alpha=.2)
        fig.suptitle(f"{workload}; reference-rate fraction {fraction:g}; mean ± sample SD across valid runs")
        fig.savefig(output / f"{workload}-{fraction:g}-comparison.svg")
        fig.savefig(output / f"{workload}-{fraction:g}-comparison.png", dpi=150)
        plt.close(fig)
    for row in rows:
        if row["workload"] != "burst":
            continue
        run_dir = directory / row["run_directory"]
        observations = [entry for entry in read_rows(run_dir / "responses.jsonl") if entry.get("status") == 0 and entry.get("key", "").startswith("image-0:")]
        if not observations:
            continue
        fig, axes = plt.subplots(2, 1, figsize=(10, 6), constrained_layout=True, sharex=True)
        replica_ids = sorted({entry["replica"] for entry in observations})
        colors = {1: "tab:green", 2: "tab:orange", 3: "tab:red", 0: "tab:gray"}
        for outcome, label in [(1, "cache hit"), (2, "generated and cached"), (3, "generated, not cached")]:
            selected = [entry for entry in observations if entry["cache_result"] == outcome]
            axes[0].scatter([(entry["sent_us"] / 1000 + entry["latency_ms"]) / 1000 for entry in selected],
                            [replica_ids.index(entry["replica"]) for entry in selected], s=8, c=colors[outcome], label=label, alpha=.65)
        axes[0].set_yticks(range(len(replica_ids)), replica_ids)
        axes[0].set_ylabel("Serving replica")
        axes[0].legend(loc="upper left", ncol=3, fontsize=8)
        for key, second in row["second_confirmed_copy_s"].items():
            if key.startswith("image-0:"):
                axes[0].axvline(second, color="black", linestyle="--", label="second confirmed copy")
                axes[0].annotate(f"second copy observed: {second:.3f}s", (second, .5), xycoords=("data", "axes fraction"), rotation=90, va="center")
        axes[1].scatter([entry["sent_us"] / 1e6 for entry in observations], [entry["latency_ms"] for entry in observations], s=6, alpha=.5)
        axes[1].set_ylabel("Successful latency (ms)")
        axes[1].set_xlabel("Seconds since replay start")
        fig.suptitle(f"Hot-key burst: {row['policy']}, repeat {row['repeat']} (success {row['success_rate']:.1%})")
        fig.savefig(output / f"{run_dir.name}-hot-key.svg")
        plt.close(fig)
    print(f"Charts: {output}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=pathlib.Path)
    plot(parser.parse_args().directory)
