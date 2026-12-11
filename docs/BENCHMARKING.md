# Running and reading the experiments

The runner compares policies under the same capacities, queues, cache settings, deadlines, input images, and arrival schedules. It creates fresh processes for every run, applies the same warm-up trace, and alternates policy order between repeats. It records failures as well as successes.

## Commands

After installing the C++ dependencies and Python chart dependencies described in the README:

```bash
# Quick repeated-key, burst, and slowdown comparison of all five policies.
./bench/run.sh

# Planned 30-second warm-up, 60-second measurements, five repeats.
./bench/run.sh --profile full --rate 300

# Calibrate least-in-flight saturation, then use a common capacity reference.
./bench/run.sh --profile full --calibrate --sweep

# Exercise all additional fault and cost scenarios.
./bench/run.sh --duration 15 --warmup 1 --repeats 2 \
  --workloads uniform mixed failure eviction overload cancellation deadlines

# Observe a workload with no artificial service delays.
./bench/run.sh --workload hot-key --delay-ms 0 --generation-delay-ms 0

# Include a direct single-backend timing reference at up to 100 requests/second.
./bench/run.sh --workload hot-key --rate 100 --direct-baseline
```

The shell command configures and incrementally builds Release binaries before running. `--build-dir` can choose a separate build. Do not run policy comparisons concurrently with other load generators if you want isolated results. The complete full matrix, especially with rate sweeps, can take hours. A quick profile is useful for regression checks and investigating trade-offs; it is not a substitute for long steady measurements.

The default benchmark adds two milliseconds to every backend call and twenty milliseconds to generation. These are explicit, identical test settings that make the cache/locality trade-off easy to observe. They are disabled in the ordinary demo. Use both delay options at zero to measure the actual OpenCV workload. A direct timing baseline uses the same configured delays and receives its own warm-up; one direct backend is still not capacity-equivalent to a four-replica system.

## Workloads and scheduled events

| Workload | Behavior |
|---|---|
| `uniform` | Uniformly selected keys with one output size |
| `repeated` | Skewed repeated keys with probabilities proportional to inverse rank |
| `hot-key` | One steady key; useful for identifying cases where adaptation adds little |
| `burst` | A new hot key appears one quarter into the trace, with eight times the base arrival rate until 65% of the trace |
| `mixed` | Uniform keys and output sizes 64, 128, 256, and 512 |
| `slowdown` | Replica A changes to a 100 ms delay at 30% of the trace and returns to the configured base delay at 65% |
| `failure` | Replica A is killed at 30% and restarted at its original address at 65% |
| `eviction` | Each backend cache holds only two entries, producing real evictions and stale hints |
| `overload` | Eight times the base arrival rate with at least 30 ms per-call delay |
| `cancellation` | Every third call cancels after one millisecond; backend delay is at least 10 ms |
| `deadlines` | Every second call has a one-millisecond deadline; backend delay is at least 10 ms |

Failure and slowdown tests need enough time for health probes and recovery to act. The 60-second full profile covers that timeline; extremely short runs only validate that fault triggers execute. Actual fault times and trigger lag are recorded, not inferred from the intended schedule.

The client writes a monotonic-clock start marker before issuing timed arrivals. The runner schedules fault events against that same Linux clock. File-based delay changes use atomic replacement and are accepted only by backends with test faults explicitly enabled. Process termination targets only backend subprocesses owned by that experiment.

Every trace is limited to one million requests and one hour. This keeps replay input memory bounded. A multiplier or calibrated rate that exceeds the trace limit fails clearly; reduce the duration or rate instead of silently dropping arrivals. In-flight client RPCs are capped at 4,096. Hitting that cap records a generator miss and invalidates the performance comparison.

## Calibration and load sweeps

`--calibrate` measures least-in-flight at increasing rates on the repeated-key trace, preserving the same configured service delays and capacity. It records each observation, chooses the highest successful goodput from schedule-valid runs, and reports whether overload was actually bracketed. If the highest tested rate is still healthy, the reference is a lower bound, not a claim to have measured saturation.

`--sweep` uses 25%, 50%, 75%, 100%, and 125% of that common reference for every policy. It does not normalize each policy to its own capacity. Burst and overload workloads still apply their documented arrival multipliers, and summaries report the actual average offered rate. The two-second calibration steps locate an approximate reference; a capacity publication should confirm it with longer sustained runs.

## What is saved

Each campaign directory contains:

- `environment.json`: command, arguments, compiler/tool versions, CPU/memory information, build type, source hashes, and binary hashes.
- `source-snapshot.tar.gz` and `bin/`: the exact source inputs and copied service binaries at experiment launch, so later development cannot replace a running benchmark's executables.
- Per-run proxy/backend configuration, logs, warm-up and measurement traces, and raw JSON client results.
- Before/after metrics and half-second process CPU/RSS and proxy-metric samples.
- Intended/actual fault-event timestamps.
- `summary.json`, an explanatory `REPORT.md`, and standalone labeled PNG/SVG charts.
- A hot-key timeline marking generation reports, hits, serving replicas, and the second observed confirmed cached location.

The charts show means across valid runs, with sample standard deviation when repeated measurements exist. A mean of run p99 values is not the p99 of a pooled request population. Reports retain that distinction.

## Interpreting the numbers

Latency percentiles include successful calls only and appear beside success, deadline-miss, and rejection rates. A policy cannot look good merely because it rejected slow work quickly. Goodput divides successful completions by the scheduled interval plus any final response drain time. Queue and affinity wait summaries refer to successful dispatched requests.

Generation counts are successful generation reports observed by the client, grouped by the full output key. Canceled, failed, or expired work can consume CPU without returning a generation report, so fault scenarios underestimate total recomputation. CPU samples and overlapping-fill metrics provide additional context; they do not reconstruct every abandoned image-processing stage.

A cached location is evidence from a reply, not direct inspection of backend memory. A second-copy time of zero means warm-up already observed two serving locations. In an eviction test, those locations may subsequently disappear. The burst timeline uses a fresh hot key, making the appearance of additional copies easier to interpret.

The generator launches calls independently of earlier responses. Runs are marked invalid if results are missing, client capacity is exceeded, or p99 send lag exceeds five milliseconds. Invalid runs remain in the raw output and tables but are excluded from policy conclusions and chart averages. This check is necessary, but it does not prove the host was otherwise idle.

## Ten-minute overload soak

```bash
RPC_BUILD_DIR=build-release bash tools/dev.sh build -DCMAKE_BUILD_TYPE=Release
python3 bench/soak.py --build-dir build-release --duration 600 --warmup 30 --rate 800
```

The warm-up is separate from the ten-minute measurement. Each backend adds 30 ms per call and has only two cache entries. The default offered load exceeds the expected pool throughput, so queue expiry and rejection are normal. The purpose is to verify bounded state and stable memory under sustained pressure, not to maximize success rate.

The summary records sampled maxima for pending calls, live records, active attempts, and fill records; per-process RSS trends; and process identity. It requires telemetry from all five services throughout the interval. Sustained growth is flagged when the fitted RSS slope exceeds 1 MiB/minute and late-versus-early median growth exceeds both 8 MiB and 10%. These are investigation thresholds, not a mathematical proof of no leaks. Allocator high-water marks, sanitizers, and test invariants are separate evidence.
