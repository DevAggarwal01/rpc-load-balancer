# Evaluation notes

These notes distinguish measured evidence from the available benchmark features. The full 30-second warm-up / 60-second measurement / five-repeat profile is implemented; the verification runs below use shorter repeated comparisons and separate ten-minute memory soaks. They are local engineering evidence, not production capacity claims.

## Correctness checks

The current suite has 61 checks covering the scheduler, cache directory, routing, worker/transport lifetime, configuration, live RPCs, and statistical analysis. Release and address/undefined-behavior sanitizer suites pass. Core and cache concurrency checks pass under Clang ThreadSanitizer without compatibility flags. The full application suite passes under the documented third-party compatibility mode; third-party dependency internals and lock ordering are excluded by that mode.

The tests include the three required adaptive outcomes: waiting for a soon-free cached replica, generating elsewhere when the home is backed up, and sharing traffic across two confirmed copies. They also cover stale hints, eviction, failed fills, cancellation, queued expiry, an inaccurate wait estimate, bounded affinity delay, replica generations, and recovery.

## Completed overload memory soaks

Both runs offered 800 requests/second after a separate 30-second warm-up, measured for 600 seconds, used sixteen total upstream slots, injected 30 ms per-call delay, and limited each backend cache to two entries. Excess demand was expected to be rejected. There were no client capacity misses, the p99 send lag stayed below the 5 ms validity threshold, and all 480,000 measured arrivals produced result records.

| Run directory under `results/` | Successes | Overload rejections | Deadline misses | Proxy peak RSS | Maximum pending | Maximum active |
|---|---:|---:|---:|---:|---:|---:|
| `soak-je67dtsi` | 279,937 | 200,063 | 0 | 20.99 MiB | 88 | 16 |
| `soak-uizoahss` | 274,457 | 205,543 | 0 | 20.89 MiB | 85 | 16 |

The latter run recorded 1,196 samples per service, no service restarts, and no memory-trend investigation flags. Proxy early-to-late median RSS growth was 376 KiB; the fitted slope was 35.8 KiB/minute, below the diagnostic threshold of 1 MiB/minute. Sampled live records peaked at 102, below the 273-record envelope. Backend peaks were approximately 64–65 MiB each. This shows stable behavior for this particular sustained overload; it does not prove absence of all leaks or bound every possible decoder/framework allocation.

These soaks exercised the optimized adaptive core during implementation. The second retains source and binary snapshots. Final shutdown-record draining and fixed-affinity prediction optimizations were subsequently checked by the Release, sanitizer, and policy-comparison tests. The soak artifacts should not be silently relabeled as an identical binary revision to later runs; their hashes record the actual versions tested.

## Diagnostic findings retained separately

- `soak-1k90bend` was interrupted after exposing repeated adaptive queue prediction when every slot was full. It is not a completed soak result. A capacity guard removed work that could not produce a dispatch.
- `campaign-q5zzld9c` was interrupted after exposing unnecessary prediction and repeated hashing in fixed affinity. Its partial results are excluded from final policy comparisons. Hash rankings are now cached per request, fixed affinity performs no slot prediction, and adaptive routing shares slot estimates within a turn.
- `campaign-717zyq3y` is a focused post-fix fixed-affinity burst check. At an average offered rate of about 1,140/s, it served 62.8% of calls successfully, with successful p99 latency about 105.6 ms and four observed generation reports. The diagnostic version's p99 was roughly 1.5 seconds. The corrected policy exposes the intended hot-home bottleneck through bounded waiting and rejection instead of excessive scheduler overhead.

The sampled queue-time limits describe application residence after admission. Successful end-to-end latency also includes backend work and network handling. Comparing success rates alongside latency is essential: rejecting more requests can make successful latency look shorter.

## Repeated policy comparison

`results/campaign-6m9k01wh/` contains all five policies across repeated-key, fresh-key burst, slowdown, and eviction workloads, with two repeats each. All 40 runs maintained a valid offered schedule. Each used a one-second warm-up and three-second measurement, a base rate of 300/s, 2 ms per-call delay, and 20 ms additional generation delay. The burst's average offered rate was approximately 1,140/s. Source/binary snapshots, raw responses, metrics, resource samples, reports, and PNG/SVG charts are retained together. A subsequent independent dispatch-capacity assertion changes no valid routing decisions.

The table reports the mean of the two run-level successful p99 latencies, not a pooled percentile. Parentheses show mean success percentage. These short runs demonstrate behavior; two repeats do not establish a statistically reliable production ranking.

| Workload | Round robin | Least-in-flight | EWMA | Fixed affinity | Adaptive affinity |
|---|---:|---:|---:|---:|---:|
| Repeated keys | 27.91 ms (100%) | 27.84 ms (100%) | 27.83 ms (100%) | 5.84 ms (100%) | 4.87 ms (100%) |
| Fresh-key burst | 26.22 ms (100%) | 25.11 ms (100%) | 26.06 ms (100%) | 105.33 ms (60.69%) | 25.65 ms (100%) |
| Temporary slowdown | 106.99 ms (100%) | 106.26 ms (100%) | 28.34 ms (100%) | 202.44 ms (94%) | 30.49 ms (100%) |
| Cache eviction | 29.20 ms (100%) | 28.85 ms (100%) | 32.71 ms (100%) | 34.28 ms (100%) | 31.82 ms (100%) |

What these observations mean:

- Affinity avoids extra cold copies in the repeated-key run: fixed/adaptive averaged 0.5 observed generations during measurement, versus 29–34.5 for the other policies. The short warm-up leaves some non-affinity copies cold; this advantage must not be extrapolated to fully warmed steady state.
- During the burst, fixed affinity generated only four copies but overloaded one home, rejecting roughly 39% of requests. Adaptive routing generated sixteen, like the non-affinity policies, and maintained throughput. Saving generation work is not useful if too many callers fail.
- EWMA and adaptive routing avoided much of the slow replica's tail. Fixed affinity remained tied to its home and incurred both longer waits and rejection.
- Adaptive routing was not universally better: under eviction its p99 was about 10% worse than least-in-flight, despite roughly 9% fewer observed generations. Least-in-flight therefore remains the general default; adaptive affinity is an explicitly selectable workload-dependent experiment.

A direct-backend reference in the same campaign completed all 300 calls at 100/s, with successful p99 4.53 ms and all cache hits. Its different rate and cache state mean subtracting that percentile from a proxy percentile would not measure proxy overhead.

## Additional scenario validation

`results/campaign-72zotlac/` exercised uniform, mixed-size, hot-key, overload, cancellation, and deadline workloads for all five policies: 30 runs, all with valid generator schedules. These were two-second functional checks after a half-second warm-up, not capacity measurements. Every cancellation case recorded the intended 67 cancelled and 133 successful calls; every deadline case recorded 100 deadline failures and 100 successes. Overload cases returned bounded `RESOURCE_EXHAUSTED` rejections rather than unbounded queueing.

`results/campaign-z8fbinoe/` killed one backend at 4.5 seconds and restarted it at 9.75 seconds during a 15-second, 300/s measurement, for least-in-flight, fixed affinity, and adaptive affinity. All three schedules were valid; each completed 4,497 calls and returned three `UNAVAILABLE` failures around termination. These are expected without retries. Least-in-flight and fixed affinity recorded full health recovery by the end; adaptive's channel had not reconnected within the remaining 5.25-second window. A restarted listening process is not immediately a recovered upstream channel; transport reconnect backoff and health thresholds still apply.

The longer adaptive-only confirmation, `results/campaign-a8zgya6y/`, measured 40 seconds at 300/s, killed the backend at 12 seconds, and restarted it at 26 seconds. The restarted replica passed recovery and returned to full health before measurement ended. The valid schedule recorded 11,997 successes and three `UNAVAILABLE` failures, with successful p99 4.88 ms. All non-faulted processes and the restarted backend exited gracefully afterward.

`results/campaign-2o8rprzb/` verified automatic least-in-flight calibration and a shared five-rate sweep for least-in-flight and adaptive affinity. Calibration maintained valid schedules through 4,000 offered requests/s (approximately 3,994 successful/s). Higher calibration rates overloaded the generator, so `saturation_bracketed` is correctly false: this reference is a measured lower bound, not an established saturation point. Nine of ten one-second sweep runs were valid. The least-in-flight run near 3,993/s had 23.1 ms p99 send lag and is explicitly excluded from comparisons; the runner preserved its data, generated the report, and exited nonzero to flag it. All other sweep runs completed every offered call. These deliberately short checks validate calibration, shared-rate selection, and invalid-run handling, not a capacity claim.

## Reproducing and extending the evidence

Use the commands in [BENCHMARKING.md](BENCHMARKING.md). Run the full profile and calibration sweeps on an otherwise idle, controlled host before using these results to size a deployment. Explicit artificial service delays make cache trade-offs visible; zero-delay experiments measure the actual image-processing workload. Generation reports observed by successful clients undercount work abandoned during failures or cancellation.

Compose configuration and immutable build inputs were checked. Actual Docker image build/runtime verification remains blocked by this account's Docker socket permissions. This does not invalidate the locally executed C++ service tests, but it does leave container execution as an external verification gap.
