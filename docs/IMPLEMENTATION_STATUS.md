# Implementation and verification status

All six planned milestone feature sets are implemented. The [project plan](../PROJECT_PLAN.md) records the design, [README](../README.md) provides commands, and the [architecture guide](ARCHITECTURE.md) explains the implemented ownership and routing rules. Implementation and external-environment verification are distinguished below.

| Milestone | Implemented behavior | Verification |
|---|---|---|
| 1. Backend and proxy | Unary public/internal contracts, validation, manifest corpus, bounded LRU, OpenCV processing, asynchronous forwarding | Byte equality, hit reuse, invalid/missing inputs, cancellation, and deadline tests |
| 2. Reliable balancing core | Single-owner scheduler, bounded admission/queue, FIFO, slots, deadlines, cancellation, metrics, shutdown | Fake-clock boundary/race tests, overload and slow-replica integration, randomized invariants |
| 3. Failure/recovery | Standard health probes, passive transport failures, ejection, readiness, gradual recovery | Termination/restart tests, all-unhealthy rejection, late replies, recovery ramps |
| 4. Routing comparison | Round robin, least-in-flight, EWMA, replay client, reference calibration and rate sweeps | Latency adaptation/exploration tests, executable workload runner, raw results and schedule checks |
| 5. Cache-aware routing | Stable rendezvous home, bounded hints/expiry/LRU, stale-hint repair, pending fills, fixed/adaptive affinity | Waiting-versus-spillover tests, two-copy sharing, inaccurate predictions, eviction, fill failure, cancellation, epoch fencing, live bursts |
| 6. Reproducible evaluation | Startup/benchmark commands, all fault scenarios, reports/charts, resource sampling, memory soak, source/binary snapshots, pinned container inputs | Local runs and test evidence below; Docker runtime remains blocked by daemon permissions |

## Current test coverage

The current suite contains 61 checks: 33 scheduler/hash/hint/affinity/watchdog tests, three cache tests, thirteen live-service tests, six configuration/key tests, and six Python analysis tests. CTest groups them into four executables/scripts.

The scheduler tests check slot/queue/fill invariants across 40,000 seeded randomized events in addition to named deterministic cases. The cache suite exercises concurrent readers and writers. The analysis suite checks success-only percentiles, rejection/deadline rates, invalid generator schedules, cache-copy accounting, metric deltas, memory-trend classification, and reproducible traffic generation.

Release tests pass. AddressSanitizer and UndefinedBehaviorSanitizer tests pass, including live services and cleanup. Third-party binary libraries are not themselves rebuilt with instrumentation.

Clang 18 ThreadSanitizer runs the isolated scheduler and cache tests without compatibility flags. Application-level service checks also pass with `ignore_noninstrumented_modules=1:detect_deadlocks=0`. That mode excludes uninstrumented dependency modules and disables lock-order checking; it does not establish correctness of GDAL, Abseil, or gRPC internals. An unrestricted full-service run reported warnings in those prebuilt libraries, and GCC 13's thread-sanitizer runtime has a host memory-layout incompatibility. Fully instrumenting dependencies remains necessary for a complete dependency-level race/deadlock audit.

During those checks, the backend result handoff was tightened: workers publish results under a mutex and signal the completion queue; the owner thread starts and completes response operations. Shutdown now waits for outstanding request records before closing completion queues. Executables have a ten-second forced-exit watchdog, with status 124 distinguishing a forced stop from a graceful drain.

## Admission and memory interpretation

One outstanding asynchronous receive is posted at a time. The completion-queue thread handles arrival and scheduler admission directly, avoiding a separate unbounded application arrival inbox. Admitted records remain counted through response, cancellation notification, and upstream cleanup.

The default total record budget is 256 pending plus sixteen configured upstream slots, with one extra record for overload rejection. If that extra record is still occupied, the application stops posting receives until cleanup frees capacity. gRPC may then hold transport-level work subject to caller deadlines. Limits bound application state; they do not make gRPC buffers, kernel sockets, or allocator behavior disappear.

Backend calls similarly have bounded worker, queue, and live-record counts. Decoder stages already executing may finish after cancellation. Cache hints are capped by key count and replica membership; active fills are bounded by active upstream attempts. Sampled logs also have a bounded queue.

An initial Debug overload diagnostic exposed expensive adaptive queue scans while all slots were full. That run was interrupted and retained as diagnostic evidence in `results/soak-1k90bend/`; it is not a completed soak result. A capacity guard now skips policy prediction whenever dispatch is impossible, while timers still expire work. Optimized Release experiments use that implementation.

A subsequent burst diagnostic (`results/campaign-q5zzld9c/`) exposed unnecessary finish-time prediction in fixed affinity. That campaign was interrupted and is excluded from final comparisons. Hash rankings are now computed once per admitted affinity request; fixed affinity does not estimate slot-release times; adaptive routing shares slot estimates across a scheduler turn. Dedicated tests guard both complexity properties, and `rpc_slot_predictions_total` makes prediction work observable. A focused post-fix burst check reduced fixed-affinity successful p99 from roughly 1.5 seconds to roughly 106 ms while exposing its intended overload rejections. That change fixes scheduler overhead; it does not remove the hot-home bottleneck inherent in fixed affinity.

## Reproducibility and deployment

The Docker base image digest is fixed, packages come from the immutable Ubuntu snapshot `20261206T000000Z`, and certificate bootstrapping has a committed SHA-256 checksum. Snapshot metadata, the public registry digest, and the bootstrap package checksum were verified. The [reproducibility document](../deploy/REPRODUCIBILITY.md) records those inputs.

`docker compose -f deploy/compose.yaml config --quiet` passes. An actual image build was attempted but the Docker daemon rejected access to `/var/run/docker.sock`. No container runtime/build success is claimed. This is an operating-system account permission limit, not an unimplemented deployment file.

The locally verified library versions are gRPC 1.51.1, Protocol Buffers 3.21.12, OpenCV 4.6.0, nlohmann/json 3.11.3, prometheus-cpp 1.0.2, and GoogleTest 1.14.0. Package revisions are retained in `.deps/package-versions.txt`. Chart dependencies have a separate version lock. Every campaign records source and binary hashes and saves source/binary snapshots before starting services.

## Evaluation evidence

The preliminary one-second burst runner check in `results/campaign-z7e3c000/` successfully exercised fixed and adaptive affinity, cache outcomes, reports, and chart generation. It is a functional check, not a stable capacity measurement or statistical policy ranking.

Completed memory-soak and repeated-comparison evidence is recorded in the accompanying [evaluation notes](EVALUATION.md). That document identifies exact run directories, settings, observations, and limitations. Short runs are labeled as short runs; implementing a 60-second/five-repeat profile does not mean every possible full-matrix combination has been executed.

## Deliberately excluded scope

Retries, hedging, per-tenant fairness, adaptive concurrency, dynamic discovery, multiple proxies, persistent caches, TLS, and authentication remain outside the agreed project scope. The standard health client contract includes unary Check; streaming Watch is optional and not needed by this proxy. Least-in-flight is the chosen general default, with all other policies explicitly selectable.
