# RPC load balancer: complete project summary

Documentation snapshot: December 7, 2026. This document brings together the project's context, plan, implemented architecture, technology choices, testing, results, and conclusions. It summarizes existing implementation and measurements; writing it did not constitute a new benchmark run.

## 1. Executive summary

This project is a C++20 load balancer for a thumbnail-generation service. Clients send requests to one proxy, which distributes work across four independent backend replicas. Every replica can generate the same thumbnails, but each has its own in-memory cache.

The primary objective is a reliable, understandable balancing core: bounded queues, explicit concurrency limits, correct request lifetimes, deadlines, cancellation, failure detection, and recovery. Cache-aware routing is an optional optimization built on that core, not a substitute for it.

All six planned milestone **feature sets are implemented**. The project includes five routing policies, automated tests, local startup tools, fault scenarios, benchmark analysis, charts, resource sampling, and pinned container build inputs. Feature completion is distinct from verification completion: Docker execution remains unverified because of daemon permissions, and the entire long-duration benchmark matrix has not been run.

The central finding is that there is no universal winning policy. Adaptive cache affinity substantially improved the repeated-key and slowdown cases tested, matched the simpler baseline during a burst, and regressed under frequent eviction. Least-in-flight remains the default because it makes fewer assumptions and is a useful general baseline—not because it was fastest everywhere.

## 2. Context and motivation

The project began as a cache-aware RPC load-balancing idea. The focus was refined toward building a strong load balancer first, then measuring whether cache awareness earns its additional complexity. The design also serves as a learning project for someone new to distributed systems.

Thumbnail generation makes the trade-offs visible. A request for an existing cached thumbnail can be cheap, while a cache miss requires loading, decoding, resizing, and encoding an image. Sending work to the least-busy server can therefore conflict with sending it to the server that already has the answer.

The project asks:

- How should a proxy distribute work without overloading servers or accumulating unlimited requests?
- How should deadlines and cancellation interact with queues and active work?
- How can service continue when one backend fails or slows down?
- When is waiting for a cached result better than generating another copy elsewhere?
- How can experiments distinguish real improvements from misleading measurements?

This is a local systems-learning and evaluation project, not a production-ready public service.

## 3. Essential terminology

- **RPC:** a remote procedure call—one program asks another program to perform an operation. The thumbnail API is unary: one request, one response.
- **Proxy / load balancer:** the service clients contact; it chooses a backend for their request.
- **Replica:** an independently running copy of the backend. Replicas share access to the source corpus, not their caches or process memory.
- **In-flight request:** an upstream call that has started but has not completed locally.
- **Concurrency slot:** permission to have one active upstream call. It is not a CPU core or a network connection.
- **Cache hit / miss:** reuse an existing encoded thumbnail / generate a result because a cached one is unavailable.
- **Affinity:** preferring a particular server for a particular key.
- **Latency:** request completion time. Successful-call p99 is the time at or below which approximately 99% of successful calls finish; failed calls are reported separately.
- **Offered load:** requests the client attempts to send per second. **Goodput** counts successful responses per second, not merely attempts or quick failures.
- **Backpressure / admission control:** limiting accepted work instead of letting demand create unlimited memory use and waiting.

## 4. Original plan and implementation status

The implementation was organized into six increments so advanced routing would rest on tested lifecycle and capacity rules.

| Milestone | Delivered functionality |
|---|---|
| 1. Working backend and proxy | Public/internal RPC contracts, input validation, image corpus, OpenCV generation, bounded local LRU cache, asynchronous forwarding |
| 2. Reliable balancing core | Single-owner scheduler, shared bounded queue, concurrency slots, least-in-flight, deadlines, cancellation, metrics, shutdown |
| 3. Failure and recovery | Standard health probes, passive transport-failure detection, ejection, readiness, gradual recovery |
| 4. Routing comparison | Round robin, EWMA latency routing, timed replay client, calibration and shared-rate sweeps |
| 5. Cache-aware routing | Stable rendezvous hashing, fixed/adaptive affinity, bounded cache hints, fill predictions, stale-state repair |
| 6. Reproducible evaluation | Startup and benchmark commands, faults, reports/charts, memory soaks, CPU/RSS sampling, source/binary snapshots, pinned deployment inputs |

The detailed passing conditions remain in [PROJECT_PLAN.md](PROJECT_PLAN.md). [Implementation status](docs/IMPLEMENTATION_STATUS.md) distinguishes implemented behavior from external verification gaps.

## 5. Architecture and request flow

```text
Application or timed replay client
                |
                v
        One gRPC proxy
    validation + admission limits
                |
       Shared bounded queue
                |
    Scheduler + selected policy
                |
       +--------+--------+--------+
       v        v        v        v
    Backend A Backend B Backend C Backend D
     workers   workers   workers   workers
     cache A   cache B   cache C   cache D
       |        |        |        |
       +--------+--------+--------+
                |
      Same read-only image corpus
```

### The API and backend work

`GetThumbnail` accepts an image ID, image version, width, height, and JPEG/PNG output format. The public response contains encoded image bytes. The internal backend reply additionally identifies a cache hit, successful generation with insertion, or successful generation without caching. Diagnostic trailing metadata supports benchmark observations without adding cache fields to the public response message.

Image IDs resolve through a manifest rather than becoming arbitrary filesystem paths. Output dimensions are validated from 1 to 1024 per axis. The service resizes to those exact dimensions; preserving aspect ratio is not part of the API. Source file size and image dimensions are checked before decoding within the supported corpus constraints.

The cache key includes the normalized request fields and a pipeline version, with explicit field boundaries. That avoids confusing different inputs or reusing results after a pipeline change. Encoded payload bytes and entry counts have separate limits. LRU—least recently used—eviction removes older unused entries when necessary.

Each backend has a bounded worker pool and waiting queue. Simultaneous misses can generate duplicate results; there is no promise that concurrent requests share one computation. A result too large for the cache can still be returned if it fits the response limit.

### Ownership and asynchronous transport

The proxy uses gRPC's asynchronous completion queues rather than allocating a blocked application thread for each waiting RPC. One completion-queue thread owns the scheduler, request records, queue, slots, health state, and cache evidence. That gives one authoritative place to make state transitions.

The scheduler is independent of live network channels. It accepts events and explicit monotonic timestamps, then emits actions such as dispatch, cancel upstream, or finish a response. The transport adapter executes those actions. Tests can therefore control time and event ordering without waiting for real networks.

Backend workers do image processing, publish results under a mutex, and signal the backend completion queue. The completion-queue owner initiates response operations. Keeping transport lifetime changes on the owner thread makes cleanup easier to reason about.

### Why one shared proxy queue?

The proxy normally chooses a destination at dispatch time, using current health and capacity. Independent per-backend queues could trap work behind a slow server while another is idle. Fixed affinity deliberately adds home-specific waiting as a comparison policy; adaptive affinity permits limited intentional waiting.

## 6. Capacity, deadlines, cancellation, and failure semantics

These are starting defaults, not measured optimal settings:

| Setting | Default |
|---|---:|
| Backend replicas / upstream slots | Four replicas, four slots each: sixteen total |
| Proxy waiting queue | 256 requests and 1 MiB serialized request bytes |
| Proxy live-record envelope | 272 admitted records plus one rejection record |
| Maximum proxy queue residence | 100 ms |
| Default / maximum request lifetime | 2 seconds / 5 seconds |
| Serialized request / encoded response limit | 4 KiB / 4 MiB |
| Backend workers / pending work | Four / sixteen per replica |
| Backend cache | 64 MiB encoded payload and 10,000 entries per replica |
| Source image limits | 32 MiB file and 16,000,000 decoded pixels |
| Cache-hint directory / location lifetime | 10,000 keys / 30 seconds |
| Intentional adaptive-affinity window | 5 ms from enqueue; 1 ms predicted advantage required |

The record budget covers objects retained during response and cancellation cleanup, not just requests currently visible in the queue. If the rejection record is occupied, the proxy stops posting another receive until cleanup frees capacity. gRPC may still retain transport-level work; application bounds are not a strict bound on all process memory.

Queue waiting consumes the caller's existing deadline. Dispatch does not start a fresh timeout. Missing deadlines receive a default, and excessively long deadlines are capped. Internal elapsed-time calculations use a monotonic clock, which does not jump with wall-clock adjustments.

Failures are explicit: invalid input returns `INVALID_ARGUMENT`, missing images return `NOT_FOUND`, expired deadlines return `DEADLINE_EXCEEDED`, absent eligible backends return `UNAVAILABLE`, and admission/queue limits return `RESOURCE_EXHAUSTED`.

Cancellation ends the client's interest, but it does not prove remote processing has stopped. The proxy requests upstream cancellation and retains the slot until local upstream completion. Backend workers check cancellation between stages; an OpenCV operation already running may finish first.

Shutdown stops admission, fails queued work, permits a five-second active drain, then requests cancellation. Outstanding records are drained before completion queues close. A ten-second executable watchdog is the final bound; exit status 124 identifies a forced stop, not a graceful shutdown.

### Health and recovery

The proxy uses standard unary gRPC health checks: approximately one probe per second, 200 ms timeout, and timing jitter. Three consecutive failed probes eject an established replica; explicit `NOT_SERVING` ejects immediately. Three consecutive user-call `UNAVAILABLE` results also trigger ejection. Invalid requests, caller cancellation, and deadlines are not treated as backend failures.

Two successful probes admit a starting or unhealthy replica into recovery. Its limit increases from one slot toward the configured four, at one-second intervals. Existing attempts retain their slots during ejection. Cache hints are cleared, and a replica epoch prevents late pre-ejection replies from restoring obsolete cache evidence.

A restarted listening process is not instantly usable: channel reconnection, health thresholds, and the recovery ramp still take time. The proxy is ready when it accepts work and at least one replica is eligible.

## 7. Routing policies and why they exist

| Policy | How it chooses | Principal limitation |
|---|---|---|
| Round robin | Rotate among eligible replicas with free slots | Does not learn speed or cache location |
| Least-in-flight | Choose the available replica with the fewest active calls; rotate ties | Counts requests, not their processing cost |
| EWMA | Combine recent successful response-duration estimates with current load | Samples reflect request mix and cache effects, not just server speed |
| Fixed affinity | Stable hash assigns a healthy home; wait for that home's capacity | A hot key can overload one home while others have capacity |
| Adaptive affinity | Compare available service against predicted cached/fill completion, with bounded waiting | Predictions and cache hints can be wrong; extra decision work has a cost |

EWMA means exponentially weighted moving average. The implementation gives a new successful duration 20% weight and the previous estimate 80%. Its score combines estimated duration, active calls, and effective concurrency. It starts with least-in-flight until eligible replicas have enough samples, and periodically explores other available replicas so stale estimates do not permanently exclude them. This is a ranking heuristic, not a completion guarantee.

Affinity uses stable rendezvous hashing: the key and each replica ID receive a reproducible score, and the highest-ranked eligible replica is the home. The specified hash uses FNV-1a, key-length framing, and an avalanche step rather than platform-dependent `std::hash` behavior.

### Cache hints are not guarantees

A confirmed hint means a backend recently reported a hit or insertion. It can become stale after eviction. Hints expire, have bounded LRU storage, and are repaired when a response contradicts them.

A pending fill means an active attempt is expected to generate a copy. It is kept separate from confirmed cache evidence, cleared on failure/cancellation, and promoted only after confirmed insertion. The proxy can estimate whether waiting for that copy and a free slot would beat generating elsewhere. It does not merge waiting clients into one RPC.

Adaptive routing waits only when the predicted saving exceeds the margin and both its affinity budget and caller deadline permit it. The five-millisecond window starts at enqueue and never slides forward. After it expires, the oldest request uses available capacity without additional intentional affinity delay. That window is not a five-millisecond guarantee on total queueing or end-to-end latency.

### Why least-in-flight remains the default

It uses a simple current observation—outstanding calls—without needing a correct latency model or cache directory. It reacts indirectly to slow work because those calls remain active longer, and it dispatches when capacity is available. Those properties make it a reasonable baseline for an unknown workload.

It is not universally best. A slow replica can still have a free slot and a low active count, so least-in-flight continues sending it some traffic. Expensive and cheap calls both count as one. EWMA and adaptive routing were substantially better in our slowdown experiment.

The default is therefore an engineering judgment about simplicity and predictability, not a statistically proven overall winner. Persistent speed differences may favor EWMA; repeated expensive work may favor adaptive affinity. The final default explicitly refines an earlier proposed EWMA default.

## 8. Technology stack

| Component | Technology and role |
|---|---|
| Services and replay client | C++20: explicit ownership, memory, concurrency, and scheduling |
| Platform and compilers | Linux/Ubuntu 24.04; GCC 13.3 normal builds, Clang 18 additional checks |
| Build | CMake and Ninja; Debug, Release, core-only, and sanitizer configurations |
| RPC and schemas | gRPC C++ 1.51.1 and Protocol Buffers 3.21.12 |
| Image processing | OpenCV 4.6.0 for decoding, resizing, and JPEG/PNG encoding |
| Configuration | JSON with nlohmann/json 3.11.3; startup validation |
| Metrics and logging | prometheus-cpp 1.0.2; Prometheus-format endpoint and bounded structured JSON logs |
| C++ tests | GoogleTest 1.14.0 and CTest |
| Runtime checks | AddressSanitizer, UndefinedBehaviorSanitizer, separate ThreadSanitizer build |
| Orchestration and analysis | Python 3, standard-library statistical summaries, Matplotlib charts |
| Locally verified chart environment | Python 3.12, Matplotlib 3.10.8, NumPy 2.4.1; full closure in `bench/requirements-lock.txt` |
| Deployment | Docker and Compose with pinned Ubuntu image and archive snapshot |

These are the locally recorded versions, not claims that arbitrary combinations have been tested. There is no database, Redis, persistent cache, or second networking framework. Prometheus server/dashboard installation is optional; the metrics endpoint and benchmark collection work without it.

The Docker base image is pinned by digest and package inputs use Ubuntu snapshot `20261206T000000Z`. Certificate bootstrapping has a committed checksum, while TLS and package signature verification remain enabled. Exact pins and retention limitations are in [deployment reproducibility](deploy/REPRODUCIBILITY.md). Local extracted packages and container packages are separate recorded environments, not claimed byte-identical builds.

## 9. Observability and evaluation method

Metrics cover queue depth, active attempts, live records, health, errors, cache outcomes, hints, fills, predictions, affinity waiting, and scheduler timing. Sampled JSON logs explain dispatch decisions and health transitions. The logging queue is bounded and counts dropped records. Raw image IDs are not unbounded metric labels.

The C++ replay client sends requests at scheduled times independently of earlier responses. This matters: a client that waits for every response would reduce offered load when the server slows, hiding overload. Results retain failures, actual send lag, cancellation, deadlines, selected replica, cache outcome, and wait times.

The runner compares policies under common limits and traces, applies explicit warm-up, injects faults, and alternates policy order across repeats. It retains raw JSONL, configuration, seeds, event timestamps, metrics, CPU/RSS samples, environment/package versions, source/binary hashes and snapshots, summaries, reports, and PNG/SVG charts.

Schedule validity requires all expected result records, no client-capacity misses, and p99 send lag no greater than 5 ms. Invalid runs are preserved, excluded from conclusions, and cause a nonzero campaign exit. The client caps concurrency at 4,096; traces are capped at one million requests.

The benchmark supports uniform keys, repeated keys, hot keys, fresh-key bursts, mixed thumbnail sizes, slowdown/restoration, process kill/restart, eviction, overload, cancellation, and short deadlines. Calibration measures a common least-in-flight reference; sweeps test 25%, 50%, 75%, 100%, and 125% of it rather than normalizing each policy to its own capacity.

## 10. Correctness and sanitizer results

The current suite contains **61 checks**, grouped into four CTest entries:

- 33 scheduler, hash, hint, affinity, and watchdog checks.
- Three cache checks, including concurrent access.
- Thirteen live-service checks and six configuration/key checks.
- Six Python benchmark-analysis checks.

Debug and Release suites passed. Scheduler invariants were exercised across 40,000 seeded randomized events, alongside deterministic timing tests. Checks cover slot limits, unique dispatch, expiry boundaries, cancellation, failed fills, stale hints, recovery, shutdown, and all three adaptive outcomes: waiting wins, generating elsewhere wins, and two cached locations share traffic.

AddressSanitizer/UndefinedBehaviorSanitizer suites passed, including live services. Clang ThreadSanitizer passed isolated scheduler/cache tests without compatibility flags. Full-service ThreadSanitizer checks passed with `ignore_noninstrumented_modules=1:detect_deadlocks=0`; that excludes uninstrumented dependency modules and disables lock-order checking. Prebuilt dependency internals were not fully audited. An unrestricted run reported third-party warnings, and GCC's older ThreadSanitizer encountered a host memory-layout incompatibility.

Passing tests provide evidence for exercised conditions, not proof of all possible correctness or leak/race freedom.

## 11. Measured policy results

The main comparison is `results/campaign-6m9k01wh/`: five policies, four workloads, two repeats—**40 valid runs**. Each used one second of warm-up and three seconds of measurement, a base offered rate of 300/s, 2 ms injected per-call delay, and 20 ms additional generation delay. Burst traffic averaged approximately 1,140/s.

The recorded host was an AMD Ryzen 5 7530U with six physical cores, twelve logical CPUs, approximately 13.5 GiB reported memory, and Linux 6.8. All services shared this host; these are not measurements of four separate machines.

The following values are **means of two run-level successful p99 latencies**, not pooled percentiles. Parentheses show mean success percentage.

| Workload | Round robin | Least-in-flight | EWMA | Fixed affinity | Adaptive affinity |
|---|---:|---:|---:|---:|---:|
| Repeated keys | 27.91 ms (100%) | 27.84 ms (100%) | 27.83 ms (100%) | 5.84 ms (100%) | 4.87 ms (100%) |
| Fresh-key burst | 26.22 ms (100%) | 25.11 ms (100%) | 26.06 ms (100%) | 105.33 ms (60.69%) | 25.65 ms (100%) |
| Temporary slowdown | 106.99 ms (100%) | 106.26 ms (100%) | 28.34 ms (100%) | 202.44 ms (94%) | 30.49 ms (100%) |
| Frequent cache eviction | 29.20 ms (100%) | 28.85 ms (100%) | 32.71 ms (100%) | 34.28 ms (100%) | 31.82 ms (100%) |

### What the results teach us

**Repeated keys: locality can matter more than active-call count.** Adaptive p99 was about 82% lower than least-in-flight. Fixed/adaptive averaged 0.5 observed generations during measurement, compared with 34.5 for least-in-flight. However, the short warm-up left some non-affinity copies cold. Longer fully warmed tests could narrow this difference. Both served the offered 300/s; this shows latency and recomputation benefits, not higher maximum capacity.

**Bursts: extra copies can be worth generating.** Fixed affinity saved generation work—four observed reports—but rejected roughly 39% of requests because the home bottlenecked. Adaptive and least-in-flight each reported sixteen generations and served all offered requests. Adaptive's p99 was about 2% higher than the baseline, adding little measured value here. Minimizing recomputation is not the same as maximizing useful service.

**Slowdown: active count alone misses server speed.** Least-in-flight still used the slow replica, and enough slow calls remained to dominate p99. EWMA and adaptive routing reduced tail latency substantially. Adaptive's reduction versus least-in-flight was about 71%. This is evidence for specialized routing when backends differ in speed, not a reason to claim the default always wins.

**Eviction: less computation does not guarantee less latency.** Adaptive performed roughly 9% fewer generations than least-in-flight but had about 10% worse p99. Stale hints, imperfect predictions, and waiting are plausible contributors. The aggregate results do not isolate their individual causal contributions. This negative result supports keeping cache affinity optional.

**Measure failures alongside latency.** Successful-call latency alone can make an aggressively rejecting policy look good. Always interpret latency with success rate, goodput, deadlines, and generation work. Observed generation reports also undercount work abandoned before a client receives a successful response.

## 12. Overload, failure, and other validation results

### Two ten-minute overload soaks

Each run had a separate 30-second warm-up and 600-second measurement at 800 offered requests/s: 480,000 arrivals. Sixteen upstream slots, 30 ms injected per-call delay, and two-entry backend caches intentionally created overload.

| Run under `results/` | Successes | Overload rejections | Deadline misses | Proxy peak RSS | Maximum sampled pending / active |
|---|---:|---:|---:|---:|---:|
| `soak-je67dtsi` | 279,937 | 200,063 | 0 | 20.99 MiB | 88 / 16 |
| `soak-uizoahss` | 274,457 | 205,543 | 0 | 20.89 MiB | 85 / 16 |

Both maintained valid generator schedules and recorded every arrival. The second recorded 1,196 samples per service, no restarts, and no memory-trend investigation flags. Proxy early-to-late median RSS growth was 376 KiB, with a fitted slope of 35.8 KiB/minute, below the 1 MiB/minute diagnostic threshold. Sampled live records peaked at 102; backend peak RSS was approximately 64–65 MiB each.

The useful conclusion is controlled overload for these conditions: bounded active work, explicit rejection, and no concerning measured memory trend. The roughly 457–466 successful responses/s are specific to this deliberately delayed overload workload, not the project's universal capacity. The runs do not prove every allocation bounded or every leak absent.

The soaks tested the optimized adaptive core during implementation. Later shutdown draining and fixed-affinity optimization changes were checked separately; the retained soak hashes should not be relabeled as the final binary revision.

### Other completed scenarios

- `campaign-72zotlac`: thirty valid two-second checks across all policies for uniform, mixed, hot-key, overload, cancellation, and deadline traffic. Each cancellation case recorded 67 cancelled and 133 successful requests; each deadline case recorded 100 deadline failures and 100 successes.
- `campaign-z8fbinoe`: fifteen-second kill/restart cases for least-in-flight, fixed affinity, and adaptive affinity. Each recorded 4,497 successes and three `UNAVAILABLE` failures. No retries are implemented. Recovery timing differed; adaptive did not reconnect within that run's remaining 5.25-second post-restart window.
- `campaign-a8zgya6y`: a forty-second adaptive follow-up confirmed full recovery after restart, with 11,997 successes, three `UNAVAILABLE` failures, and successful p99 4.88 ms. Non-faulted and restarted processes exited gracefully.
- `campaign-2o8rprzb`: calibration maintained a valid schedule through 4,000 offered requests/s, with about 3,994 successful/s. Higher calibration steps overloaded the generator, so saturation was **not established**. Nine of ten short sweep cases were valid; the other had 23.1 ms p99 send lag, was excluded, and correctly caused a nonzero exit.
- A direct-backend reference completed 300/300 calls at 100/s with all cache hits and p99 4.53 ms. Its rate/cache state differed from proxy cases; subtracting those percentiles would not establish proxy overhead.

## 13. Problems found and implementation lessons

Early diagnostics exposed scheduler overhead, not just backend bottlenecks:

1. Adaptive routing repeatedly evaluated queued requests when every slot was full. The scheduler now skips destination prediction when no dispatch is possible; timers still expire work and advance recovery.
2. Fixed affinity performed unnecessary finish-time calculations and repeated key hashing. Hash rankings are now computed once per admitted affinity request, and fixed affinity does not predict slot release. Adaptive estimates are reused within a scheduler turn until a dispatch changes the relevant replica's active work.
3. Backend response handoff and shutdown were tightened during correctness checks: workers publish under synchronization, completion-queue owners initiate responses, and request records drain before queue shutdown.

The interrupted diagnostics `soak-1k90bend` and `campaign-q5zzld9c` are retained but excluded from completed comparisons. A focused post-fix fixed-affinity burst check reduced successful p99 from roughly 1.5 seconds in the diagnostic version to approximately 106 ms. The policy still rejected overloaded home traffic: fixing implementation cost did not eliminate its architectural bottleneck.

The broader lessons are to separate lifecycle safety from policy heuristics, put explicit bounds on state, retain failed experiments, and measure the scheduler itself. A clever policy is useful only if its decision cost and prediction errors do not outweigh its benefit.

## 14. Limitations and what remains unverified

- Main comparisons were short and had only two repeats. The implemented full profile—30-second warm-up, 60-second measurement, five repeats—has not been executed across the entire matrix. No statistically robust universal ranking is claimed.
- Artificial delays deliberately expose cache/queue trade-offs. Separate zero-delay, representative-image experiments are needed to characterize actual image-processing performance.
- Local processes share CPU, filesystem caches, memory bandwidth, and host activity. Separate-machine network behavior and production traffic are untested.
- Maximum sustainable capacity, matched-condition proxy overhead, optimal concurrency/cache settings, and the default policy's superiority across unknown workloads remain unestablished. Calibration provides a valid reference lower bound, not a proven saturation ceiling.
- Compose configuration and pinned inputs were checked, but actual image build/runtime was blocked by this account's Docker socket permissions. This is an environment verification gap, not a missing deployment file.
- Application bounds do not fully bound gRPC, allocator, kernel, or decoder memory. Sanitizer coverage does not establish correctness of all uninstrumented libraries.
- Raw results live under ignored `results/`; they are local artifacts, not automatically part of a fresh checkout. Long-term preservation requires explicitly archiving evidence. Ubuntu snapshot and image-layer availability are externally controlled too.

Intentionally excluded features include automatic retries, hedging, shared in-progress response coalescing, adaptive concurrency, tenant fairness, live membership discovery, multiple proxies, persistent caches, TLS, and authentication. One proxy remains a single point of failure. Keep the demo private; it should not be exposed publicly.

## 15. Running and exploring the project

From the repository root, after installing the documented development dependencies:

```bash
bash tools/dev.sh build
bash tools/dev.sh test
bash tools/dev.sh demo
```

Without sudo on the supported Ubuntu host, `/usr/bin/python3 tools/bootstrap_local.py` can extract dependencies into `.deps/`; the development wrapper loads them without system-wide installation. See [README](README.md) for prerequisites and scope.

The default demo RPC address is `127.0.0.1:50051`, and metrics are at `http://127.0.0.1:9090/metrics`. In another terminal:

```bash
bash tools/dev.sh client --image demo --width 128 --height 128 --output results/thumbnail.png
```

To automatically start, verify, and stop the stack on available ports:

```bash
bash tools/dev.sh demo --smoke --port 0 --metrics-port 0 --policy adaptive_affinity
```

For comparisons, install chart dependencies in your Python environment using the supplied lock file, then run:

```bash
bash bench/run.sh
bash bench/run.sh --profile full --rate 300
bash bench/run.sh --profile full --calibrate --sweep
```

The runner builds Release binaries and saves campaign evidence under `results/`. The complete matrix can take hours. For a ten-minute overload memory check:

```bash
RPC_BUILD_DIR=build-release bash tools/dev.sh build -DCMAKE_BUILD_TYPE=Release
python3 bench/soak.py --build-dir build-release
```

Container startup, when Docker daemon access is available:

```bash
docker compose -f deploy/compose.yaml up --build -d
docker compose -f deploy/compose.yaml down
```

Containers are configured with read-only filesystems, non-root execution, and resource limits. Only proxy RPC/metrics ports are published, bound to localhost. Startup order is not readiness; probes determine eligibility.

### Repository guide

```text
proto/                     Public/internal thumbnail and health schemas
src/backend/               Worker pool, image processing, cache, server
src/proxy/scheduler/       State machine, capacity, queue, timing, health transitions
src/proxy/transport/       gRPC operations, probes, records, lifecycle adaptation
src/proxy/policies/        Hashing and affinity decision helpers
src/proxy/cache_hints/     Bounded confirmed-location directory
src/common/                Configuration, keys, metrics, logging, watchdog
tools/replay/              C++ timed RPC client
tools/                     Dependency bootstrap, corpus, local cluster, startup
tests/unit/                Scheduler, cache, configuration, analysis checks
tests/integration/         Live RPC behavior checks
bench/                     Runner, calibration, analysis, charts, memory soak
deploy/                    Docker/Compose, pinned inputs, example configuration
docs/                      Architecture, evaluation, status, benchmark instructions
results/                   Ignored generated local evidence
```

## 16. Conclusion and sensible next steps

The project delivers a working, bounded, testable load-balancing system and an experiment framework that records improvements as well as regressions. Its strongest result is the combination of lifecycle correctness, controlled overload, failure handling, and honest policy comparisons—not a claim that one algorithm always wins.

Least-in-flight is a defensible baseline. Cache affinity can substantially reduce repeated generation and latency, but strict locality can sacrifice throughput. Adaptive routing mitigates that bottleneck, yet imperfect hints and waiting can still make it worse than the simpler baseline. EWMA is promising where backend speed differs, with its own request-mix bias to evaluate.

The most useful next work is stronger validation rather than immediately adding mechanisms: verify the container build, run longer fully warmed comparisons on a controlled host, test representative zero-delay image workloads, measure matched-condition overhead, and investigate eviction regressions with targeted experiments. These are proposed next steps, not measurements already completed.

### Further reading within this repository

- [README](README.md): installation and operational commands.
- [Project plan](PROJECT_PLAN.md): learning-oriented design and original passing conditions.
- [Architecture](docs/ARCHITECTURE.md): implemented ownership and routing rules.
- [Implementation status](docs/IMPLEMENTATION_STATUS.md): coverage and verification boundaries.
- [Evaluation notes](docs/EVALUATION.md): measured findings and exact evidence directories.
- [Benchmarking](docs/BENCHMARKING.md): workload definitions, methodology, and commands.
- [Deployment reproducibility](deploy/REPRODUCIBILITY.md): image/package pins and environment caveats.
