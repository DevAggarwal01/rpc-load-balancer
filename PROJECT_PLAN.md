# RPC load balancer: project plan and architecture

All six milestone feature sets are implemented. See [README.md](README.md) for build/run commands, [implementation status](docs/IMPLEMENTATION_STATUS.md) for verification boundaries, and [evaluation notes](docs/EVALUATION.md) for measured results and limitations. The sections below explain the project architecture and its original passing conditions; container execution and the complete long-duration benchmark matrix remain external verification work.

## 1. What we are building

We will build a C++ service that receives thumbnail requests and distributes them across four backend servers. The load balancer will decide which server should do each piece of work, limit how much work enters the system, and keep serving requests when a server fails or slows down.

A thumbnail service gives us a realistic workload: some requests are cheap because the result is already cached, while others require image processing. It also gives us an optional advanced feature: routing a request toward a server that probably already has its result.

The main objective is a reliable, understandable load balancer. We will judge it by correctness, successful throughput, latency, behavior under overload, and recovery from failure. Cache awareness is a later optimization, with its own measurements.

This document records the design decisions for implementation. Numbers below are chosen starting defaults, not measured claims about performance. Benchmarks may justify changing them; any change must be recorded with its reason.

## 2. The basic ideas

An **RPC**, or remote procedure call, lets a program ask another program to do work. We will use gRPC, which handles network communication, and Protocol Buffers, which describe the request and response formats. A **unary RPC** has one request and one response.

A **replica** is another running copy of the backend service. All four replicas can generate the same thumbnails from the same read-only image collection. They have separate memory and separate caches.

A **proxy** sits between clients and replicas. Clients know one proxy address; the proxy knows the four backend addresses. In this project, the proxy is the load balancer.

**Concurrency** means work that is active at the same time. Each replica initially gets four proxy-side slots. A slot represents permission for one active upstream RPC; it does not necessarily mean one CPU core or one network connection.

A **queue** holds requests that have arrived but have not been dispatched. A **deadline** says when the client stops wanting a result. A **cancellation** says the client no longer wants it, possibly before the deadline.

A **cache** stores previously generated results. A cache hit reuses a result; a cache miss requires generating it. When a cache fills, it evicts older entries to make space.

**Throughput** is work completed per second. **Goodput** counts successful useful responses rather than all attempts. **Latency** is how long a request takes. The p99 latency is the duration at or below which 99% of the measured requests finish. We will always report which requests a latency statistic includes.

## 3. System shape and scope

```text
Replay client or application
            |
            v
       gRPC proxy
  admission and validation
            |
   one shared waiting queue
            |
 scheduler + routing policy
            |
     +------+------+------+
     v      v      v      v
     A      B      C      D       backend replicas
   cache  cache  cache  cache
     |      |      |      |
     +------+------+------+
            |
   same read-only image corpus
```

The proxy will use the gRPC asynchronous completion-queue API. This API gives explicit completion events and lifetimes, which fits the scheduler ownership model described below. It is more work than a blocking server, but avoids tying up one proxy thread per waiting request.

The first release includes one proxy, four configured replicas, one unary thumbnail method, a bounded queue, least-in-flight routing, deadlines, cancellation, health detection, recovery, metrics, and graceful shutdown. Backend addresses are static configuration; changing membership requires restarting the proxy.

The completed project adds round robin, latency-aware routing, fixed affinity, adaptive cache affinity, and a reproducible benchmark suite.

We defer automatic retries, speculative duplicate requests called hedging, adaptive concurrency limits, per-tenant fairness, dynamic service discovery, multiple proxies, and persistent caches. Each introduces another independent control mechanism or coordination problem. Fixed configurable limits make the first system easier to explain and verify.

The demo runs on a private local Compose network, with exposed ports bound to localhost. Authentication, TLS, and public deployment are outside this version. A single proxy is a single point of failure: replica failure is tolerated, proxy failure is not. This project will not claim production availability or security.

### Technology stack

The **technology stack** is the collection of languages, libraries, and tools used to build and run the project. Each choice below has a specific job.

| Area | Choice | What it does and why we chose it |
|---|---|---|
| Implementation language | C++20 | Runs the proxy, backends, and replay client. It gives us explicit control over memory, object lifetimes, and concurrency, which are central learning goals for this project. |
| Development platform | Linux; GCC for normal builds, Clang for additional checks | Provides a consistent environment for network services and containers. Testing with a second compiler helps expose portability and correctness problems. |
| Build system | CMake and Ninja | CMake describes how source files and libraries fit together; Ninja executes the build steps. The same project definitions support local development, tests, and container builds. |
| Network RPC framework | gRPC C++ | Carries requests between clients, the proxy, and replicas. Provides deadlines, cancellation, status codes, and a standard health service, so we can focus on balancing rather than inventing a network protocol. |
| Message definitions | Protocol Buffers (`.proto` files and `protoc`) | Defines the fields in each request and response and generates matching C++ code. This gives all processes a shared, explicit communication contract. |
| Image processing | OpenCV | Decodes source images, resizes them, and encodes JPEG or PNG thumbnails. This creates a useful backend workload without writing image codecs ourselves. |
| Local cache and scheduler structures | C++ standard library | Provides containers, synchronization, threads, and clocks. The LRU cache and scheduling logic are project code, so their limits and behavior remain visible and testable. |
| Configuration | JSON with `nlohmann/json` | Stores replica addresses, policy selection, and limits in one readable file. Parsing is handled by the library; our code validates the meaning and relationships of the settings. |
| Unit and integration tests | GoogleTest and CTest | GoogleTest expresses expected behavior; CTest runs the test executables through the build system. A project-owned fake clock makes scheduler timing tests deterministic. |
| Runtime correctness checks | AddressSanitizer, UndefinedBehaviorSanitizer, and ThreadSanitizer | Detects memory misuse, undefined C++ behavior, and data races during development. ThreadSanitizer runs in a separate build from AddressSanitizer. |
| Local deployment | Docker Engine and Docker Compose | Packages the proxy and backend dependencies, then starts one proxy and four replicas with consistent configuration, networking, and resource limits. A container is an isolated process environment; it does not imply a separate physical machine. |
| Metrics and logs | Prometheus C++ client library (`prometheus-cpp`) and structured JSON logs | Exposes counters, gauges, and latency histograms on an HTTP endpoint. JSON log records explain individual events. A running Prometheus server or dashboard is optional; the demo must work without one. |
| Load generation | Custom C++ replay client using gRPC | Sends a recorded sequence of keys at specified times with specified deadlines. A custom client is necessary to test affinity and keep offered load independent of response speed. |
| Benchmark analysis | Python 3 and Matplotlib | Reads recorded results, computes summaries, and produces standalone charts. Python is used for analysis, while request handling and scheduling remain in C++. |

There is no database or Redis dependency. Each replica keeps its own temporary in-memory cache, and the proxy keeps temporary scheduling state and cache hints. Restarting a process loses that process's state. This is intentional: independent local caches are the reason affinity can help, and avoiding persistent storage keeps the project focused.

The proxy's scheduler will use standard C++ threads, queues, and timers alongside gRPC's completion queues. We will not add a second asynchronous networking framework such as Boost.Asio. The HTTP metrics endpoint is provided by the metrics library rather than a separate application web framework.

Dependency releases will be selected and pinned when the initial build is implemented. The repository will record exact versions or commits, the container base-image digest, and the compiler version used for published results. CMake dependency declarations and the container build will use those pins rather than downloading moving branches. Python analysis dependencies will be recorded with exact versions as well. This makes the environment reproducible without claiming that untested version combinations have already been validated.

## 4. Request and backend contract

The public method is:

```text
GetThumbnail(image_id, image_version, width, height, output_format)
    -> encoded thumbnail bytes
```

An image ID resolves through a manifest; it is never interpreted as an arbitrary filesystem path. The manifest maps a particular ID and version to immutable image bytes. Supported formats are JPEG and PNG. Dimensions must be between 1 and 1024 on each axis. The backend resizes to the exact requested dimensions; aspect-ratio preservation is not part of this API. JPEG quality and other encoder settings are fixed and documented.

The canonical cache key contains the normalized fields plus a thumbnail-pipeline version. The latter changes if resizing or encoding behavior changes. The key uses a structured encoding with explicit field boundaries, so different requests cannot accidentally become the same key through ambiguous string concatenation.

The internal backend response also reports `HIT`, `GENERATED_AND_CACHED`, or `GENERATED_NOT_CACHED`. These fields are for proxy decisions and metrics, not a promise exposed to application clients. A result too large for the cache can still be returned if it fits the response limit.

Each backend has a thread-safe, byte-limited least-recently-used cache. “Least recently used” means evicting entries that have gone longest without being accessed. The byte accounting covers encoded payloads; entry-count limits bound metadata separately. Image files are decoded only after checking file and image dimensions against configured limits. This protects the demo from unexpectedly large source images.

There will be four image-processing workers per replica and a bounded backend work queue. Duplicate simultaneous misses may generate the same result more than once; cache insertion must remain correct. Combining those requests into one shared computation is a possible later feature, not an implicit guarantee.

## 5. Ownership: how we prevent concurrency bugs

One scheduler thread owns the waiting queue, request states, replica states, timers, slot counters, routing statistics, and cache hints. Network threads post events to that thread. They never update those structures directly.

This is similar to one dispatcher keeping the official job board. Several people can report new jobs or completed work, but only the dispatcher edits the board. This prevents two threads from independently assigning the same request or releasing the same slot.

The scheduler must never perform image processing, wait for network I/O, or write blocking logs. Its job is to make short decisions. We will measure event-loop delay and queue-scan cost to see whether it becomes a bottleneck.

Admission limits must apply before posting a new request to the scheduler. Otherwise the queue could be bounded while an unlimited number of arrival events accumulates ahead of it. Admission will reserve a bounded request record and pending permit atomically. Completion and cancellation signals use separate reserved capacity tied to admitted requests; we must never drop cleanup events because arrivals filled an event queue. Repeated signals for the same request can be coalesced.

The scheduler processes lifecycle and health events, then dispatches until it has no eligible work or capacity. Request IDs and attempt IDs identify late events safely. A request object is reclaimed only after all gRPC operations that refer to it have completed.

## 6. Request lifecycle and deadlines

The normal scheduling lifecycle is:

```text
Received -> Admitted -> Queued -> Dispatched -> Upstream completed
                            \                         |
                             \-> Expired/canceled     v
                                              Client completion
```

Client completion and upstream cleanup are tracked separately. For example, a client can cancel an active call while the proxy is still waiting for the upstream cancellation to complete.

The core rules are:

- A queued request is removed at most once and dispatched at most once. There are no automatic retries.
- Reserving an upstream slot and removing the request from the queue happen in one scheduler turn.
- Each attempt owns one slot. A single terminal upstream event releases it exactly once, including attempts that fail during startup.
- A client cancellation requests upstream cancellation, but does not immediately release the slot. We wait for the local upstream RPC completion event.
- A queued request that expires or is canceled is never sent to a backend.
- The proxy initiates client completion at most once, and retains transport state until completion notifications permit cleanup.

Local RPC completion does not prove that remote CPU work has stopped. The backend will check cancellation before expensive stages and before starting queued work. OpenCV operations already running may finish before cancellation is observed. Backend worker limits keep that work bounded even when network calls have ended.

Every request has an effective deadline: the earlier of the caller's deadline and five seconds after proxy receipt. A caller that supplies no deadline gets a two-second default. Time spent waiting in the proxy consumes that same deadline; dispatch does not start a fresh timeout. The proxy explicitly passes the remaining deadline upstream. gRPC does not set a deadline by default; see its [deadline guide](https://grpc.io/docs/guides/deadlines/).

Internally, elapsed time and timers use a monotonic clock, which does not jump when the wall clock is corrected. The gRPC boundary converts the remaining duration into the API's required deadline representation.

## 7. Queueing and overload decisions

The proxy uses one shared waiting queue. A request receives its destination when dispatched, so it can use current health and capacity information. We avoid separate proxy queues per replica because those could trap work behind a slow server while another server is idle.

An **eligible** replica is healthy or recovering and permitted to receive traffic. An **available** replica is eligible and has a free slot. Having no available replica means we can queue; having no eligible replica means there is nowhere safe to send work.

The initial limits are:

| Setting | Default | Reason |
|---|---:|---|
| Pending requests | 256 | Absorb small bursts without unlimited waiting |
| Pending serialized request bytes | 1 MiB | Bound queued request payloads as well as their count |
| Live admitted request records | 272 | Bound lifetimes through transport cleanup: 256 pending plus 16 upstream slots |
| Upstream concurrency per replica | 4 | Start with a small, explicit capacity limit |
| Maximum queue residence | 100 ms | Stop overload turning into long queues |
| Default deadline | 2 seconds | Bound work when a caller omits a deadline |
| Maximum request lifetime | 5 seconds | Prevent unusually long calls retaining capacity |
| Serialized RPC request limit | 4 KiB | Requests contain metadata, not source images |
| Encoded response limit | 4 MiB | Bound individual result size |
| Backend cache payload limit | 64 MiB per replica | Keep the local demo's cache footprint modest |
| Backend cache entry limit | 10,000 per replica | Bound per-entry overhead |
| Backend pending work | 16 per replica | Bound internal work after cancellation or direct calls |
| Source image limits | 32 MiB file; 16 megapixels decoded | Bound normal image-processing inputs |

All limits are configurable. Configuration validation must recompute record limits when concurrency or replica count changes. Result buffers and transport cleanup consume memory too: record permits remain held through cleanup, and the implementation must budget simultaneous backend and client response copies. These limits bound application-owned state; gRPC buffers, allocator behavior, decoder overhead, and socket buffers still require measurement. We will not describe queue limits alone as a strict bound on process memory.

Admission and dispatch check the following conditions in order:

1. Invalid fields or oversized input: reject with `INVALID_ARGUMENT` or the transport's size-limit error.
2. Expired effective deadline: return `DEADLINE_EXCEEDED`.
3. No eligible replica: return `UNAVAILABLE` immediately. If health loss leaves queued work with no eligible replica, fail that work too.
4. Exhausted queue, byte, or request-record budget: return `RESOURCE_EXHAUSTED`.
5. Otherwise enqueue, then dispatch when eligible capacity is available.

If queue residence reaches 100 ms before the deadline, reject with `RESOURCE_EXHAUSTED`; if the deadline wins, use `DEADLINE_EXCEEDED`. A full queue rejects new arrivals rather than evicting accepted requests. Missing images return `NOT_FOUND` and do not count as replica failures.

The first policies use first-in, first-out ordering, or FIFO. They do not intentionally hold a request when a server has capacity. Predicted completion time is not used to reject admission: an imperfect estimator should not decide that a valid request is impossible. Actual deadlines and explicit limits govern rejection.

## 8. Replica health and recovery

A health probe asks whether a backend is ready to serve. We will use the standard gRPC health service with unary `Check` calls. See the [gRPC health-checking guide](https://grpc.io/docs/guides/health-checking/).

Each replica moves through `STARTING`, `HEALTHY`, `UNHEALTHY`, and `RECOVERING` states. Starting replicas receive probes but no user requests.

- Probe every second, with a 200 ms timeout and up to 10% timing jitter. Jitter spreads probes out instead of sending them all at once.
- Three consecutive failed probes make an established replica unhealthy. An explicit `NOT_SERVING` result makes it unhealthy immediately.
- Three consecutive user RPC results of `UNAVAILABLE` also make it unhealthy. Other user results reset that consecutive transport-failure counter.
- Client cancellations, deadline expirations, invalid inputs, and missing images do not trigger ejection. Slow responses affect routing estimates instead.
- Two consecutive successful probes move a starting or unhealthy replica into recovery.
- During recovery, allow one active user call initially, then raise the limit to two, three, and four at one-second intervals. Health failures abort recovery. The general rule scales to a configured concurrency limit.

Stopping new dispatches while a replica is unhealthy is a basic circuit breaker. Recovery gradually restores traffic rather than immediately sending a cold server a full workload. Existing attempts are allowed to complete or reach their own deadlines; health ejection does not manufacture extra capacity by releasing their slots early.

Cache hints for an ejected replica are cleared. A restart may have emptied its cache, and losing hints only costs performance. The proxy itself reports ready when it accepts requests and at least one replica is eligible.

## 9. Routing policies

Policies select a destination or request a bounded wait. The scheduler independently enforces deadlines, eligibility, queue limits, and slot ownership. This keeps a policy bug from bypassing safety rules. Policy selection happens at startup; benchmark runs restart the system between policies.

Pluggable policies are an established design; [Envoy's load-balancer documentation](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/load_balancing/load_balancers) describes several approaches. The specific policies and formulas below are project choices.

### Round robin

Cycle through eligible replicas with free slots. This provides an easy-to-understand reference policy. It gives turns fairly but does not learn that one replica is slower.

### Least in-flight: the first release default

Choose the eligible replica with the fewest active calls. Rotate ties so the first configured replica does not receive every cold-start request. If all slots are occupied, wait in FIFO order.

This is a useful first policy because it reacts to slow servers indirectly: their calls remain active longer, so they accumulate load. It requires no latency prediction.

### Latency-aware routing

Maintain an exponentially weighted moving average, or EWMA, of successful upstream call duration for each replica. Recent samples count more than older ones:

```text
new estimate = 0.2 × newest duration + 0.8 × previous estimate
score = estimated duration × (active calls + 1) / effective concurrency limit
```

Choose the available replica with the lowest score. The score is a ranking heuristic, not a precise promise of finish time. Failed calls do not count as fast successes. Start with a 50 ms duration estimate and use least-in-flight until every eligible replica has five successful samples. For every twentieth eligible dispatch, sample the least-recently-used available replica to avoid permanently trusting an old estimate. Recovery limits still apply.

Implementation decision: least-in-flight remains the general default. EWMA is a selectable alternative because request-cost differences and cache effects can bias measured durations. The final implementation provides all five policies and reports their trade-offs rather than assuming EWMA is universally preferable.

This policy dispatches whenever possible; it does not wait for a busy replica's predicted completion. Its measurements include cache effects, so it can favor a server that happened to get cheap requests. The benchmark must expose that limitation rather than assume EWMA is always better.

### Fixed affinity: a comparison policy

Give each key a home through rendezvous hashing: compute a stable score for each key/replica-ID pair and choose the highest. Use a specified stable hash implementation with test vectors, not implementation-dependent `std::hash` output.

Wait for the home's slot even if other replicas are idle. If the home is unhealthy, use the highest-ranked eligible replica instead. Keep global queue and deadline limits. Scan past requests whose homes are busy so unrelated keys can progress. This policy intentionally exposes how strict affinity can bottleneck a hot key.

### Adaptive cache affinity: the advanced policy

Keep a bounded directory of which replicas recently confirmed caching each key. A directory entry is a hint: the backend may have evicted the result since the proxy last heard about it.

Use a maximum of 10,000 keys, at most four locations per key, least-recently-used replacement, and a 30-second hint lifetime. A hit or confirmed insertion refreshes a location. A miss removes the old location and adds it again only if insertion succeeds. Unknown locations are treated as misses, even though a hit is possible.

Track possible cache fills separately from confirmed locations. A cold dispatch reserves a fill record before sending upstream. Clear that record when the attempt terminates; promote it to a hint only after a successful response confirms caching. A canceled or failed attempt never creates a confirmed hint. A reply can be ignored safely if its replica was ejected in the meantime.

Estimate each candidate's finish time as time until a slot is available plus estimated processing duration. Keep separate per-replica EWMAs for hits and generation, seeded at 2 ms and 50 ms. Initially these are deliberately simple estimates; record their errors.

For a full replica, predict its next free slot from the minimum remaining duration of its active attempts. Remaining duration is `max(1 ms, expected duration - elapsed duration)`. This is an approximation, especially when calls interfere with each other. For recovery, a slot opens only after enough calls complete to fall below the current effective limit; use the corresponding ordered completion estimate.

For a pending fill, estimate when a copy will be ready and when the destination will have a slot for a follower. A follower cannot use that copy before both conditions hold. Waiting followers do not share a response; each still performs its own RPC.

Hold a request for a busy candidate only if it is predicted to beat the best available destination by at least 1 ms. Total affinity waiting is capped at 5 ms from enqueue, never extended by another timer, and must fit inside the remaining deadline. If no replica has capacity, the ordinary queue limit still applies. When affinity waiting expires, choose the best available destination without further intentional delay. Use the hash home to break cold-key ties.

Scan the bounded queue, oldest first (at most 256 requests with the default configuration). A request held for affinity can be bypassed, but after its 5 ms budget expires, younger requests cannot overtake it when capacity is available. This bounds intentional affinity delay; it does not guarantee service during sustained overload. The 100 ms queue limit still bounds residence.

For example, waiting 2 ms for a cached result can beat 40 ms of generation elsewhere. Waiting 30 ms for a heavily backed-up cache may lose to generating elsewhere. That second generation creates another cached copy, allowing future hot-key traffic to spread across replicas. Actual measurements will determine when this trade-off helps.

## 10. Module boundaries

The proposed repository layout is:

```text
proto/                    public and internal RPC definitions
src/proxy/transport/      gRPC server/client operations and lifetimes
src/proxy/scheduler/      request states, queue, slots, timers
src/proxy/policies/       destination-selection algorithms
src/proxy/health/         probes and replica state transitions
src/proxy/cache_hints/    bounded location directory and active fills
src/backend/              validation, image processing, cache, worker pool
src/common/               config, key encoding, clock interfaces, metrics
tools/replay/             scheduled workload client and trace generation
tests/unit/               fake-clock scheduler and policy tests
tests/integration/        actual proxy/backend RPC tests
bench/                    traces, runner, analysis, recorded results
deploy/                   Dockerfiles, Compose, example configuration
docs/                     operational instructions and measured findings
```

The scheduler consumes plain data and a clock interface, with no dependency on live gRPC channels. It emits actions such as start attempt, request cancellation, or finish client. A transport adapter executes them and reports completions. Tests can therefore advance a fake clock instantly and control completion order exactly.

Configuration uses one validated startup file with explicit units. Unknown fields, duplicate replica IDs, impossible limits, and invalid addresses fail startup with a clear message. No live configuration reload is planned.

## 11. Observability and shutdown

The proxy exposes a localhost metrics endpoint in Prometheus text format. Logs are structured and record state transitions, rejection reasons, and sampled dispatch decisions. Logging uses a bounded buffer; dropped log records increment a counter. Raw image IDs are excluded from metric labels to avoid creating an unbounded number of time series.

We will measure queue depth and residence, active attempts per replica, end-to-end client latency, upstream latency, successes, errors, rejections by reason, cancellations, deadline expirations, health changes, cache hits, stale hints, generations, overlapping fills, affinity wait, prediction error, and scheduler-loop delay. A sampled decision log explains why a request was sent or held.

On shutdown, the proxy becomes unready, stops accepting new work, and completes queued requests with `UNAVAILABLE`. It allows active attempts five seconds to drain, then requests cancellation. It continues processing completion events before releasing objects and shutting down completion queues. A ten-second overall process deadline is the final escape hatch; exiting at that deadline is a forced shutdown, not a successful graceful drain.

## 12. Implementation milestones and passing conditions

### Milestone 1: a working backend and proxy

Define the protocol, corpus manifest, validation, backend cache, image-processing workers, and asynchronous proxy transport. Include delay and failure injection behind test-only configuration.

Pass when direct and proxied calls produce identical bytes in the same build, repeated direct calls hit the cache, malformed inputs fail predictably, and canceled or expired calls complete without leaking transport objects. Byte identity across different OpenCV versions is not promised.

### Milestone 2: reliable balancing core

Implement bounded admission, the scheduler, FIFO, least-in-flight routing, deadlines, cancellation, metrics, and shutdown.

Pass fake-clock tests for queue overflow, exact deadline boundaries, arrival/completion/cancellation races, attempt startup failure, late events, and shutdown. Assert slot limits and dispatch uniqueness after every simulated event. Integration tests must show that healthy replicas keep draining work while a slow replica remains full.

### Milestone 3: failure and recovery — first release complete

Add probes, passive transport-failure detection, ejection, readiness, and gradual recovery.

Pass when a terminated replica receives no new dispatches after ejection, remaining replicas continue serving, all-unhealthy state fails promptly, and recovery follows the configured concurrency ramp. Include flapping health and late results from an ejected replica.

### Milestone 4: routing comparison

Add round robin and EWMA policies through the same policy interface. Build the replay runner and establish baseline results before adding affinity.

Pass when a controlled slowdown changes EWMA routing, exploration samples a recovered fast replica, and repeated runs provide throughput/latency comparisons with identical capacities and limits. A policy need not win every workload to be implemented correctly.

### Milestone 5: cache-aware routing

Add stable key hashing, fixed affinity, bounded hints, fill tracking, and adaptive waiting.

Pass fake-clock tests where waiting wins, generating elsewhere wins, and two confirmed cache locations share later traffic. Cover stale hints after eviction, fill failure, cancellation, multiple simultaneous arrivals, inaccurate predictions, recovery, hint eviction, and affinity-budget expiry. Demonstrate that waiting never extends deadlines or bypasses slot limits.

### Milestone 6: reproducible final evaluation

Provide one startup command and one benchmark command, with dependency versions pinned in the build environment. The implemented commands are `docker compose -f deploy/compose.yaml up --build -d` and `./bench/run.sh`. The locally verified alternative startup command is `bash tools/dev.sh demo`; Docker runtime verification requires daemon access unavailable on this development account.

Pass when a fresh checkout can reproduce the experiment, save raw results, generate charts, and explain both improvements and regressions. Document host hardware, software versions, resource limits, trace seed, configuration, and exact commands.

## 13. Benchmark design

Use a replay client that schedules arrivals independently of responses. If the system slows down, the generator must continue offering the intended load rather than waiting for each response. Otherwise the test would quietly reduce pressure exactly when we need to observe overload. Record actual send times, missed arrivals, and client capacity failures; invalidate runs when the generator cannot maintain the schedule.

Compare all five policies with identical resource limits, corpus, cache sizes, deadlines, and queue limits. Measure direct backend calls as an overhead reference, while recognizing that one direct backend is not equivalent to a four-replica system. Also use a deterministic delay backend to separate scheduler behavior from image decoding and host filesystem caching.

| Workload | What it tests |
|---|---|
| Uniform keys and costs | Basic distribution and proxy overhead |
| Repeated keys with a broad working set | Benefits and limitations of local caches |
| One hot-key burst | Home saturation and additional cached copies |
| Mixed thumbnail sizes | Sensitivity to unequal request cost |
| One replica slowed, then restored | Adaptation and stale latency estimates |
| Replica termination and restart | Ejection, continued service, recovery |
| Offered load above capacity | Bounded queues, rejection, useful throughput |
| Cancellation and short-deadline bursts | Cleanup correctness and wasted backend work |
| Small caches causing eviction | Stale-hint repair |

Use a 30-second warm-up and 60-second measured interval for steady workloads, repeated five times with fixed recorded seeds and alternating policy order. Burst and fault traces have explicit event times and repeat the same schedule. Reset caches between cold runs or apply exactly the same warm-up. Keep host file-cache effects visible as a limitation of local testing.

First measure saturation for the least-in-flight baseline, then test common offered rates around 25%, 50%, 75%, 100%, and 125% of that reference capacity. Report the actual offered rate and deadline distribution for every result. Do not normalize each policy to its own capacity when making the main comparison.

Report successful goodput, successful-call p50/p95/p99 latency, failure and rejection counts, deadline-miss rate, queue wait, upstream duration, generations per key, cache-hit rate, replica utilization, CPU, memory, and scheduler delay. Plot hot-key traffic over time with the appearance of the second cached copy. Latency percentiles for successes always sit beside success rates: quick rejection must not masquerade as better service.

Correctness is mandatory: no duplicated dispatch, negative counters, exceeded slot limits, unbounded application queues, or unresolved lifecycle leaks. Run scheduler tests under AddressSanitizer/UndefinedBehaviorSanitizer and a separate ThreadSanitizer build where supported. For overload soak tests, sample memory after warm-up for at least ten minutes and investigate continued growth rather than interpreting allocator high-water marks as leaks automatically.

Performance goals are initially diagnostic: keep proxy processing overhead below 1 ms at p99 in a low-load, same-host delay-backend test, and retain at least 90% of least-in-flight goodput on uniform traffic after adding adaptive affinity. These are engineering targets to investigate, not promises or reasons to hide an unfavorable result. Cache affinity must show a repeatable benefit on at least one intended workload to justify enabling it there; it remains optional if its costs dominate.

## 14. Decisions intentionally left to measurement

The architecture, release scope, ownership rules, failure semantics, and initial defaults are decided. Implementation can start without another planning round.

What remains empirical is the best concurrency limit for the host, useful cache size for the corpus, accuracy of finish estimates, affinity wait duration, and which policy suits each workload. We will change these through recorded experiments, one mechanism at a time.

The completed project should explain where its time goes, why it chooses a replica, what happens when capacity runs out, and which trade-offs each routing policy makes. Those explanations, backed by tests and reproducible results, are part of the deliverable alongside the C++ code.

## References

- [gRPC deadlines](https://grpc.io/docs/guides/deadlines/): deadline behavior and propagation.
- [gRPC cancellation](https://grpc.io/docs/guides/cancellation/): cancellation signals and application responsibility for stopping work.
- [gRPC health checking](https://grpc.io/docs/guides/health-checking/): the standard health service.
- [Envoy load-balancing policies](https://www.envoyproxy.io/docs/envoy/latest/intro/arch_overview/upstream/load_balancing/load_balancers): reference examples of policy-based load balancing.

These references support platform concepts. The limits, formulas, milestones, and release choices in this document are decisions for this project.
