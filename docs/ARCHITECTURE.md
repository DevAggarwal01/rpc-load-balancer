# How the implementation works

The load balancer is a dispatcher. Clients ask for thumbnails, replicas do the work, and the proxy chooses a destination. A replica can process every valid image request, but it only caches results it has generated or served before.

## Request path

1. The proxy receives one request through gRPC and validates its fields. It supplies a deadline if the caller omitted one, and caps total lifetime.
2. A bounded transport-record budget prevents accepted requests and unfinished responses from accumulating without limit. The scheduler separately limits the waiting queue by count and bytes.
3. The scheduler places the call in its shared queue. Its routing policy sees current replica health, free slots, performance estimates, and cache evidence.
4. Dispatch reserves one replica slot and removes the call from the queue in the same scheduler turn. The proxy sends one upstream attempt over a reused channel.
5. The backend checks its local cache. A hit returns encoded bytes; a miss runs bounded image-processing work and may insert the result into its cache.
6. The proxy records the outcome, repairs cache hints, releases the slot once, and completes the client response. Transport objects remain alive until all associated completion events have arrived.

The state machine is in `src/proxy/scheduler/`. It takes explicit monotonic timestamps and produces actions, so tests can advance time without waiting for a network or real clock. `src/proxy/transport/` translates those actions into gRPC operations. One completion-queue thread owns both structures; there is no second unbounded inbox of arrivals.

When every slot is occupied, the scheduler skips destination prediction. No policy can dispatch in that state, so repeatedly scanning queued calls would spend CPU without making progress. Timers still expire calls and advance health recovery. An early overload diagnostic exposed this cost, and the capacity guard was added before the optimized evaluation.

Hash rankings are computed once at admission for affinity policies. Fixed affinity only checks its ranked healthy home and available capacity; it does not run finish-time prediction. Adaptive affinity computes a replica's slot-release estimate once per scheduler turn and reuses it until dispatch changes that replica's active set. These choices prevent queue scans from turning into repeated quadratic prediction work under a hot-key burst.

## What each policy chooses

| Policy | Decision | Main trade-off |
|---|---|---|
| `round_robin` | Rotate among eligible replicas with free slots | Simple distribution, without learning response speed |
| `least_in_flight` | Choose the available replica with the fewest active calls | Simple general default; active count is an imperfect cost estimate |
| `ewma` | Rank measured duration times load divided by effective concurrency | Learns slow replicas, but different request costs can bias measurements |
| `fixed_affinity` | Choose the highest-ranked healthy hash home and wait for its capacity | Reuses local cache, but can bottleneck a hot key |
| `adaptive_affinity` | Compare available generation/hit costs with predicted future cached service | Trades short waits and extra copies against latency and recomputation |

Hashing is stable across runs and configuration order. Rendezvous hashing assigns a score to a key and replica ID; the highest score wins. The implementation specifies FNV-1a bytes, key-length framing, and an avalanche step rather than using C++'s implementation-dependent `std::hash`. Fixed affinity uses the next eligible score after failure.

Least-in-flight remains the shipped default because it provides predictable behavior without relying on a request-cost model. This is an explicit refinement of the original plan's proposed EWMA default. Both measured latency and cache affinity remain selectable; a complex estimator is not automatically the best choice for equal replicas or uniformly warm caches.

## A cache hint is different from a fill

A **confirmed hint** says a replica recently reported a hit or successful insertion. The bounded directory stores at most 10,000 keys by default, expires locations after 30 seconds, and evicts the least recently used key when full. Backend eviction can make a hint stale before that time. A later miss removes it; only confirmed insertion adds it back.

An **in-progress fill** says an active attempt is expected to generate a copy. It is only a prediction. Fill records are reserved before sending upstream, so simultaneous arrivals see each other's decisions. Cold ties prefer replicas without an existing fill for the same key, allowing additional locations to warm. Once every location is filling, further duplicate computation can still be necessary when the wait budget is too short. The project does not merge followers into one RPC.

Cancellation, failure, and unhealthy transitions clear fill predictions. A canceled attempt cannot later add a confirmed hint even if a successful response arrives during cleanup. Each replica also has a generation counter: an attempt dispatched before ejection cannot repopulate cache hints after recovery. This prevents delayed network events from pretending that a restarted process still has an old cache.

## Bounded adaptive waiting

For a cached busy replica, predicted completion is time to an available slot plus estimated hit duration. For an ongoing fill, the follower must wait until both the fill and a slot are ready. For an available replica with no hint, the immediate estimate is generation duration.

The scheduler intentionally waits only when the predicted advantage exceeds the configured margin, waiting fits inside the remaining affinity budget, and predicted service fits inside the caller's deadline. The default affinity window ends five milliseconds after enqueue. It never slides forward after another timer. After that window, the oldest request takes the best available destination without more intentional affinity delay.

Requests held for affinity can be bypassed by younger runnable requests. An older adaptive request whose budget has expired gets capacity before younger calls. Fixed affinity deliberately allows unrelated homes to bypass a busy home. All policies retain the same global queue-residence deadline and admission limits.

The estimates use seeded EWMAs for hit and generation durations. For a full replica, the scheduler orders remaining-time estimates and chooses the completion needed to get below the effective concurrency limit. This handles recovery while old attempts still hold slots. Prediction error, stale hints, overlapping fills, and affinity waits are observable; estimates do not decide whether a response is correct.

## Cancellation, worker handoff, and shutdown

Ending the client response and cleaning up an upstream attempt are separate events. Cancellation requests upstream cancellation but leaves the slot occupied until the local upstream completion arrives. A local network completion still does not prove that remote CPU work stopped.

Backend workers check cancellation between stages. They generate a result, publish it under a mutex, and notify the backend completion queue with a gRPC alarm. The completion-queue thread starts the response operation. Keeping response initiation and finalization on that owner thread gives an explicit synchronization boundary and avoids spreading RPC lifetime management across image-processing workers.

Shutdown stops admission and fails queued work, then gives active requests up to five seconds to drain. Workers and request records are drained before completion queues are shut down, so a late result cannot try to start a response on an already-closed queue. Executable-level watchdogs enforce a ten-second outer bound and exit with status 124 if graceful cleanup cannot complete. That status is a forced stop, not a successful graceful drain.

The backend's image decoder can finish a currently executing operation before observing cancellation. Four workers and a bounded work queue keep that computation limited. The proxy, cache directory, pending fills, logging buffers, and transport records also have explicit bounds. gRPC's own buffers, allocators, and kernel sockets still need resource measurement; application queue limits alone do not prove a strict bound on total process memory.

## Limits of this project

One proxy remains a single point of failure. Static membership, unary RPCs, a trusted image corpus, and a private local network keep the experiment understandable. Automatic retries, hedging, tenant fairness, dynamic discovery, multiple proxies, authentication, and TLS remain deliberately outside the agreed scope. Completing the six milestones does not imply these additional systems have been built.

