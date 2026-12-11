# RPC load balancer

A C++20 gRPC proxy that distributes thumbnail work across independent backend replicas. The [project plan](PROJECT_PLAN.md) explains the architecture and distributed-systems concepts. All six milestone feature sets are implemented, including cache affinity and a reproducible evaluation runner. Verification limits are recorded in [implementation status](docs/IMPLEMENTATION_STATUS.md).

## What works

- Asynchronous proxy and backend servers, with reused upstream channels.
- One scheduler owning request state, a shared bounded FIFO queue, and per-replica concurrency slots.
- Five routing policies: least-in-flight, round robin, EWMA latency, fixed hash affinity, and adaptive cache affinity.
- Deadline propagation, default timeouts, queued expiry, cancellation, and slot cleanup.
- Standard gRPC health probes, passive transport-failure detection, and gradual recovery.
- A bounded backend worker queue, manifest-based image lookup, OpenCV resizing, and local byte-limited LRU caches.
- Prometheus metrics, bounded sampled proxy event logs, and a client that replays timed arrivals independently of responses.
- Deterministic scheduler tests and live gRPC integration tests.
- Bounded cache-location hints, in-progress fill tracking, stable hashing, stale-hint repair, and deadline-limited affinity waits.
- Timed slowdown/recovery and process restart scenarios, cache eviction, overload, cancellations, and short deadlines.
- Benchmark reports, standalone charts, resource sampling, source/binary snapshots, and a ten-minute overload soak runner.

Least-in-flight is the general default. Adaptive affinity is available when avoiding repeated generation is worth a small bounded wait. The project does not assume a more complex policy will win every workload. See the [architecture guide](docs/ARCHITECTURE.md) for how requests, cache hints, fills, and failure recovery fit together.

## Build and test on Ubuntu 24.04

Install the development dependencies, if you have sudo access:

```bash
sudo apt-get install -y g++ cmake ninja-build pkg-config \
  libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc \
  libopencv-core-dev libopencv-imgproc-dev libopencv-imgcodecs-dev \
  nlohmann-json3-dev prometheus-cpp-dev libgtest-dev python3
bash tools/dev.sh build
bash tools/dev.sh test
```

If you do not have sudo, the optional bootstrap extracts Ubuntu packages into `.deps/` without installing them system-wide:

```bash
/usr/bin/python3 tools/bootstrap_local.py
bash tools/dev.sh build
bash tools/dev.sh test
```

That bootstrap uses the configured Ubuntu package repositories and an existing compiler/CMake/Ninja installation. It is intended for Ubuntu 24.04 on x86-64. It writes a package-version record to `.deps/package-versions.txt`. The development wrapper automatically uses this local dependency prefix and avoids selecting Conda's incompatible Protocol Buffers tools.

The scheduler can also be built without gRPC or OpenCV:

```bash
cmake -S . -B build-core -G Ninja -DRPC_BUILD_SERVICES=OFF
cmake --build build-core
ctest --test-dir build-core --output-on-failure
```

## Run the local demo

```bash
bash tools/dev.sh demo
```

This generates a small deterministic image corpus and starts one proxy and four backends. The proxy listens at `127.0.0.1:50051`; metrics are at `http://127.0.0.1:9090/metrics`. The runner prints its log/configuration directory under `results/`. Ctrl+C stops all processes it started.

From another terminal:

```bash
bash tools/dev.sh client --image demo --width 128 --height 128 --output results/thumbnail.png
curl http://127.0.0.1:9090/metrics
```

To start, check, and stop the entire stack automatically, using available ports:

```bash
bash tools/dev.sh demo --smoke --port 0 --metrics-port 0
```

Choose another policy with `bash tools/dev.sh demo --policy adaptive_affinity` (or `ewma`, `round_robin`, or `fixed_affinity`). To run services individually with local dependencies loaded, use `bash tools/dev.sh backend CONFIG.json` or `bash tools/dev.sh proxy CONFIG.json`. The local runner saves working configuration examples. Files under `deploy/` use Compose service names and container paths.

## Replay a workload and compare policies

A trace is a JSON object per line, ordered by arrival time:

```json
{"at_ms":0,"image_id":"demo","image_version":"1","width":128,"height":128,"format":"png","timeout_ms":2000}
{"at_ms":5,"image_id":"image-1","width":64,"height":64,"timeout_ms":500}
```

Use `bash tools/dev.sh client --trace path/to/trace.jsonl`. The client writes one JSON result per request to stdout. Results include scheduled and actual send times, latency, status, payload size, selected replica, cache outcome, queue wait, and affinity wait. Trace entries can request cancellation with `cancel_after_ms`. Failed requests remain in the result file; the client exits nonzero when requests fail or client capacity is exceeded. Direct backend calls use `--backend --address HOST:PORT`.

The benchmark command builds an optimized Release configuration, starts fresh clusters, applies identical warm-up traces, and compares all five policies. Install chart dependencies into your Python environment first if Matplotlib is not already available (`python3 -m pip install -r bench/requirements-lock.txt` in a virtual environment):

```bash
bash bench/run.sh
bash bench/run.sh --profile full --rate 300
bash bench/run.sh --duration 15 --warmup 1 --repeats 2 --workloads failure eviction overload cancellation deadlines
bash bench/run.sh --profile full --calibrate --sweep
```

It saves raw results, configurations, logs, timed fault events, metrics, process CPU/RSS samples, source and binary snapshots, `summary.json`, `REPORT.md`, and labeled PNG/SVG charts under `results/`. Successful latency percentiles are paired with success rates. Goodput includes final response drain time. Runs with capacity misses or p99 send lag above 5 ms are flagged and excluded from policy conclusions. The full profile uses 30 seconds of warm-up, 60 seconds of measurement, and five repeats; the complete matrix can take hours. See [benchmarking](docs/BENCHMARKING.md) for workload definitions, limits, and interpretation.

The overload memory soak uses a separate warm-up followed by ten minutes of measurement:

```bash
RPC_BUILD_DIR=build-release bash tools/dev.sh build -DCMAKE_BUILD_TYPE=Release
python3 bench/soak.py --build-dir build-release
```

## Docker Compose

```bash
docker compose -f deploy/compose.yaml up --build -d
docker compose -f deploy/compose.yaml logs -f proxy
docker compose -f deploy/compose.yaml down
```

The Dockerfile builds the same source and generates the demo corpus. Containers use a read-only filesystem, a non-root user, and explicit resource limits. Only the proxy's RPC and metrics ports are published, bound to localhost. Backend startup order does not establish readiness; the proxy probes them before routing traffic.

The base image digest, an immutable Ubuntu package snapshot, and the certificate bootstrap checksum are pinned; see [reproducibility](deploy/REPRODUCIBILITY.md). Docker daemon access is required. Compose configuration was validated, but image execution could not be verified here because this account cannot access the Docker socket.

## Memory and thread checks

```bash
RPC_BUILD_DIR=build-asan bash tools/dev.sh build -DRPC_SANITIZER=address
RPC_BUILD_DIR=build-asan bash tools/dev.sh test
RPC_BUILD_DIR=build-clang-tsan bash tools/dev.sh build -DRPC_SANITIZER=thread -DCMAKE_CXX_COMPILER=clang++
RPC_BUILD_DIR=build-clang-tsan bash tools/dev.sh test -R '^(scheduler|cache|benchmark_analysis)$'
```

AddressSanitizer also enables UndefinedBehaviorSanitizer. The isolated scheduler and cache tests run under Clang ThreadSanitizer without compatibility flags. For application-level service checks with the current prebuilt libraries, use:

```bash
RPC_BUILD_DIR=build-clang-tsan \
TSAN_OPTIONS=ignore_noninstrumented_modules=1:detect_deadlocks=0 \
bash tools/dev.sh test
```

Those flags ignore uninstrumented third-party modules and disable lock-order checking; they do not establish race or deadlock freedom inside those dependencies. Full dependency checking requires rebuilding the libraries with instrumentation. GCC's older thread-sanitizer runtime also encounters a host memory-mapping incompatibility here. Detailed verification scope is in the implementation status document.

This is a local learning project with one proxy and no TLS or authentication. It should not be exposed publicly.

