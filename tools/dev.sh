#!/usr/bin/env bash
set -euo pipefail
project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"
build_dir="${RPC_BUILD_DIR:-build}"
if [[ "$build_dir" != /* ]]; then build_dir="$project_root/$build_dir"; fi
cmake_args=()
if [[ -d "$project_root/.deps/root/usr" ]]; then
  dependency_prefix="$project_root/.deps/root/usr"
  export LD_LIBRARY_PATH="$dependency_prefix/lib:$dependency_prefix/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  cmake_args+=("-DCMAKE_PREFIX_PATH=$dependency_prefix" "-DProtobuf_PROTOC_EXECUTABLE=$dependency_prefix/bin/protoc")
fi
# A Python/Conda environment can otherwise select incompatible protoc and C++ libraries.
if [[ -n "${CONDA_PREFIX:-}" ]]; then cmake_args+=("-DCMAKE_IGNORE_PREFIX_PATH=$CONDA_PREFIX"); fi
action="${1:-build}"
if [[ $# -gt 0 ]]; then shift; fi
case "$action" in
  build)
    cmake -S . -B "$build_dir" -G Ninja -DCMAKE_BUILD_TYPE=Debug "${cmake_args[@]}" "$@"
    cmake --build "$build_dir" --parallel "${RPC_BUILD_JOBS:-2}"
    ;;
  test) ctest --test-dir "$build_dir" --output-on-failure "$@" ;;
  demo) exec /usr/bin/python3 tools/run_local.py --build-dir "$build_dir" "$@" ;;
  client) exec "$build_dir/thumbnail_client" "$@" ;;
  backend|proxy) exec "$build_dir/thumbnail_$action" "$@" ;;
  *) printf 'usage: bash tools/dev.sh {build|test|demo|client|backend|proxy} [arguments]\n' >&2; exit 2 ;;
esac

