#!/usr/bin/env bash
set -euo pipefail
project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
benchmark_build_dir="${RPC_BUILD_DIR:-build-release}"
arguments=("$@")
for ((argument_index=0; argument_index<${#arguments[@]}; ++argument_index)); do
  case "${arguments[argument_index]}" in
    --build-dir)
      if ((argument_index + 1 >= ${#arguments[@]})); then printf '%s\n' '--build-dir needs a value' >&2; exit 2; fi
      benchmark_build_dir="${arguments[argument_index+1]}" ;;
    --build-dir=*) benchmark_build_dir="${arguments[argument_index]#--build-dir=}" ;;
  esac
done
RPC_BUILD_DIR="$benchmark_build_dir" bash "$project_root/tools/dev.sh" build -DCMAKE_BUILD_TYPE=Release >&2
exec python3 "$project_root/bench/run.py" --build-dir "$benchmark_build_dir" "$@"

