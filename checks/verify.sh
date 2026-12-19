#!/usr/bin/env bash
# 从任意目录检查库、所有测试、独立消费者和示例。Linux 可选 IPC 对照。
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ $# -gt 1 || ( $# == 1 && ${1:-} != --ipc ) ]]; then
  echo "usage: bash checks/verify.sh [--ipc]" >&2
  exit 2
fi

# 精确发布标签应与发布时的清单一致。未打标签的开发版本不受影响。
if git ls-files --error-unmatch mcpp.toml >/dev/null 2>&1 && git diff --quiet HEAD -- mcpp.toml; then
  tag="$(git describe --tags --exact-match --match 'v[0-9]*.[0-9]*.[0-9]*' 2>/dev/null || true)"
  if [[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    version="$(python3 -c 'import tomllib; print(tomllib.load(open("mcpp.toml","rb"))["package"]["version"])')"
    [[ "v$version" == "$tag" ]] || { echo "mcpp.toml version $version differs from $tag" >&2; exit 1; }
  fi
fi

mcpp build --strict
mcpp test --strict
(cd checks/consumer && mcpp run salias_consumer)
bash checks/cxx20_abi_link.sh
bash checks/package.sh
bash example/example_smoke.sh
bench_bin="$(python3 tools/mcpp/bin_dir.py . --strict --features benchmarks)"
python3 checks/benchmark_stress.py "$bench_bin"

if [[ ${1:-} == --ipc ]]; then
  ipc_bin="$(python3 tools/mcpp/bin_dir.py . --strict --features ipc)"
  python3 checks/benchmark_cli.py "$ipc_bin"
  SALIAS_PAGES=normal WARMUP_ROUNDS=0 ROUNDS=1 MPSC_MESSAGES=10000 MPSC_PRODUCERS=2 \
    MPSC_CONSUMERS=2 HYBRID_CONSUMERS=2 LATENCY_SAMPLE_RATE=64 SALIAS_PUBLICATION_WINDOW=8192 \
    SALIAS_PROFILE=low-latency SALIAS_PUBLISH=callback bash tools/aeron_compare/run_release_compare.sh
  CAPACITIES=1048576 WARMUPS=0 ROUNDS=1 MESSAGES=10000 OUTPUT="$PWD/target/final-smoke.log" \
    bash tools/final_bench/run_final_benchmark.sh
fi
