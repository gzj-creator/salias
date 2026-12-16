#!/usr/bin/env bash
# 在资源限制外构建两个 mcpp 包。进入隔离进程组后只运行测量。
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
if [[ ${1:-} == "--help" ]]; then
  python3 tools/aeron_compare/run_topology_suite.py --help
  exit
fi
salias=$(python3 tools/mcpp/bin_dir.py . --strict --features ipc)
aeron=$(python3 tools/mcpp/bin_dir.py tools/aeron_compare/aeron --strict)
exec systemd-run --user --scope --quiet -p MemoryMax=704M -p MemorySwapMax=0 \
  env SALIAS_RESOURCE_CAPPED=1 taskset -c "${CPUS:-0-4}" \
  python3 -u tools/aeron_compare/run_topology_suite.py \
    --salias-client "$salias/salias_ipc_compare" \
    --fast-throughput-client "$salias/salias_fast_ring_compare" \
    --fast-latency-client "$salias/salias_fast_ring_latency" \
    --aeron-client "$aeron/aeron_ipc_compare" --aeron-driver "$aeron/aeronmd" \
    --require-dedicated-driver --verify full "$@"
