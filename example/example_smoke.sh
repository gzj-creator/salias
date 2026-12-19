#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$(python3 "$ROOT_DIR/tools/mcpp/bin_dir.py" . --features examples)"
MPSC_SUBSCRIBER="$BIN/salias_example_simple_fifo_mpsc_subscriber"
MPSC_PUBLISHER="$BIN/salias_example_simple_fifo_mpsc_publisher"
for name in simple_fifo_mpsc simple_ordered_mpsc simple_fifo_mpmc simple_ordered_mpmc \
            simple_latest_mpmc concurrency_spsc concurrency_mpsc concurrency_spmc concurrency_mpmc \
            udp_spsc both_local_and_remote; do
  "$BIN/salias_example_$name"
done

TMP_DIR="$(mktemp -d)"
PIDS=()

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    kill "${pid}" 2>/dev/null || true
  done
  for pid in "${PIDS[@]:-}"; do
    wait "${pid}" 2>/dev/null || true
  done
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

wait_for_log() {
  local file="$1"
  local pattern="$2"
  local pid="$3"
  for _ in $(seq 1 500); do
    if grep -q "${pattern}" "${file}" 2>/dev/null; then
      return 0
    fi
    if ! kill -0 "${pid}" 2>/dev/null; then
      cat "${file}" >&2 || true
      return 1
    fi
    sleep 0.01
  done
  cat "${file}" >&2 || true
  return 1
}

run_mpsc() {
  local profile="$1" expected_window="$2"
  local name="salias-example-mpsc-$$-${profile}"
  local log="${TMP_DIR}/mpsc-${profile}.log"
  local args=(--name "${name}" --count 37)
  "${MPSC_SUBSCRIBER}" "${args[@]}" --profile "$profile" >"${log}" 2>&1 &
  local sub_pid=$!
  PIDS+=("${sub_pid}")
  wait_for_log "${log}" "ready" "${sub_pid}"
  "${MPSC_PUBLISHER}" "${args[@]}" --message mpsc-smoke | grep "window=${expected_window}$"
  wait "${sub_pid}"
  PIDS=()
  grep -q "window=${expected_window}$" "${log}"
  grep -q 'received\[37\]: mpsc-smoke #36$' "${log}"
}

run_mpsc low-latency 262144
run_mpsc throughput 1048576
