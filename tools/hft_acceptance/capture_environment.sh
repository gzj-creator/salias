#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
printf '%s\n' '--- timestamp ---'
date --iso-8601=seconds
printf '%s\n' '--- revision and dirty paths ---'
git rev-parse HEAD
git status --short
printf '%s\n' '--- host ---'
uname -a
cat /etc/os-release
lscpu
printf '%s\n' '--- clocksource ---'
cat /sys/devices/system/clocksource/clocksource0/current_clocksource
printf '%s\n' '--- affinity / memory / disk ---'
taskset -pc $$
free -h
df -h /dev/shm .
printf '%s\n' '--- mcpp and release build ---'
mcpp --version
bin=$(python3 tools/mcpp/bin_dir.py . --strict --features ipc)
cat "$bin/../compile_commands.json"
printf '%s\n' '--- binary and source hashes ---'
sha256sum "$bin"/{salias_hft_acceptance,libsalias.a} tools/hft_acceptance/{acceptance.cpp,run_matrix.sh} build.mcpp mcpp.toml
printf '%s\n' '--- background process snapshot (not an idle-host assertion) ---'
ps -eo pid,comm,pcpu,args --sort=-pcpu | head -20 || true
printf '%s\n' '--- /proc/stat baseline ---'
cat /proc/stat
