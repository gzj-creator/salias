#!/usr/bin/env bash
# 为同一版验收程序生成独立的 Release 二进制和输入校验和。
set -euo pipefail
cd "$(dirname "$0")/../.."
if (( $# != 2 )); then
  printf 'usage: bash %s SOURCE_ROOT OUTPUT_DIRECTORY\n' "$0" >&2
  exit 2
fi
source=$(realpath "$1")
output=$(realpath -m "$2")
[[ -f "$source/mcpp.toml" && ! -e "$output" ]] || exit 2
cmp tools/hft_acceptance/acceptance.cpp "$source/tools/hft_acceptance/acceptance.cpp" || {
  echo "The two revisions must use an identical acceptance.cpp" >&2
  exit 2
}
bin=$(python3 tools/mcpp/bin_dir.py "$source" --strict --features ipc)
mkdir -p "$output"
cp "$bin/salias_hft_acceptance" "$output/acceptance"
cp tools/hft_acceptance/acceptance.cpp "$output/"
cp "$bin/../compile_commands.json" "$output/"
mcpp --version >"$output/compiler.txt"
sha256sum "$output"/{acceptance,acceptance.cpp,compile_commands.json} "$bin/libsalias.a" \
  "$source"/{build.mcpp,mcpp.toml,src/core/channel/shared_hybrid_mpsc.hpp} >"$output/sha256.txt"
"$output/acceptance" --self-test >"$output/self-test.json"
