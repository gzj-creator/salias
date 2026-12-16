#!/usr/bin/env bash
# 从归档编译下游程序，防止本地源码树掩盖缺失的公共头或链接依赖。
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mcpp pack --release salias -o "$work/salias.tar.gz"
mkdir -p "$work/package" "$work/app"
tar -xzf "$work/salias.tar.gz" --strip-components=1 -C "$work/package"
cp checks/consumer/main.cpp "$work/app/"
sed 's|path = "../.."|path = "../package"|' checks/consumer/mcpp.toml >"$work/app/mcpp.toml"
(cd "$work/app" && mcpp run salias_consumer)
