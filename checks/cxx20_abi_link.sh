#!/usr/bin/env bash
# 验证：
# 1) include/salias/**/*.hpp 全部头文件在严格 -std=c++20 下可独立编译（零 C++23 泄漏、零 OS 内部头依赖）；
# 2) 以 -std=c++23 编译生成的 libsalias.a 可被 -std=c++20 外部消费者直接 #include + 链接并正常运行。
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

mcpp build --release --strict

LIB_PATH="$(python3 - <<'PY'
import glob, json, os
for cc in sorted(glob.glob("target/*/*/compile_commands.json"), key=os.path.getmtime, reverse=True):
    data = json.load(open(cc))
    if any("-O3" in str(e) for e in data):
        cand = os.path.join(os.path.dirname(cc), "lib", "libsalias.a")
        if os.path.isfile(cand):
            print(cand)
            raise SystemExit(0)
        cand2 = os.path.join(os.path.dirname(cc), "libsalias.a")
        if os.path.isfile(cand2):
            print(cand2)
            raise SystemExit(0)
for lib in sorted(glob.glob("target/**/libsalias.a", recursive=True), key=os.path.getmtime, reverse=True):
    print(lib)
    raise SystemExit(0)
raise SystemExit("libsalias.a not found under target/")
PY
)"

# 使用与构建 libsalias.a 相同工具链的编译器驱动（确保同一 libc++/libstdc++ 运行时）
CXX_CMD="$(python3 - <<'PY'
import glob, json, os, shlex
for cc in sorted(glob.glob("target/*/*/compile_commands.json"), key=os.path.getmtime, reverse=True):
    data = json.load(open(cc))
    if data:
        e = data[0]
        argv = e["arguments"] if "arguments" in e else shlex.split(e["command"])
        out = [argv[0]]
        for a in argv[1:]:
            if a.startswith(("-nostdinc++", "-isystem", "--rtlib=", "--sysroot=", "-mmacosx-version-min=")):
                out.append(a)
        print(" ".join(shlex.quote(x) for x in out))
        raise SystemExit(0)
print(os.environ.get("CXX", "c++"))
PY
)"

# 1. 每个 include/salias/**/*.hpp 在 -std=c++20 下独立语法检查（不传 -Isrc，锁死 SDK 头文件自包含性！）
while IFS= read -r hdr; do
  rel="${hdr#include/}"
  eval "$CXX_CMD" -std=c++20 -Wall -Wextra -Wpedantic -Werror -fsyntax-only -Iinclude -x c++ - <<EOF
#include <$rel>
EOF
done < <(find include/salias -name '*.hpp' | sort)

# 2. 编译 -std=c++20 消费者并与 C++23 编译的 libsalias.a 直接混链执行
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
EXTRA_LD=()
if [[ "$(uname -s)" == "Linux" ]]; then
  EXTRA_LD+=(-lrt -ldl)
fi

eval "$CXX_CMD" -std=c++20 -O2 -Wall -Wextra -Wpedantic -Werror -Iinclude \
  checks/consumer/cxx20_abi_consumer.cpp "$LIB_PATH" -pthread "${EXTRA_LD[@]+"${EXTRA_LD[@]}"}" \
  -o "$work/cxx20_abi_consumer"

"$work/cxx20_abi_consumer"

# 3. 同时验证下游用户开启 -fno-exceptions 时可零警告包含全部公开头并混链运行
eval "$CXX_CMD" -std=c++20 -fno-exceptions -O2 -Wall -Wextra -Wpedantic -Werror -Iinclude \
  checks/consumer/cxx20_abi_consumer.cpp "$LIB_PATH" -pthread "${EXTRA_LD[@]+"${EXTRA_LD[@]}"}" \
  -o "$work/cxx20_abi_consumer_noexcept"

"$work/cxx20_abi_consumer_noexcept"
echo "C++20 (default + -fno-exceptions) header closure & C++20/C++23 libsalias.a mixed-ABI link check passed ($LIB_PATH)"
