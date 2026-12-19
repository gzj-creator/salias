#!/usr/bin/env python3
"""Record or compare the C++ standard library headers pulled in by public salias headers.

For every ``src/salias/include/salias/**/*.hpp`` header, compile the one-line translation
unit ``#include <salias/...>`` with ``-H`` and collect the standard library headers in the
transitive include closure. A header is counted only when all of the following hold:

* it sits directly in the compiler's C++ standard library include directory (libc++
  ``c++/v1`` or libstdc++ ``c++/<version>``), so ``bits/``, ``ext/`` and other subdirectories
  are excluded;
* its name is a C++23 standard header name, or a ``c``-prefixed C compatibility header name;
* its name does not start with ``__`` and it has no ``.h`` suffix.

Snapshot mode (default) writes the closure of every public header to ``--out``.
Compare mode (``--baseline FILE``) recomputes the closure for ``--tree`` and reports every
standard header that the baseline recorded for a public header but the current tree lacks.
The report goes to ``--out``. The script exits with 1 when such a difference exists, and with
2 on usage or compile errors.

The source tree is only read. ``--out`` is the only file written. The script needs Python 3.9
or later.

Example::

    python3 tools/disasm_check/std_header_closure.py --tree build/baseline-v6.2.0 \\
        --compiler /usr/bin/c++ --out doc/.../W4-std-headers-baseline.json
    python3 tools/disasm_check/std_header_closure.py --tree . --compiler /usr/bin/c++ \\
        --baseline doc/.../W4-std-headers-baseline.json --out /tmp/w4-compare.json
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from typing import Dict, List, Optional, Set

LANGUAGE_STANDARD = "-std=c++23"

# C++23 standard header names ([headers]) plus the C11 compatibility headers
# (c-prefixed names). Names are compared against the file name inside the standard
# library include directory, so values here must match that name exactly.
STD_HEADER_NAMES = frozenset(
    """
    algorithm any array atomic barrier bit bitset charconv chrono codecvt compare
    complex concepts condition_variable coroutine deque exception execution expected
    filesystem flat_map flat_multimap flat_multiset flat_set format forward_list fstream
    functional future generator initializer_list iomanip ios iosfwd iostream istream
    iterator latch limits list locale map mdspan memory memory_resource mutex new numbers
    numeric optional ostream print queue random ranges ratio regex scoped_allocator
    semaphore set shared_mutex source_location span spanstream sstream stack stacktrace
    stdexcept stdfloat stop_token streambuf string string_view strstream syncstream
    system_error thread tuple typeindex typeinfo type_traits unordered_map unordered_set
    utility valarray variant vector version
    cassert cctype cerrno cfenv cfloat cinttypes ciso646 climits clocale cmath csetjmp
    csignal cstdalign cstdarg cstdbool cstddef cstdint cstdio cstdlib cstring ctime
    cuchar cwchar cwctype
    """.split()
)

# libc++ puts its headers in .../c++/v1; libstdc++ puts them in .../c++/<version>.
STD_INCLUDE_DIR_RE = re.compile(r"(^|/)c\+\+/(v1|\d+(\.\d+)*)/?$")

# One line per included file in `-H` output, indented with one dot per depth level.
DEPTH_LINE_RE = re.compile(r"^\.+ (.+)$")


class ToolError(Exception):
    """Raised for usage errors and compiler failures. The message goes to stderr."""


def run_compiler(compiler: str, args: List[str], source: str) -> subprocess.CompletedProcess:
    try:
        return subprocess.run(
            [compiler] + args,
            input=source,
            capture_output=True,
            text=True,
            check=False,
        )
    except FileNotFoundError as exc:
        raise ToolError("compiler not found: %s" % compiler) from exc


def compiler_identity(compiler: str) -> str:
    proc = run_compiler(compiler, ["--version"], "")
    if proc.returncode != 0 or not proc.stdout.strip():
        raise ToolError("cannot query compiler version: %s" % compiler)
    return proc.stdout.splitlines()[0].strip()


def standard_include_dirs(compiler: str) -> List[str]:
    """Return the real paths of the compiler's C++ standard library include directories."""
    proc = run_compiler(compiler, [LANGUAGE_STANDARD, "-x", "c++", "-E", "-v", "-"], "")
    dirs: List[str] = []
    in_search_list = False
    for line in proc.stderr.splitlines():
        if line.startswith("#include <...> search starts here:"):
            in_search_list = True
            continue
        if line.startswith("End of search list."):
            break
        if in_search_list:
            path = line.strip().replace(" (framework directory)", "")
            if STD_INCLUDE_DIR_RE.search(path):
                dirs.append(os.path.realpath(path))
    if not dirs:
        raise ToolError("no C++ standard library include directory found for %s" % compiler)
    return sorted(set(dirs))


def _include_root(tree: str) -> str:
    flat = os.path.join(tree, "include")
    if os.path.isdir(os.path.join(flat, "salias")):
        return flat
    return os.path.join(tree, "src", "salias", "include")


def public_headers(tree: str) -> List[str]:
    """Return sorted header names relative to include/, e.g. 'salias/message.hpp'."""
    include_root = _include_root(tree)
    public_root = os.path.join(include_root, "salias")
    if not os.path.isdir(public_root):
        raise ToolError("public header directory not found: %s" % public_root)
    names: List[str] = []
    for dirpath, _dirnames, filenames in os.walk(public_root):
        for filename in filenames:
            if filename.endswith(".hpp"):
                full = os.path.join(dirpath, filename)
                names.append(os.path.relpath(full, include_root).replace(os.sep, "/"))
    return sorted(names)


def standard_headers_of(
    compiler: str, tree: str, public_name: str, std_dirs: Set[str]
) -> List[str]:
    """Return the sorted standard header names in the include closure of one public header."""
    include_root = _include_root(tree)
    src_root = os.path.join(tree, "src")
    args = [
        LANGUAGE_STANDARD,
        "-fsyntax-only",
        "-H",
        "-x",
        "c++",
        "-I",
        include_root,
        "-I",
        src_root,
        "-",
    ]
    source = "#include <%s>\n" % public_name
    proc = run_compiler(compiler, args, source)
    if proc.returncode != 0:
        raise ToolError(
            "compiling <%s> failed (exit %d):\n%s" % (public_name, proc.returncode, proc.stderr)
        )
    found: Set[str] = set()
    for line in proc.stderr.splitlines():
        match = DEPTH_LINE_RE.match(line)
        if not match:
            continue
        path = os.path.realpath(match.group(1))
        parent, name = os.path.split(path)
        if parent in std_dirs and name in STD_HEADER_NAMES and not name.startswith("__"):
            found.add(name)
    return sorted(found)


def compute_closure(compiler: str, tree: str) -> Dict[str, object]:
    tree = os.path.abspath(tree)
    std_dirs = standard_include_dirs(compiler)
    std_dir_set = set(std_dirs)
    headers: Dict[str, List[str]] = {}
    for public_name in public_headers(tree):
        headers[public_name] = standard_headers_of(compiler, tree, public_name, std_dir_set)
    return {
        "schema": 1,
        "language": LANGUAGE_STANDARD,
        "compiler": compiler_identity(compiler),
        "std_include_dirs": std_dirs,
        "headers": headers,
    }


def compare(current: Dict[str, object], baseline: Dict[str, object], baseline_path: str) -> Dict[str, object]:
    base_headers = baseline["headers"]
    cur_headers = current["headers"]
    assert isinstance(base_headers, dict) and isinstance(cur_headers, dict)

    missing_public: List[str] = []
    missing: Dict[str, List[str]] = {}
    added: Dict[str, List[str]] = {}
    for public_name in sorted(base_headers):
        if public_name not in cur_headers:
            missing_public.append(public_name)
            continue
        base_set = set(base_headers[public_name])
        cur_set = set(cur_headers[public_name])
        lost = sorted(base_set - cur_set)
        if lost:
            missing[public_name] = lost
        gained = sorted(cur_set - base_set)
        if gained:
            added[public_name] = gained
    new_public = sorted(set(cur_headers) - set(base_headers))

    passed = not missing and not missing_public
    return {
        "schema": 1,
        "mode": "compare",
        "baseline": baseline_path,
        "result": "pass" if passed else "fail",
        "missing_public_headers": missing_public,
        "missing_std_headers": missing,
        "added_std_headers": added,
        "new_public_headers": new_public,
        "compiler": current["compiler"],
    }


def write_json(path: str, payload: Dict[str, object]) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")


def load_baseline(path: str) -> Dict[str, object]:
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, ValueError) as exc:
        raise ToolError("cannot read baseline %s: %s" % (path, exc)) from exc
    if not isinstance(data, dict) or not isinstance(data.get("headers"), dict):
        raise ToolError("baseline %s has no 'headers' object" % path)
    return data


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n", 1)[0])
    parser.add_argument("--tree", required=True, help="source tree root to read (read-only)")
    parser.add_argument("--compiler", default="c++", help="compiler driver, e.g. /usr/bin/c++")
    parser.add_argument("--out", required=True, help="JSON file to write (snapshot or report)")
    parser.add_argument(
        "--baseline",
        default=None,
        help="previously recorded snapshot; compare the tree against it instead of snapshotting",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    try:
        current = compute_closure(args.compiler, args.tree)
        if args.baseline is None:
            write_json(args.out, current)
            total = sum(len(v) for v in current["headers"].values())  # type: ignore[union-attr]
            print("snapshot: %d public headers, %d std header entries -> %s"
                  % (len(current["headers"]), total, args.out))  # type: ignore[arg-type]
            return 0
        baseline = load_baseline(args.baseline)
        report = compare(current, baseline, args.baseline)
        write_json(args.out, report)
        print("compare: %s (missing std headers: %d, missing public headers: %d) -> %s"
              % (report["result"],
                 sum(len(v) for v in report["missing_std_headers"].values()),  # type: ignore[union-attr]
                 len(report["missing_public_headers"]),  # type: ignore[arg-type]
                 args.out))
        return 0 if report["result"] == "pass" else 1
    except ToolError as exc:
        print("error: %s" % exc, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
