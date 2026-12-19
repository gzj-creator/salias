#!/usr/bin/env python3
"""Normalized disassembly comparison of two salias trees (spec code-simplification, design D2).

For each side, the v6.2.0 baseline tree and the candidate tree, the script takes
the Release compile command of a source file from that side's
compile_commands.json, removes the LTO/IPO options (-flto*, -ffat-lto-objects,
-fno-fat-lto-objects, ...) and -Werror (a compile without LTO can report late
warnings that the LTO build reports at link time; warnings do not change the
code and are kept in work/), adds -ffunction-sections and compiles the
comparison units into objects under --out/work/<side>/:

  channel.o        src/salias/src/channel.cpp
  probe_tu.o       the probe (default: probe_tu.cpp next to this script) compiled
                   with the channel.cpp command, so its include paths point into
                   the side's own tree; both sides use the same probe source
  magic_ring.o     src/core/ring/magic_ring.cpp (MagicRing::slice, slice_mut)
  fixed_channel.o  src/salias/src/fixed_channel.cpp (detail::map_fixed_ring_error)

The objects are disassembled with --objdump (GNU: -dr --no-show-raw-insn -C,
LLVM: -d -r --no-show-raw-insn -C) and every function is normalized:

  * addresses and comments are dropped; a branch target inside the function
    becomes an offset from the function start (@+0x1c), a target in another
    function without a relocation becomes @<function>+<offset>;
  * an instruction with relocations has its address operand replaced by @R
    and is followed by "| <type> <target>" per relocation.  objdump's own
    symbolization of such operands is never used: in an unlinked Mach-O object
    "adrp x8, 0x0 <ltmp0>" names an arbitrary neighbouring symbol;
  * function names come from the symbol table: the Mach-O section start label
    ltmp0 is replaced by the real function at the same address, constructor and
    destructor variants that demangle to the same name get a [C1]/[C2]/[D0]...
    suffix taken from their mangled names, and the Mach-O "_" prefix of C names
    is removed;
  * relocation targets are demangled through the symbol table; assembler-local
    labels and section symbols (l_.str.3, lCPI2_0, ltmp4, .LC5, CSWTCH.12,
    .rodata+0x40) lose their numbers and addends, which depend on the rest of
    the unit, and l_switch.table.<owner>.<n> keeps only l_switch.table;
  * LLVM machine-outliner functions OUTLINED_FUNCTION_<n> are named after a
    hash of their normalized body, because <n> counts across the whole unit;
  * the "#rename" table of the frozen list (word-bounded, in file order) maps
    every symbol name of both sides, e.g. salias::flow::Message ->
    salias::Message and salias::flow::FlowError -> salias::channel::PublishError;
  * trailing nop padding is dropped.
Constant pools, strings and jump tables are not compared, only the
instructions and their relocation targets.

Functions are matched by normalized name within each unit and compared by their
normalized instruction lists.  Part 1 of report.md evaluates every item of the
frozen list (tools/disasm_check/frozen_functions.txt):

  symbol:<re>  every function whose name matches must exist on both sides and
               be identical;
  inline:<re>  the matching callers must be identical; a stand-alone copy of
               the inlined function itself, found from the item name, is
               compared too;
  layout:<re>  with --layouts (clang only) the -Xclang -fdump-record-layouts
               records whose first line matches must be identical after the
               rename table and with source locations removed;
  -            nothing to compare.

A symbol: or inline: column may end with a fallback " || inline:<re>".  It is
used only when the first form matches nothing on either side (no stand-alone
symbol; for inline:, no caller and no stand-alone copy), which happens when GCC
inlines a function that clang keeps as a symbol: the callers matching the
fallback regex are then compared like the callers of an inline: item.  When
either side has a match, the first form alone decides, so a symbol that exists
on one side only still fails.

Items whose note contains "允许变更" are reported but do not fail.  Part 2 lists
every function present on both sides; differences outside the list and
functions present on one side only are reported and never fail the run.
--require REGEX adds a check that, like a symbol: item, must match on both sides
and be identical.

Outputs (only --out is written; the source trees are only read):
  report.md      conclusions, coverage per item, per-function results and diffs
  coverage.md    appendix A / 4.3 functions and appendix B structs with their
                 comparison unit and covering symbols or inlining callers
  hashes.txt     sha256 of each function's normalized instructions, both sides
  meta.json      compiler and objdump versions, full compile commands, commits
  diffs.txt      every instruction and layout difference
  work/          objects, full disassembly, symbol tables, compiler output, the
                 layout records selected by layout: items and the normalized
                 listings of each side

Exit status: 0 everything identical and covered; 1 a frozen item, --require
check or layout differs; 2 usage, input or tool error; 3 nothing differs but a
frozen item has no covering symbol, caller or layout record.
"""
from __future__ import annotations

import argparse
import collections
import concurrent.futures
import datetime
import difflib
import hashlib
import json
import os
import platform
import re
import shlex
import subprocess
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_LIST = os.path.join(SCRIPT_DIR, "frozen_functions.txt")
DEFAULT_PROBE = os.path.join(SCRIPT_DIR, "probe_tu.cpp")
DEFAULT_BASELINE_COMMIT = "8778b2a"

EXIT_OK = 0
EXIT_DIFFERENT = 1
EXIT_ERROR = 2
EXIT_UNCOVERED = 3

SIDES = ("baseline", "candidate")
SIDE_TEXT = {"baseline": "基线", "candidate": "候选"}

Unit = collections.namedtuple("Unit", "name command_of probe")
UNITS = (
    Unit("channel", "src/ipc/channel.cpp", False),
    Unit("probe_tu", "src/ipc/channel.cpp", True),
    Unit("magic_ring", "src/common/ring/magic_ring.cpp", False),
    Unit("fixed_channel", "src/ipc/fixed_channel.cpp", False),
)
LEGACY_UNIT_PATHS = {
    "src/ipc/channel.cpp": ("src/salias/src/channel.cpp",),
    "src/common/ring/magic_ring.cpp": ("src/core/ring/magic_ring.cpp",),
    "src/ipc/fixed_channel.cpp": ("src/salias/src/fixed_channel.cpp",),
}
UNIT_BY_NAME = {unit.name: unit for unit in UNITS}

# Options removed from the Release compile command.  LTO/IPO would move code
# generation to link time; -Werror only turns warnings into errors, which a
# compile without LTO may report earlier than the LTO build, and does not change
# the generated code.  Output and dependency-file options are replaced.
IPO_OPTIONS = frozenset((
    "-fno-lto", "-ffat-lto-objects", "-fno-fat-lto-objects", "-fuse-linker-plugin",
    "-fno-use-linker-plugin", "-fwhole-program", "-fwhole-program-vtables",
    "-fno-whole-program-vtables", "-fsplit-lto-unit", "-fno-split-lto-unit",
))
OUTPUT_OPTIONS_WITH_VALUE = frozenset(("-o", "-MF", "-MT", "-MQ", "--serialize-diagnostics"))
OUTPUT_FLAGS = frozenset(("-c", "-MD", "-MMD", "-MP"))
JOINED_DEPENDENCY_RE = re.compile(r"^-M[FTQ].")
LAYOUT_OPTIONS = ("-Xclang", "-fdump-record-layouts")

ALLOWED_CHANGE_MARK = "允许变更"
COVERAGE_KINDS = ("symbol", "inline", "layout")
# "<symbol:|inline:><re> || inline:<fallback re>": the fallback callers are compared only when
# the first form matches nothing on either side (see the module docstring).
FALLBACK_SEPARATOR = " || "
FALLBACK_KIND = "inline"

# objdump output.
FILE_FORMAT_RE = re.compile(r"file format\s+(.+?)\s*$")
SECTION_RE = re.compile(r"^Disassembly of section (.+):\s*$")
HEADER_RE = re.compile(r"^([0-9a-fA-F]+) <(.*)>:\s*$")
RELOC_RE = re.compile(
    r"^\s*([0-9a-fA-F]+):\s+((?:R_|ARM64_RELOC_|X86_64_RELOC_|ARM_RELOC_|ARM_THUMB_RELOC_"
    r"|GENERIC_RELOC_|IMAGE_REL_)\w*)\s*(.*?)\s*$")
INSN_RE = re.compile(r"^\s*([0-9a-fA-F]+):\s*(.*?)\s*$")
SYMBOL_ELF_RE = re.compile(
    r"^([0-9a-fA-F]+) (.{7}) (\S+)\t[0-9a-fA-F]+ "
    r"(?:(?:\.hidden|\.internal|\.protected|0x[0-9a-fA-F]+) )?(.*)$")
SYMBOL_MACHO_RE = re.compile(
    r"^([0-9a-fA-F]+) (.{7}) (\S+) (?:(?:\.hidden|\.internal|\.protected|0x[0-9a-fA-F]+) )?(.*)$")

# Instruction normalization.
WHITESPACE_RE = re.compile(r"\s+")
COMMENT_RE = re.compile(r"\s(?:;|//).*$")
X86_COMMENT_RE = re.compile(r"\s#.*$")
ADDRESS_OPERAND_RE = re.compile(r"(^|[\s,*(\[])((?:0x)?[0-9a-fA-F]+) <(.*)>$")
ADDEND_RE = re.compile(r"^(.*?)([+-]0x[0-9a-fA-F]+)?$")
NUMBER_RE = re.compile(r"0x[0-9a-fA-F]+|\d+")
EMBEDDED_MANGLED_RE = re.compile(r"(?<![A-Za-z0-9])_Z[A-Za-z0-9_$]+")
DIGITS_RE = re.compile(r"\d+")
CSWTCH_RE = re.compile(r"CSWTCH\.\d+")
ELF_TEXT_SECTION_RE = re.compile(r"^(\.text(?:\.unlikely|\.hot|\.startup|\.exit)?)\.(_Z[A-Za-z0-9_$.]*)$")
PADDING_RE = re.compile(r"^(?:nop\w*(?: .*)?|xchg %ax,%ax|data16 .*|cs nop\w*(?: .*)?|\.\.\.)$")
# LLVM's machine outliner numbers OUTLINED_FUNCTION_<n> across the whole unit.
OUTLINED_RE = re.compile(r"(?<![\w{])OUTLINED_FUNCTION_\d+(?!\w)")
# A mangled name left in the normalized output escaped demangling and renaming.
LEFTOVER_MANGLED_RE = re.compile(r"(?<![\w.{])_Z[A-Za-z0-9_]{3,}")
IDENTIFIER_RE = re.compile(r"~?[A-Za-z_]\w*")

# clang -fdump-record-layouts output.
LAYOUT_MARK_RE = re.compile(r"^\*\*\* Dumping (AST|IRgen) Record Layout")
LAYOUT_END_RE = re.compile(r"nvalign=\d+\]\s*$")
LAYOUT_HEADER_RE = re.compile(r"^\s*0 \| ")
SOURCE_LOCATION_RE = re.compile(r"\(([^()]*?) at [^()]*?:\d+:\d+\)")

STATUS_TEXT = {
    "ok": "一致",
    "diff": "不一致",
    "allowed": "不一致（允许变更，只报告）",
    "uncovered": "未覆盖",
    "restricted": "未覆盖（--units 未包含全部对比单元，不计入）",
    "skipped": "未比较（未启用 --layouts）",
    "na": "不适用",
}
STATE_TEXT = {"same": "一致", "diff": "不一致", "only_baseline": "仅基线", "only_candidate": "仅候选"}
ROLE_TEXT = {"symbol": "符号", "caller": "内联进", "self": "独立符号", "layout": "布局记录",
             "fallback": "内联进（回退）"}
REPORT_DIFF_LINES = 200

Symbol = collections.namedtuple("Symbol", "addr flags section mangled demangled")
Item = collections.namedtuple(
    "Item", "line category source base_file cur_file locate kind pattern regex note name allowed "
    "fallback fallback_regex")
Plan = collections.namedtuple(
    "Plan", "side unit entry entry_count argv removed source obj directory cc_path")
LayoutRecord = collections.namedtuple("LayoutRecord", "raw_header header lines digest")


class Failure(Exception):
    """A usage, input or tool error; reported on stderr with exit status 2."""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def run_tool(argv, cwd=None):
    try:
        completed = subprocess.run(argv, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    except OSError as error:
        raise Failure(f"cannot run {argv[0]}: {error}") from None
    return (completed.returncode, completed.stdout.decode("utf-8", "replace"),
            completed.stderr.decode("utf-8", "replace"))


def sha256_text(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def write_text(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(text)


def compile_renames(pairs):
    compiled = []
    for old, new in pairs:
        left = r"(?<!\w)" if (old[0].isalnum() or old[0] == "_") else ""
        right = r"(?!\w)" if (old[-1].isalnum() or old[-1] == "_") else ""
        compiled.append((re.compile(left + re.escape(old) + right), new))
    return compiled


def apply_renames(text, renames):
    for pattern, new in renames:
        text = pattern.sub(lambda _match, value=new: value, text)
    return text


def strip_template_args(text):
    out, depth = [], 0
    for char in text:
        if char == "<":
            depth += 1
        elif char == ">":
            depth = max(0, depth - 1)
        elif depth == 0:
            out.append(char)
    return "".join(out)


def md_code(text):
    text = text.replace("|", "\\|")
    return "``" + text + "``" if "`" in text else "`" + text + "`"


def rel_or_abs(path):
    try:
        relative = os.path.relpath(path)
    except ValueError:
        return path
    return path if relative.startswith("..") else relative


# ---------------------------------------------------------------------------
# Frozen list
# ---------------------------------------------------------------------------

def load_list(path):
    renames, items, names = [], [], set()
    try:
        handle = open(path, encoding="utf-8")
    except OSError as error:
        raise Failure(f"cannot read --list {path}: {error}") from None
    with handle:
        for number, raw in enumerate(handle, 1):
            line = raw.rstrip("\n")
            if line.startswith("#rename"):
                fields = line.split("\t")
                if len(fields) != 3 or fields[0] != "#rename" or not fields[1] or not fields[2]:
                    raise Failure(f"{path}:{number}: a #rename line needs exactly 2 tab-separated names")
                renames.append((fields[1], fields[2]))
                continue
            if not line.strip() or line.startswith("#"):
                continue
            fields = line.split("\t")
            if len(fields) != 7:
                raise Failure(f"{path}:{number}: expected 7 tab-separated fields, found {len(fields)}")
            category, source, base_file, cur_file, locate, coverage, note = fields
            if category not in ("fn", "struct"):
                raise Failure(f"{path}:{number}: category must be fn or struct, not {category!r}")
            primary, has_fallback, fallback_text = coverage.partition(FALLBACK_SEPARATOR)
            if primary == "-":
                kind, pattern, regex = "-", "", None
            else:
                kind, separator, pattern = primary.partition(":")
                if not separator or kind not in COVERAGE_KINDS or not pattern:
                    raise Failure(f"{path}:{number}: coverage must be symbol:, inline:, layout:<regex> or -")
                try:
                    regex = re.compile(pattern)
                except re.error as error:
                    raise Failure(f"{path}:{number}: bad coverage regex {pattern!r}: {error}") from None
            fallback, fallback_regex = "", None
            if has_fallback:
                fallback_kind, separator, fallback = fallback_text.partition(":")
                if kind not in ("symbol", "inline") or fallback_kind != FALLBACK_KIND or not separator \
                        or not fallback or FALLBACK_SEPARATOR in fallback:
                    raise Failure(f"{path}:{number}: a fallback is written 'symbol:<regex> || inline:<regex>' "
                                  "or 'inline:<regex> || inline:<regex>'")
                try:
                    fallback_regex = re.compile(fallback)
                except re.error as error:
                    raise Failure(f"{path}:{number}: bad fallback regex {fallback!r}: {error}") from None
            name = note.split("；", 1)[0].strip()
            if not name:
                raise Failure(f"{path}:{number}: the note has no item name before '；'")
            if name in names:
                raise Failure(f"{path}:{number}: item name {name!r} is not unique")
            names.add(name)
            items.append(Item(number, category, source, base_file, cur_file, locate, kind, pattern,
                              regex, note, name, ALLOWED_CHANGE_MARK in note, fallback, fallback_regex))
    if not items:
        raise Failure(f"{path} lists no items")
    return renames, items


def self_patterns(name, renames):
    """Regexes that find a stand-alone copy of the function an inline: item names."""
    variants = [name]
    renamed = apply_renames(name, renames)
    if renamed != name:
        variants.append(renamed)
    patterns = []
    for variant in variants:
        parts = strip_template_args(variant.split("(", 1)[0]).strip().split("::")
        if not all(IDENTIFIER_RE.fullmatch(part) for part in parts):
            continue
        regex = r"(?<![\w~])" + r"(?:<.*?>)?::".join(re.escape(part) for part in parts) + r"(?:<.*>)?\("
        patterns.append((re.compile(regex), [part.lstrip("~") for part in parts]))
    return patterns


# ---------------------------------------------------------------------------
# Compile commands
# ---------------------------------------------------------------------------

def load_compile_commands(build):
    path = os.path.join(build, "compile_commands.json")
    if not os.path.isfile(path):
        raise Failure(f"{path} does not exist; run mcpp build --configure-only and select the matching target directory")
    try:
        with open(path, encoding="utf-8") as handle:
            entries = json.load(handle)
    except (OSError, ValueError) as error:
        raise Failure(f"cannot read {path}: {error}") from None
    if not isinstance(entries, list):
        raise Failure(f"{path} is not a JSON array")
    return path, entries


def entry_argv(entry):
    if isinstance(entry.get("arguments"), list):
        return [str(arg) for arg in entry["arguments"]]
    if isinstance(entry.get("command"), str):
        return shlex.split(entry["command"])
    raise Failure(f"compile command for {entry.get('file')} has neither 'arguments' nor 'command'")


def entry_source(entry):
    return os.path.normpath(os.path.join(entry.get("directory", ""), entry["file"]))


def find_entry(entries, tree, relative, cc_path):
    candidates = (relative,) + LEGACY_UNIT_PATHS.get(relative, ())
    hits = []
    want = os.path.realpath(os.path.join(tree, relative))
    for cand in candidates:
        cand_want = os.path.realpath(os.path.join(tree, cand))
        hits = [entry for entry in entries
                if entry.get("file") and os.path.realpath(entry_source(entry)) == cand_want]
        if hits:
            want = cand_want
            break
    if not hits:
        similar = [str(entry.get("file")) for entry in entries
                   if str(entry.get("file", "")).endswith(relative)]
        hint = f"; it has {', '.join(similar)} (was the build configured from another tree?)" if similar else ""
        raise Failure(f"{cc_path} has no compile command for {want}{hint}")
    return hits[0], len(hits)


def removal_reason(arg):
    if arg.startswith("-flto") or arg in IPO_OPTIONS:
        return "LTO/IPO"
    if arg == "-Werror" or arg.startswith("-Werror=") or arg == "-pedantic-errors":
        return "warnings as errors (no effect on code generation)"
    if arg in OUTPUT_FLAGS or JOINED_DEPENDENCY_RE.match(arg):
        return "output/dependency file"
    return None


def build_compile_argv(entry, source, obj, compiler, layouts):
    argv = entry_argv(entry)
    if not argv:
        raise Failure(f"empty compile command for {entry.get('file')}")
    directory = entry.get("directory", "")
    original_source = os.path.realpath(entry_source(entry))
    out, removed = [compiler or argv[0]], []
    index = 1
    while index < len(argv):
        arg = argv[index]
        if arg in OUTPUT_OPTIONS_WITH_VALUE:
            removed.append({"option": " ".join(argv[index:index + 2]), "reason": "output/dependency file"})
            index += 2
            continue
        reason = removal_reason(arg)
        if reason is None and not arg.startswith("-") and \
                os.path.realpath(os.path.join(directory, arg)) == original_source:
            reason = "source file"
        if reason is not None:
            removed.append({"option": arg, "reason": reason})
        else:
            out.append(arg)
        index += 1
    if "-ffunction-sections" not in out:
        out.append("-ffunction-sections")
    if layouts:
        out.extend(LAYOUT_OPTIONS)
    out.extend(["-c", "-o", obj, source])
    return out, removed


def check_out_dir(out, trees):
    real_out = os.path.realpath(out)
    for side, tree in trees.items():
        real_tree = os.path.realpath(tree)
        if real_out == real_tree or real_tree.startswith(real_out + os.sep):
            raise Failure(f"--out {out} would contain the {side} tree {tree}")
        if real_out.startswith(real_tree + os.sep):
            build_dir = os.path.join(real_tree, "build")
            if real_out != build_dir and not real_out.startswith(build_dir + os.sep):
                raise Failure(f"--out {out} is inside the {side} tree {tree} but not under its build/ directory")


def compiler_info(path, cache):
    if path not in cache:
        _, out, err = run_tool([path, "--version"])
        text = (out.strip() or err.strip())
        cache[path] = {"path": path, "version": text.splitlines()[0] if text else "",
                       "version_full": text, "clang": "clang" in text.lower()}
    return cache[path]


def git_info(tree):
    try:
        return _git_info(tree)
    except Failure:          # git is not installed
        return None


def _git_info(tree):
    code, top, _ = run_tool(["git", "-C", tree, "rev-parse", "--show-toplevel"])
    if code != 0 or os.path.realpath(top.strip()) != os.path.realpath(tree):
        return None
    code, head, _ = run_tool(["git", "-C", tree, "rev-parse", "HEAD"])
    if code != 0:
        return None
    head = head.strip()
    # --no-optional-locks keeps status from refreshing (writing) the index.
    code, status, _ = run_tool(["git", "--no-optional-locks", "-C", tree, "status", "--porcelain",
                                "--untracked-files=no"])
    return {"commit": head[:7], "full": head, "dirty_tracked_files": bool(status.strip()) if code == 0 else None,
            "source": "git"}


def portable_argv(argv, replacements):
    out = []
    for arg in argv:
        for path, token in replacements:
            arg = arg.replace(path, token)
        out.append(arg)
    return out


# ---------------------------------------------------------------------------
# objdump
# ---------------------------------------------------------------------------

class Objdump:
    def __init__(self, path):
        self.path = path
        code, out, err = run_tool([path, "--version"])
        text = (out + "\n" + err).strip()
        if "GNU objdump" in text:
            self.flavor = "gnu"
            self.disassemble = ["-dr", "--no-show-raw-insn", "-C"]
        elif "LLVM" in text or "llvm" in text:
            self.flavor = "llvm"
            self.disassemble = ["-d", "-r", "--no-show-raw-insn", "-C"]
        else:
            raise Failure(f"{path} --version (exit {code}) is neither GNU objdump nor LLVM objdump")
        self.version = text.splitlines()[0].strip() if text else ""
        self.symbols = ["-t"]
        self.symbols_demangled = ["-t", "-C"]

    def run(self, args, obj):
        code, out, err = run_tool([self.path] + args + [obj])
        if code != 0:
            raise Failure(f"{self.path} {' '.join(args)} {obj} failed (exit {code}): {err.strip()[:400]}")
        return out


def parse_symbol_table(text):
    rows = []
    for line in text.splitlines():
        match = SYMBOL_ELF_RE.match(line) or SYMBOL_MACHO_RE.match(line)
        if match:
            rows.append((int(match.group(1), 16), match.group(2), match.group(3), match.group(4)))
    return rows


def load_symbols(plain_text, demangled_text, label):
    plain, demangled = parse_symbol_table(plain_text), parse_symbol_table(demangled_text)
    if len(plain) != len(demangled):
        raise Failure(f"{label}: objdump -t and -t -C list {len(plain)} and {len(demangled)} symbols")
    symbols = []
    for (addr, flags, section, mangled), (addr2, flags2, section2, name) in zip(plain, demangled):
        if (addr, flags, section) != (addr2, flags2, section2):
            raise Failure(f"{label}: objdump -t and -t -C disagree at {mangled}")
        symbols.append(Symbol(addr, flags, section, mangled, name))
    return symbols


class Function:
    __slots__ = ("section", "addr", "end", "header", "insns", "symbol", "name", "key", "lines", "digest")

    def __init__(self, section, addr, header):
        self.section = section
        self.addr = addr
        self.end = addr
        self.header = header
        self.insns = []          # [address or None, text, [(relocation type, target), ...]]
        self.symbol = None
        self.name = header
        self.key = header
        self.lines = []
        self.digest = ""


def parse_disassembly(text):
    file_format, section, current = "", None, None
    functions, unparsed = [], []
    for line in text.splitlines():
        if not line.strip():
            continue
        if not file_format and section is None:
            match = FILE_FORMAT_RE.search(line)
            if match:
                file_format = match.group(1)
                continue
        match = SECTION_RE.match(line)
        if match:
            section, current = match.group(1), None
            continue
        match = HEADER_RE.match(line)
        if match:
            current = Function(section, int(match.group(1), 16), match.group(2))
            functions.append(current)
            continue
        if current is None:
            unparsed.append(line)
            continue
        match = RELOC_RE.match(line)
        if match:
            if current.insns:
                current.insns[-1][2].append((match.group(2), match.group(3)))
            else:
                unparsed.append(line)
            continue
        match = INSN_RE.match(line)
        if match:
            current.insns.append([int(match.group(1), 16), match.group(2), []])
            continue
        stripped = line.strip()
        if stripped != "...":
            unparsed.append(line)
        current.insns.append([None, stripped, []])
    by_section = collections.defaultdict(list)
    for function in functions:
        by_section[function.section].append(function)
    for members in by_section.values():
        members.sort(key=lambda function: function.addr)
        for first, second in zip(members, members[1:]):
            first.end = second.addr
        last = members[-1]
        addresses = [insn[0] for insn in last.insns if insn[0] is not None]
        last.end = max(addresses, default=last.addr) + 1
    return file_format, functions, unparsed


def is_local_label(name, macho):
    """Assembler-generated labels whose names depend on their position in the unit."""
    if macho:
        return not name.startswith("_")
    return name.startswith(".L")


def display_name(mangled, demangled, macho):
    if macho and demangled == mangled and demangled.startswith("_"):
        return demangled[1:]
    return demangled


def variant_tags(mangled):
    """Tell apart functions that demangle to the same name, e.g. C1/C2 or D0/D1/D2."""
    if all(mangled) and len(set(mangled)) == len(mangled):
        width = min(len(name) for name in mangled)
        index = next((i for i in range(width) if len({name[i] for name in mangled}) > 1), width)
        tags = []
        for name in mangled:
            tag = None
            if 0 < index < len(name) and name[index].isdigit():
                if index >= 2 and name[index - 2:index] == "CI":
                    tag = name[index - 2:index + 1]
                elif name[index - 1] in "CD":
                    tag = name[index - 1:index + 1]
            tags.append(tag)
        if None not in tags and len(set(tags)) == len(tags):
            return tags
    order = sorted(range(len(mangled)), key=lambda i: (mangled[i] or "", i))
    tags = [""] * len(mangled)
    for rank, position in enumerate(order):
        tags[position] = f"#{rank + 1}"
    return tags


def assign_names(functions, symbols, macho, renames):
    by_location = collections.defaultdict(list)
    for symbol in symbols:
        if symbol.section.startswith("*") or symbol.flags[5:6] == "d" or symbol.flags[6:7] == "f":
            continue
        by_location[(symbol.section, symbol.addr)].append(symbol)
    for function in functions:
        named = [symbol for symbol in by_location.get((function.section, function.addr), ())
                 if not is_local_label(symbol.mangled, macho)]
        same = [symbol for symbol in named if symbol.demangled == function.header]
        pool = same or named
        if pool:
            function.symbol = min(pool, key=lambda symbol: (symbol.flags[:1] == "l", symbol.mangled))
            function.name = display_name(function.symbol.mangled, function.symbol.demangled, macho)
        else:
            function.name = display_name(function.header, function.header, macho)
    groups = collections.defaultdict(list)
    for function in functions:
        groups[function.name].append(function)
    for name, members in groups.items():
        if len(members) > 1:
            tags = variant_tags([member.symbol.mangled if member.symbol else None for member in members])
            for member, tag in zip(members, tags):
                member.name = f"{name} [{tag}]"
    counts = collections.Counter()
    ordered = sorted(functions, key=lambda function: (
        function.name, function.symbol.mangled if function.symbol else "", function.addr))
    for function in ordered:
        key = apply_renames(function.name, renames)
        counts[key] += 1
        function.key = key if counts[key] == 1 else f"{key} #{counts[key]}"


class Normalizer:
    def __init__(self, file_format, symbols, functions, renames):
        self.macho = file_format.startswith("mach-o")
        self.x86 = bool(re.search(r"x86-64|x86_64|i386", file_format))
        self.renames = renames
        self.demangled = {}
        for symbol in symbols:
            self.demangled.setdefault(symbol.mangled, symbol.demangled)
        self.sections = collections.defaultdict(list)
        for function in functions:
            self.sections[function.section].append(function)
        for members in self.sections.values():
            members.sort(key=lambda function: function.addr)

    def function(self, function):
        lines = [self.instruction(function, text, relocations)
                 for _addr, text, relocations in function.insns]
        while lines and PADDING_RE.match(lines[-1]):
            lines.pop()
        function.lines = lines
        function.digest = sha256_text("\n".join(lines))

    def instruction(self, function, text, relocations):
        text = WHITESPACE_RE.sub(" ", text).strip()
        text = COMMENT_RE.sub("", text)
        if self.x86:
            text = X86_COMMENT_RE.sub("", text)
        match = ADDRESS_OPERAND_RE.search(text)
        if match:
            target = "@R" if relocations else self.branch_target(function, int(match.group(2), 16))
            text = text[:match.start(2)] + target
        parts = [text]
        parts.extend(self.relocation(kind, target) for kind, target in relocations)
        return " | ".join(parts)

    def branch_target(self, function, address):
        if function.addr <= address < function.end:
            return "@+0x%x" % (address - function.addr)
        for other in self.sections.get(function.section, ()):
            if other.addr <= address < other.end:
                offset = address - other.addr
                return "@" + other.key + ("+0x%x" % offset if offset else "")
        return "@?"

    def relocation(self, kind, raw):
        raw = raw.strip()
        match = ADDEND_RE.match(raw)
        symbol, addend = match.group(1), match.group(2) or ""
        if not symbol or NUMBER_RE.fullmatch(symbol):
            return f"{kind} {raw}".rstrip()
        local, name = self.symbol(symbol)
        return f"{kind} {name}" if local else f"{kind} {name}{addend}"

    def symbol(self, raw):
        """Return (position dependent, normalized name) of a relocation target."""
        if self.macho:
            if is_local_label(raw, True):
                return True, self.local_label(raw)
            return False, apply_renames(display_name(raw, self.demangled.get(raw, raw), True), self.renames)
        if raw.startswith(".L") or CSWTCH_RE.fullmatch(raw):
            return True, self.local_label(raw)
        if raw.startswith("."):
            match = ELF_TEXT_SECTION_RE.match(raw)
            if match:
                # The section holds one function, so the addend is an offset into it.
                return False, match.group(1) + "." + self.embedded(match.group(2))
            return True, self.local_label(raw)
        return False, apply_renames(self.demangled.get(raw, raw), self.renames)

    def embedded(self, mangled):
        name = self.demangled.get(mangled) or self.demangled.get("_" + mangled)
        if name and name not in (mangled, "_" + mangled):
            return "{" + apply_renames(name, self.renames) + "}"
        return mangled

    def local_label(self, raw):
        if raw.startswith("l_switch.table."):
            return "l_switch.table"
        pieces, position = [], 0
        for match in EMBEDDED_MANGLED_RE.finditer(raw):
            pieces.append(DIGITS_RE.sub("#", raw[position:match.start()]))
            pieces.append(self.embedded(match.group(0)))
            position = match.end()
        pieces.append(DIGITS_RE.sub("#", raw[position:]))
        return "".join(pieces)


def name_outlined_functions(functions):
    """Name LLVM machine-outliner functions by their content instead of their unit-wide number."""
    outlined = [function for function in functions if OUTLINED_RE.fullmatch(function.key)]
    if not outlined:
        return
    names, counts = {}, collections.Counter()
    for function in sorted(outlined, key=lambda function: function.digest):
        name = "OUTLINED_FUNCTION{" + function.digest[:16] + "}"
        counts[name] += 1
        names[function.key] = name if counts[name] == 1 else f"{name} #{counts[name]}"
    for function in functions:
        if any("OUTLINED_FUNCTION_" in line for line in function.lines):
            function.lines = [OUTLINED_RE.sub(lambda match: names.get(match.group(0), match.group(0)), line)
                              for line in function.lines]
            function.digest = sha256_text("\n".join(function.lines))
    for function in outlined:
        function.name = function.key = names[function.key]


def parse_layouts(text, renames, selectors):
    """Return the AST record layouts whose first line matches one of the selectors."""
    blocks, current = [], None
    for line in text.splitlines():
        mark = LAYOUT_MARK_RE.match(line)
        if mark:
            if current:
                blocks.append(current)
            current = [] if mark.group(1) == "AST" else None
            continue
        if current is None:
            continue
        if not line.strip():
            if current:
                blocks.append(current)
            current = None
            continue
        current.append(line.rstrip())
        if LAYOUT_END_RE.search(line):
            blocks.append(current)
            current = None
    if current:
        blocks.append(current)
    records, raw = [], []
    for block in blocks:
        raw_header = LAYOUT_HEADER_RE.sub("", block[0], count=1).strip()
        header = apply_renames(SOURCE_LOCATION_RE.sub(r"(\1)", raw_header), renames)
        if not any(selector.search(raw_header) or selector.search(header) for selector in selectors):
            continue
        lines = [apply_renames(SOURCE_LOCATION_RE.sub(r"(\1)", line), renames) for line in block]
        records.append(LayoutRecord(raw_header, header, lines, sha256_text("\n".join(lines))))
        raw.append("\n".join(block))
    return records, raw, len(blocks)


# ---------------------------------------------------------------------------
# One side and one unit: compile, disassemble, normalize
# ---------------------------------------------------------------------------

class UnitResult:
    def __init__(self, plan):
        self.plan = plan
        self.functions = {}
        self.layouts = []
        self.layout_keys = {}
        self.layout_total = 0
        self.leftover_mangled = collections.Counter()
        self.file_format = ""
        self.unparsed = []
        self.warnings = 0
        self.instructions = 0
        self.seconds = 0.0


def process_unit(plan, objdump, renames, layouts, selectors, work):
    result = UnitResult(plan)
    base = os.path.join(work, plan.side, plan.unit.name)
    started = time.time()
    print(f"[{plan.side}] 编译 {plan.unit.name}.o", flush=True)
    code, out, err = run_tool(plan.argv, cwd=plan.directory)
    result.seconds = time.time() - started
    log = base + ".compile.txt"
    write_text(log, "$ cd " + shlex.quote(plan.directory) + "\n$ " + shlex.join(plan.argv) + "\n" + err)
    if code != 0:
        raise Failure(f"[{plan.side}] compiling {plan.unit.name}.o failed (exit {code}); see {log}")
    result.warnings = sum(1 for line in err.splitlines() if "warning:" in line)
    if layouts:
        # The full dump is tens of MB per unit; keep the records the list selects.
        result.layouts, raw, total = parse_layouts(out, renames, selectors)
        result.layout_total = total
        write_text(base + ".layouts.txt",
                   f"# {len(raw)} of {total} AST record layouts, selected by the layout: items of the list\n"
                   + "".join(f"*** Dumping AST Record Layout\n{block}\n" for block in raw))
        counts = collections.Counter()
        for record in result.layouts:
            result.layout_keys[(record.header, counts[record.header])] = record
            counts[record.header] += 1
    elif os.path.exists(base + ".layouts.txt"):
        os.remove(base + ".layouts.txt")   # left by an earlier --layouts run into the same --out
    disassembly = objdump.run(objdump.disassemble, plan.obj)
    plain = objdump.run(objdump.symbols, plan.obj)
    demangled = objdump.run(objdump.symbols_demangled, plan.obj)
    write_text(base + ".dis.txt", disassembly)
    write_text(base + ".syms.txt", plain)
    write_text(base + ".syms-demangled.txt", demangled)
    label = f"{plan.side}/{plan.unit.name}.o"
    file_format, functions, unparsed = parse_disassembly(disassembly)
    if not functions:
        raise Failure(f"{label}: objdump printed no functions")
    symbols = load_symbols(plain, demangled, label)
    macho = file_format.startswith("mach-o")
    assign_names(functions, symbols, macho, renames)
    normalizer = Normalizer(file_format, symbols, functions, renames)
    for function in functions:
        normalizer.function(function)
    name_outlined_functions(functions)
    for function in functions:
        result.functions[function.key] = function
        result.instructions += len(function.lines)
        for line in function.lines:
            for leftover in LEFTOVER_MANGLED_RE.findall(line):
                result.leftover_mangled[leftover] += 1
    result.file_format = file_format
    result.unparsed = unparsed
    listing = []
    for key in sorted(result.functions):
        function = result.functions[key]
        listing.append(f"## {key}\n# sha256 {function.digest} instructions {len(function.lines)}\n")
        listing.extend(line + "\n" for line in function.lines)
        listing.append("\n")
    write_text(base + ".norm.txt", "".join(listing))
    print(f"[{plan.side}] {plan.unit.name}.o：{len(result.functions)} 个函数，{result.instructions} 条指令，"
          f"编译 {result.seconds:.1f}s", flush=True)
    return result


# ---------------------------------------------------------------------------
# Evaluation
# ---------------------------------------------------------------------------

class Check:
    """Result of one frozen-list item or --require pattern."""

    def __init__(self, label, item=None, pattern=""):
        self.label = label
        self.item = item
        self.pattern = pattern
        self.code = ""
        self.entries = []        # (role, unit, key, state)
        self.notes = []
        self.fallback_used = False

    @property
    def units(self):
        seen = []
        for _role, unit, _key, _state in self.entries:
            if unit not in seen:
                seen.append(unit)
        return seen

    def count(self, role_filter=None):
        selected = [entry for entry in self.entries if role_filter is None or entry[0] in role_filter]
        base = sum(1 for entry in selected if entry[3] in ("same", "diff", "only_baseline"))
        cand = sum(1 for entry in selected if entry[3] in ("same", "diff", "only_candidate"))
        same = sum(1 for entry in selected if entry[3] == "same")
        return base, cand, same


def pair_state(by_side, digest=lambda value: value.digest):
    base, cand = by_side.get("baseline"), by_side.get("candidate")
    if base is not None and cand is not None:
        return "same" if digest(base) == digest(cand) else "diff"
    return "only_baseline" if base is not None else "only_candidate"


class Evaluator:
    def __init__(self, results, units, renames, layouts, restricted, items):
        self.results = results
        self.units = units
        self.renames = renames
        self.layouts = layouts
        self.restricted = restricted
        self.covering = collections.defaultdict(list)   # (unit, key) -> [check label]
        # Functions that a symbol: item already compares are not reported again as
        # stand-alone copies of an inline: item.
        self.symbol_items = set()
        for item in items:
            if item.kind == "symbol":
                regex = item.regex
                self.symbol_items.update(self.collect(
                    lambda function, regex=regex: bool(regex.search(function.name) or regex.search(function.key))))

    def collect(self, predicate):
        hits = collections.OrderedDict()
        for side in SIDES:
            for unit in self.units:
                for key in sorted(self.results[side][unit].functions):
                    function = self.results[side][unit].functions[key]
                    if predicate(function):
                        hits.setdefault((unit, key), {})[side] = function
        return hits

    def collect_layouts(self, regex):
        hits = collections.OrderedDict()
        for side in SIDES:
            for unit in self.units:
                for layout_key, record in self.results[side][unit].layout_keys.items():
                    if regex.search(record.raw_header) or regex.search(record.header):
                        hits.setdefault((unit, layout_key), {})[side] = record
        return hits

    def add(self, check, role, hits, digest=lambda value: value.digest):
        for (unit, key), by_side in hits.items():
            state = pair_state(by_side, digest)
            check.entries.append((role, unit, key, state))
            if role != "layout":
                self.covering[(unit, key)].append(check.label)

    def finish(self, check, failing_states):
        if not check.entries:
            check.code = "restricted" if self.restricted else "uncovered"
            return check
        bad = [entry for entry in check.entries if entry[3] in failing_states.get(entry[0], ())]
        if not bad:
            check.code = "ok"
        else:
            check.code = "allowed" if check.item is not None and check.item.allowed else "diff"
        return check

    def evaluate_item(self, item):
        check = Check(item.name, item)
        all_states = ("diff", "only_baseline", "only_candidate")
        if item.kind == "-":
            check.code = "na"
            return check
        if item.kind == "layout":
            if not self.layouts:
                check.code = "skipped"
                return check
            hits = self.collect_layouts(item.regex)
            for (unit, layout_key), by_side in hits.items():
                check.entries.append(("layout", unit, layout_key, pair_state(by_side)))
            return self.finish(check, {"layout": all_states})
        regex = item.regex
        hits = self.collect(lambda function: bool(regex.search(function.name) or regex.search(function.key)))
        if item.kind == "symbol":
            self.add(check, "symbol", hits)
            return self.finish_with_fallback(check, {"symbol": all_states})
        self.add(check, "caller", hits)
        patterns = self_patterns(item.name, self.renames)

        def is_self(function):
            for pattern, words in patterns:
                for text in (function.name, function.key):
                    if all(word in text for word in words) and pattern.search(text):
                        return True
            return False

        # A copy that was not inlined is emitted in the unit of its callers.
        caller_units = {unit for unit, _key in hits}
        copies = collections.OrderedDict(
            (location, by_side) for location, by_side in self.collect(is_self).items()
            if location not in hits and location not in self.symbol_items
            and (not caller_units or location[0] in caller_units))
        self.add(check, "self", copies)
        if copies:
            if any(pair_state(by_side).startswith("only_") for by_side in copies.values()):
                check.notes.append("独立符号只在一侧出现：内联决策变了，调用方的差异见其结论")
        if not hits and copies:
            check.notes.append("没有匹配的调用方，只比较独立符号")
        return self.finish_with_fallback(check, {"caller": all_states, "self": ("diff",)})

    def finish_with_fallback(self, check, failing_states):
        """Compare the fallback callers when the first form matched nothing on either side."""
        item = check.item
        if not check.entries and item.fallback_regex is not None:
            regex = item.fallback_regex
            hits = self.collect(lambda function: bool(regex.search(function.name) or regex.search(function.key)))
            self.add(check, "fallback", hits)
            check.fallback_used = True
            what = "独立符号" if item.kind == "symbol" else "调用方或独立副本"
            check.notes.append(f"两侧都没有匹配 {md_code(item.pattern)} 的{what}，按回退正则 "
                               f"{md_code(item.fallback)} 比较被内联进的调用方")
            failing_states = dict(failing_states, fallback=("diff", "only_baseline", "only_candidate"))
        return self.finish(check, failing_states)

    def evaluate_required(self, pattern):
        regex = re.compile(pattern)
        check = Check(f"--require {pattern}", None, pattern)
        hits = self.collect(lambda function: bool(regex.search(function.name) or regex.search(function.key)))
        self.add(check, "symbol", hits)
        self.finish(check, {"symbol": ("diff", "only_baseline", "only_candidate")})
        if check.code in ("uncovered", "restricted"):
            check.code = "diff"
            check.notes.append("--require 的正则没有匹配任何符号")
        return check


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------

def function_diff(unit, key, base, cand):
    return list(difflib.unified_diff(base.lines, cand.lines, f"baseline/{unit}.o", f"candidate/{unit}.o",
                                     lineterm="", n=3))


def layout_diff(unit, header, base, cand):
    return list(difflib.unified_diff(base.lines, cand.lines, f"baseline/{unit}.o layout",
                                     f"candidate/{unit}.o layout", lineterm="", n=3))


def describe_entry(results, role, unit, key, state):
    if role == "layout":
        header, index = key
        return f"{md_code(header)}{'' if index == 0 else f' (#{index + 1})'}"
    side = "candidate" if state == "only_candidate" else "baseline"
    function = results[side][unit].functions[key]
    return md_code(function.key)


def entry_cell(results, check, roles):
    lines = []
    for role, unit, key, state in check.entries:
        if role not in roles:
            continue
        suffix = "" if state == "same" else f"（{STATE_TEXT[state]}）"
        lines.append(f"{unit}.o {describe_entry(results, role, unit, key, state)}{suffix}")
    return "<br>".join(lines)


def coverage_cell(results, check):
    item = check.item
    if item is not None and item.kind == "-":
        return "无可比较的代码"
    if check.code == "skipped":
        return f"布局记录 {md_code(item.pattern)}（未启用 --layouts）"
    if not check.entries:
        if check.fallback_used:
            return f"没有匹配 {md_code(item.pattern)} 或回退正则 {md_code(item.fallback)} 的符号"
        return f"没有匹配 {md_code(item.pattern if item else check.pattern)} 的符号"
    parts = []
    if item is not None and item.kind == "inline":
        callers = entry_cell(results, check, ("caller",))
        if callers:
            parts.append("内联进：<br>" + callers)
        copies = entry_cell(results, check, ("self",))
        if copies:
            parts.append("独立符号：<br>" + copies)
    elif item is not None and item.kind == "layout":
        parts.append(entry_cell(results, check, ("layout",)))
    else:
        symbols = entry_cell(results, check, ("symbol",))
        if symbols:
            parts.append(symbols)
    fallback = entry_cell(results, check, ("fallback",))
    if fallback:
        parts.append("内联进（回退正则）：<br>" + fallback)
    return "<br>".join(parts)


def build_reports(context):
    results = context["results"]
    units = context["units"]
    checks = context["checks"]
    required = context["required"]
    diffs = context["diffs"]
    out_lines = []
    report = out_lines.append

    exit_code = context["exit_code"]
    verdict = {EXIT_OK: "**通过**", EXIT_DIFFERENT: "**不通过：有不一致**",
               EXIT_UNCOVERED: "**未完成：没有不一致，但有未覆盖的清单项**"}[exit_code]
    report("# 反汇编对比报告\n")
    report(f"- 结论：{verdict}（退出码 {exit_code}）")
    report(f"- 生成时间：{context['generated_at']}")
    for side in SIDES:
        meta_side = context["meta"]["sides"][side]
        report(f"- {SIDE_TEXT[side]}：树 {md_code(meta_side['tree'])}，构建 {md_code(meta_side['build'])}，"
               f"提交 {md_code(meta_side['commit']['commit'])}，编译器 {md_code(meta_side['compiler']['version'])}")
    objdump = context["meta"]["objdump"]
    report(f"- objdump：{md_code(objdump['path'])}（{objdump['flavor']}，{objdump['version']}），"
           f"参数 {md_code(' '.join(objdump['disassemble_args']))}")
    report(f"- 冻结清单：{md_code(context['meta']['list']['path'])}，{len(checks)} 项，"
           f"改名表 {len(context['meta']['list']['renames'])} 条")
    report(f"- 探针：{md_code(context['meta']['probe']['path'])}（两侧共用当前树的探针源码）")
    if context["layouts"]:
        selected = "，".join(
            f"{unit}.o {context['unit_stats'][unit]['baseline_layout_records_selected']}/"
            f"{context['unit_stats'][unit]['candidate_layout_records_selected']}" for unit in units)
        report(f"- 布局对比：启用（-Xclang -fdump-record-layouts）；layout 项选中的记录数（基线/候选）：{selected}")
    else:
        report("- 布局对比：未启用")
    report("- 编译命令：取各侧 compile_commands.json 中的命令，去掉 LTO/IPO、-Werror 与输出选项，"
           "加 -ffunction-sections -c -o；完整命令见 meta.json")
    for warning in context["warnings"]:
        report(f"- 注意：{warning}")
    report("")

    counts = collections.Counter(check.code for check in checks)
    report("## 汇总\n")
    report("| 项目 | 数量 |")
    report("|---|---|")
    for code in ("ok", "diff", "allowed", "uncovered", "restricted", "skipped", "na"):
        report(f"| 清单项：{STATUS_TEXT[code]} | {counts.get(code, 0)} |")
    if required:
        report(f"| 附加检查（--require）：不一致 | {sum(1 for check in required if check.code == 'diff')} |")
    common = sum(context["unit_stats"][unit]["common"] for unit in units)
    common_diff = sum(context["unit_stats"][unit]["diff"] for unit in units)
    one_side = sum(context["unit_stats"][unit]["only_baseline"] + context["unit_stats"][unit]["only_candidate"]
                   for unit in units)
    report(f"| 两侧共有的符号 | {common} |")
    report(f"| 两侧共有但不一致的符号（清单外的只报告） | {common_diff} |")
    report(f"| 只在一侧出现的符号（只列出） | {one_side} |")
    report(f"| 差异总数（判失败） | {context['failing']} |")
    report("")

    report("## 对比编译单元\n")
    report("| 对比 TU | 源文件 | 基线函数 | 候选函数 | 共有 | 共有且一致 | 共有但不一致 | 仅基线 | 仅候选 |")
    report("|---|---|---|---|---|---|---|---|---|")
    for unit in units:
        stats = context["unit_stats"][unit]
        report(f"| {unit}.o | {md_code(context['unit_sources'][unit])} | {stats['baseline']} | "
               f"{stats['candidate']} | {stats['common']} | {stats['same']} | {stats['diff']} | "
               f"{stats['only_baseline']} | {stats['only_candidate']} |")
    report("")

    report("## 归一化规则\n")
    report("- 去掉地址与注释；函数内跳转目标改为相对函数起点的偏移 `@+0x..`；跳到其他函数且没有重定位的目标写成 "
           "`@<函数>+0x..`。保留立即数与结构体成员偏移。")
    report("- 带重定位的指令：地址操作数改为 `@R`，其后逐条附上 `| <重定位类型> <目标>`；不使用 objdump 对这类操作数的"
           "符号标注（未链接的 Mach-O 目标文件里，`adrp` 等的操作数会被标成任意相邻符号）。")
    report("- 函数名取自符号表：Mach-O `__text` 起点的 `ltmp0` 换成同址的真实函数；demangle 后同名的构造、析构函数变体"
           "按 mangled 名加 `[C1]`、`[C2]`、`[D0]` 等后缀；去掉 Mach-O 上 C 名字的前导 `_`。")
    report("- 重定位目标按符号表 demangle；汇编器局部标号与节符号（`l_.str.3`、`lCPI2_0`、`ltmp4`、`.LC5`、"
           "`CSWTCH.12`、`.rodata+0x40`）去掉编号与偏移，`l_switch.table.*` 只保留类别。")
    report("- LLVM 机器外提函数 `OUTLINED_FUNCTION_<n>` 的编号按整个编译单元计数，改用其归一化指令的哈希命名。")
    report("- 按清单的 `#rename` 表对两侧全部符号名做带词边界的替换，例如 `salias::flow::Message` → "
           "`salias::Message`、`salias::flow::FlowError` → `salias::channel::PublishError`。")
    report("- 去掉函数末尾的 nop 填充。布局记录去掉 `(anonymous at <路径>:<行>:<列>)` 这类源码位置，再套用改名表。")
    report("- 只比较指令与重定位目标，不比较常量池、字符串与跳转表的内容。")
    report("")

    report("## 第一部分：冻结清单项\n")
    report("覆盖列：`symbol` 比较匹配到的独立符号；`inline` 比较被内联进的调用方，另比较按条目名找到的独立副本；"
           "`layout` 比较布局记录；`-` 没有可比较的代码。带回退正则（`|| inline:<正则>`）的项，两侧都没有匹配"
           "覆盖正则的符号时改为比较匹配回退正则、被内联进的调用方，覆盖列写作 `<类别>→回退`。"
           "备注含“允许变更”的项只报告、不判失败。完整的覆盖符号见 coverage.md。\n")
    report("| # | 条目 | 类别 | 来源 | 覆盖 | 对比 TU | 符号或记录（基线/候选/一致） | 结论 |")
    report("|---|---|---|---|---|---|---|---|")
    for index, check in enumerate(checks, 1):
        item = check.item
        base, cand, same = check.count()
        tally = f"{base}/{cand}/{same}" if check.entries else "-"
        units_text = ", ".join(f"{unit}.o" for unit in check.units) or "-"
        kind_text = item.kind + ("→回退" if check.fallback_used else "")
        report(f"| {index} | {md_code(item.name)} | {item.category} | {item.source} | {kind_text} | {units_text} | "
               f"{tally} | {STATUS_TEXT[check.code]} |")
    report("")

    def detail(check):
        report(f"### {check.label}\n")
        if check.item is not None:
            coverage = check.item.kind + ":" + check.item.pattern
            if check.item.fallback:
                coverage += FALLBACK_SEPARATOR + FALLBACK_KIND + ":" + check.item.fallback
            report(f"- 清单第 {check.item.line} 行；覆盖 {md_code(coverage)}")
            report(f"- 备注：{check.item.note}")
        else:
            report(f"- 正则 {md_code(check.pattern)}")
        report(f"- 结论：{STATUS_TEXT[check.code]}")
        for note in check.notes:
            report(f"- 说明：{note}")
        for role, unit, key, state in check.entries:
            report(f"- {ROLE_TEXT[role]} {unit}.o {describe_entry(results, role, unit, key, state)}：{STATE_TEXT[state]}")
        for role, unit, key, state in check.entries:
            if state != "diff":
                continue
            lines = diffs[(role == "layout", unit, key)]
            report(f"\n{ROLE_TEXT[role]} {unit}.o {describe_entry(results, role, unit, key, state)} 的差异：\n")
            report("```diff")
            report("\n".join(lines[:REPORT_DIFF_LINES]))
            if len(lines) > REPORT_DIFF_LINES:
                report(f"... 其余 {len(lines) - REPORT_DIFF_LINES} 行见 diffs.txt")
            report("```")
        report("")

    problems = [check for check in checks if check.code in ("diff", "uncovered")]
    report("### 需要处理的项（不一致、未覆盖）\n")
    if not problems:
        report("无。\n")
    for check in problems:
        detail(check)
    allowed = [check for check in checks if check.item.allowed]
    report("### 允许变更的项（只报告）\n")
    if not allowed:
        report("无。\n")
    for check in allowed:
        detail(check)
    fallback_checks = [check for check in checks if check.fallback_used]
    if fallback_checks:
        report("### 按回退正则覆盖的项\n")
        for check in fallback_checks:
            detail(check)
    if required:
        report("### 附加检查（--require）\n")
        for check in required:
            detail(check)

    report("## 第二部分：两侧都存在的符号\n")
    report("逐函数比较对比单元中两侧都存在的全部函数符号。清单外的差异只报告、不判失败；“清单项”列给出覆盖该符号的"
           "清单条目（含被内联的条目与 --require）。差异全文见 diffs.txt。\n")
    for unit in units:
        stats = context["unit_stats"][unit]
        report(f"### {unit}.o（共有 {stats['common']}，一致 {stats['same']}，不一致 {stats['diff']}）\n")
        report("| 符号 | 指令数（基线/候选） | 结论 | 清单项 |")
        report("|---|---|---|---|")
        for key in context["common"][unit]:
            base = results["baseline"][unit].functions[key]
            cand = results["candidate"][unit].functions[key]
            state = "same" if base.digest == cand.digest else "diff"
            covering = "<br>".join(md_code(label) for label in context["evaluator"].covering.get((unit, key), ()))
            report(f"| {md_code(key)} | {len(base.lines)}/{len(cand.lines)} | {STATE_TEXT[state]} | {covering} |")
        report("")
    report("### 只在一侧出现的符号（只列出，不判失败；清单项匹配到的已在第一部分判定）\n")
    any_one_side = False
    for unit in units:
        for side, keys in (("baseline", context["only"][unit]["baseline"]),
                           ("candidate", context["only"][unit]["candidate"])):
            if not keys:
                continue
            any_one_side = True
            report(f"#### {unit}.o 仅{SIDE_TEXT[side]}（{len(keys)}）\n")
            for key in keys:
                report(f"- {md_code(key)}")
            report("")
    if not any_one_side:
        report("无。\n")
    if context["unparsed"]:
        report("### objdump 输出中未识别的行\n")
        for (side, unit), lines in context["unparsed"].items():
            report(f"- {SIDE_TEXT[side]} {unit}.o：{len(lines)} 行，例如 {md_code(lines[0][:200])}")
        report("")
    return "\n".join(out_lines) + "\n"


def build_coverage(context):
    results = context["results"]
    units = context["units"]
    lines = []
    add = lines.append
    add("# 反汇编覆盖表\n")
    add(f"- 生成时间：{context['generated_at']}；基线提交 "
        f"{md_code(context['meta']['sides']['baseline']['commit']['commit'])}，候选提交 "
        f"{md_code(context['meta']['sides']['candidate']['commit']['commit'])}")
    add(f"- 清单：{md_code(context['meta']['list']['path'])}；布局对比："
        f"{'启用' if context['layouts'] else '未启用（GCC 或未加 --layouts）'}")
    add("- 符号名是归一化后的名字（已套用改名表，构造、析构函数变体带 `[C1]` 等后缀）。覆盖符号后标注（仅基线）、"
        "（仅候选）、（不一致）；没有标注的两侧一致。inline 项列出被内联进的调用方，另列出按条目名找到、"
        "不属于任何 symbol 项的独立副本。清单带回退正则（`|| inline:<正则>`）的项，两侧都没有匹配覆盖正则的符号时"
        "列出匹配回退正则、被内联进的调用方，标为“内联进（回退正则）”。\n")
    add("## 对比编译单元\n")
    add("| 对比 TU | 源文件 | 编译命令取自 | 基线函数 | 候选函数 | 共有 | 共有且一致 |")
    add("|---|---|---|---|---|---|---|")
    for unit in units:
        stats = context["unit_stats"][unit]
        add(f"| {unit}.o | {md_code(context['unit_sources'][unit])} | {md_code(UNIT_BY_NAME[unit].command_of)} | "
            f"{stats['baseline']} | {stats['candidate']} | {stats['common']} | {stats['same']} |")
    add("")

    def table(title, first_column, covering_column, selected):
        add(f"## {title}\n")
        add(f"| {first_column} | 来源 | 对比 TU | {covering_column} | 结论 | 备注 |")
        add("|---|---|---|---|---|---|")
        for check in selected:
            item = check.item
            remark = item.note.split("；", 1)[1] if "；" in item.note else ""
            units_text = ", ".join(f"{unit}.o" for unit in check.units) or "-"
            add(f"| {md_code(item.name)} | {item.source} | {units_text} | {coverage_cell(results, check)} | "
                f"{STATUS_TEXT[check.code]} | {remark.replace('|', '/')} |")
        add("")

    table("附录 A 与需求 4.3 函数", "冻结/被调用函数", "覆盖符号或被内联进的调用方",
          [check for check in context["checks"] if check.item.category == "fn"])
    table("附录 B 结构体布局", "结构体", "布局记录",
          [check for check in context["checks"] if check.item.category == "struct"])
    if context["required"]:
        add("## 附加检查（--require）\n")
        add("| 正则 | 对比 TU | 覆盖符号 | 结论 |")
        add("|---|---|---|---|")
        for check in context["required"]:
            add(f"| {md_code(check.pattern)} | {', '.join(f'{unit}.o' for unit in check.units) or '-'} | "
                f"{coverage_cell(results, check)} | {STATUS_TEXT[check.code]} |")
        add("")
    return "\n".join(lines) + "\n"


def build_hashes(context):
    lines = ["# disasm_compare.py: sha256 of each function's normalized instructions",
             "# columns: side<TAB>unit<TAB>sha256<TAB>instructions<TAB>normalized symbol"]
    for side in SIDES:
        for unit in context["units"]:
            functions = context["results"][side][unit].functions
            for key in sorted(functions):
                function = functions[key]
                lines.append(f"{side}\t{unit}\t{function.digest}\t{len(function.lines)}\t{key}")
    return "\n".join(lines) + "\n"


def build_diffs(context):
    if not context["diffs"]:
        return "无差异。\n"
    chunks = []
    for (is_layout, unit, key), lines in context["diffs"].items():
        title = f"{unit}.o 布局 {key[0]}" + ("" if key[1] == 0 else f" #{key[1] + 1}") if is_layout \
            else f"{unit}.o {key}"
        chunks.append(f"==== {title}\n" + "\n".join(lines) + "\n")
    return "\n".join(chunks)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baseline-tree", required=True, help="v6.2.0 source tree (read only)")
    parser.add_argument("--baseline-build", required=True, help="baseline build dir with compile_commands.json")
    parser.add_argument("--candidate-tree", required=True, help="candidate source tree (read only)")
    parser.add_argument("--candidate-build", required=True, help="candidate build dir with compile_commands.json")
    parser.add_argument("--objdump", default="objdump", help="GNU or LLVM objdump (default: objdump)")
    parser.add_argument("--layouts", action="store_true",
                        help="also compare -Xclang -fdump-record-layouts records (clang only)")
    parser.add_argument("--out", required=True, help="output directory; the only place written")
    parser.add_argument("--list", default=DEFAULT_LIST, help="frozen list (default: %(default)s)")
    parser.add_argument("--probe", default=DEFAULT_PROBE, help="probe source used for both sides (default: %(default)s)")
    parser.add_argument("--units", default=",".join(unit.name for unit in UNITS),
                        help="comma-separated comparison units (default: %(default)s)")
    parser.add_argument("--compiler", help="compiler that replaces argv[0] of both sides' compile commands")
    parser.add_argument("--require", action="append", default=[], metavar="REGEX",
                        help="functions matching REGEX must exist on both sides and be identical (repeatable)")
    parser.add_argument("--baseline-commit", default=DEFAULT_BASELINE_COMMIT,
                        help="commit recorded for the baseline tree (default: %(default)s)")
    parser.add_argument("--candidate-commit", help="commit recorded for the candidate tree (default: from git)")
    parser.add_argument("--jobs", type=int, default=1, help="parallel compile/objdump jobs (default: 1)")
    return parser.parse_args(argv)


def parse_units(text):
    names = [name.strip() for name in text.split(",") if name.strip()]
    unknown = [name for name in names if name not in UNIT_BY_NAME]
    if unknown or not names:
        raise Failure(f"--units: unknown or empty unit list {text!r}; known: "
                      f"{', '.join(unit.name for unit in UNITS)}")
    return [unit.name for unit in UNITS if unit.name in names]


def compare(args):
    started = time.time()
    generated_at = datetime.datetime.now().astimezone().isoformat(timespec="seconds")
    units = parse_units(args.units)
    restricted = len(units) != len(UNITS)
    if args.jobs < 1:
        raise Failure("--jobs must be at least 1")
    trees = {"baseline": os.path.abspath(args.baseline_tree), "candidate": os.path.abspath(args.candidate_tree)}
    builds = {"baseline": os.path.abspath(args.baseline_build), "candidate": os.path.abspath(args.candidate_build)}
    for side in SIDES:
        if not os.path.isdir(trees[side]):
            raise Failure(f"--{side}-tree {trees[side]} is not a directory")
        if not os.path.isdir(builds[side]):
            raise Failure(f"--{side}-build {builds[side]} is not a directory")
    out = os.path.abspath(args.out)
    check_out_dir(out, trees)
    work = os.path.join(out, "work")
    list_path = os.path.abspath(args.list)
    rename_pairs, items = load_list(list_path)
    renames = compile_renames(rename_pairs)
    for pattern in args.require:
        try:
            re.compile(pattern)
        except re.error as error:
            raise Failure(f"--require {pattern!r}: {error}") from None
    probe = os.path.abspath(args.probe)
    if not os.path.isfile(probe):
        raise Failure(f"--probe {probe} does not exist")
    objdump = Objdump(args.objdump)
    for side in SIDES:
        os.makedirs(os.path.join(work, side), exist_ok=True)

    plans, cc_paths = [], {}
    for side in SIDES:
        cc_path, entries = load_compile_commands(builds[side])
        cc_paths[side] = cc_path
        for name in units:
            unit = UNIT_BY_NAME[name]
            entry, count = find_entry(entries, trees[side], unit.command_of, cc_path)
            source = probe if unit.probe else entry_source(entry)
            obj = os.path.join(work, side, unit.name + ".o")
            argv, removed = build_compile_argv(entry, source, obj, args.compiler, args.layouts)
            plans.append(Plan(side, unit, entry, count, argv, removed, source, obj,
                              entry.get("directory") or builds[side], cc_path))
    compiler_cache, compilers = {}, {}
    for plan in plans:
        compilers.setdefault(plan.side, compiler_info(plan.argv[0], compiler_cache))
    if args.layouts:
        for side in SIDES:
            if not compilers[side]["clang"]:
                raise Failure(f"--layouts needs clang; the {side} compiler is {compilers[side]['version']!r}")

    selectors = [item.regex for item in items if item.kind == "layout"]
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = [pool.submit(process_unit, plan, objdump, renames, args.layouts, selectors, work)
                   for plan in plans]
        outcomes = [future.result() for future in futures]
    results = {side: {} for side in SIDES}
    for outcome in outcomes:
        results[outcome.plan.side][outcome.plan.unit.name] = outcome

    warnings = []
    if compilers["baseline"]["version_full"] != compilers["candidate"]["version_full"]:
        warnings.append("两侧编译器版本不同")
    for name in units:
        portable = {}
        for side in SIDES:
            plan = results[side][name].plan
            replacements = sorted({
                (os.path.realpath(probe), "<probe>"), (probe, "<probe>"),
                (os.path.realpath(builds[side]), "<build>"), (builds[side], "<build>"),
                (os.path.realpath(trees[side]), "<tree>"), (trees[side], "<tree>"),
                (os.path.realpath(os.path.join(work, side)), "<work>"), (os.path.join(work, side), "<work>"),
            }, key=lambda pair: -len(pair[0]))
            portable[side] = portable_argv(plan.argv, replacements)
        if portable["baseline"] != portable["candidate"]:
            warnings.append(f"{name}.o 两侧的编译选项不同（路径已替换为 <tree>、<build>）：基线 "
                            f"{md_code(shlex.join(portable['baseline']))}；候选 {md_code(shlex.join(portable['candidate']))}")
        for side in SIDES:
            result = results[side][name]
            if result.leftover_mangled:
                examples = "、".join(md_code(text) for text, _count in result.leftover_mangled.most_common(3))
                warnings.append(f"{SIDE_TEXT[side]} {name}.o 的归一化指令中有 {len(result.leftover_mangled)} 个没有 "
                                f"demangle 的名字（不会套用改名表），例如 {examples}")
            if result.warnings:
                warnings.append(f"{SIDE_TEXT[side]} {name}.o 编译有 {result.warnings} 条警告，见 work/{side}/{name}.compile.txt")
            if result.plan.entry_count > 1:
                warnings.append(f"{SIDE_TEXT[side]} compile_commands.json 中 {UNIT_BY_NAME[name].command_of} "
                                f"有 {result.plan.entry_count} 条命令，取第一条")

    evaluator = Evaluator(results, units, renames, args.layouts, restricted, items)
    checks = [evaluator.evaluate_item(item) for item in items]
    required = [evaluator.evaluate_required(pattern) for pattern in args.require]

    unit_stats, common, only, diffs = {}, {}, {}, collections.OrderedDict()
    for name in units:
        base_functions = results["baseline"][name].functions
        cand_functions = results["candidate"][name].functions
        shared = sorted(set(base_functions) & set(cand_functions))
        different = [key for key in shared if base_functions[key].digest != cand_functions[key].digest]
        common[name] = shared
        only[name] = {"baseline": sorted(set(base_functions) - set(cand_functions)),
                      "candidate": sorted(set(cand_functions) - set(base_functions))}
        unit_stats[name] = {
            "baseline": len(base_functions), "candidate": len(cand_functions), "common": len(shared),
            "same": len(shared) - len(different), "diff": len(different),
            "only_baseline": len(only[name]["baseline"]), "only_candidate": len(only[name]["candidate"]),
            "baseline_instructions": results["baseline"][name].instructions,
            "candidate_instructions": results["candidate"][name].instructions,
        }
        if args.layouts:
            for side in SIDES:
                unit_stats[name][f"{side}_layout_records"] = results[side][name].layout_total
                unit_stats[name][f"{side}_layout_records_selected"] = len(results[side][name].layouts)
        for key in different:
            diffs[(False, name, key)] = function_diff(name, key, base_functions[key], cand_functions[key])
    for check in checks + required:
        for role, unit, key, state in check.entries:
            if state == "diff" and role == "layout" and (True, unit, key) not in diffs:
                diffs[(True, unit, key)] = layout_diff(
                    unit, key, results["baseline"][unit].layout_keys[key], results["candidate"][unit].layout_keys[key])

    failing = sum(1 for check in checks + required if check.code == "diff")
    uncovered = sum(1 for check in checks if check.code == "uncovered")
    exit_code = EXIT_DIFFERENT if failing else (EXIT_UNCOVERED if uncovered else EXIT_OK)
    unparsed = collections.OrderedDict(
        ((side, name), results[side][name].unparsed) for side in SIDES for name in units
        if results[side][name].unparsed)

    def side_meta(side):
        if side == "baseline":
            commit = {"commit": args.baseline_commit, "source": "--baseline-commit"}
        elif args.candidate_commit:
            commit = {"commit": args.candidate_commit, "source": "--candidate-commit"}
        elif os.path.realpath(trees["candidate"]) == os.path.realpath(trees["baseline"]):
            commit = {"commit": args.baseline_commit, "source": "same tree as the baseline"}
        else:
            commit = git_info(trees["candidate"]) or {"commit": "unknown", "source": "not a git work tree root"}
        unit_meta = {}
        for name in units:
            result = results[side][name]
            plan = result.plan
            unit_meta[name] = {
                "source": plan.source,
                "source_sha256": sha256_file(plan.source),
                "compile_command_of": UNIT_BY_NAME[name].command_of,
                "directory": plan.directory,
                "original_command": entry_argv(plan.entry),
                "argv": plan.argv,
                "command": shlex.join(plan.argv),
                "removed_options": plan.removed,
                "compile_seconds": round(result.seconds, 2),
                "compiler_warnings": result.warnings,
                "file_format": result.file_format,
                "functions": len(result.functions),
                "instructions": result.instructions,
                "unparsed_lines": len(result.unparsed),
            }
        return {"tree": trees[side], "build": builds[side], "compile_commands": cc_paths[side], "commit": commit,
                "compiler": {key: value for key, value in compilers[side].items() if key != "clang"},
                "units": unit_meta}

    counts = collections.Counter(check.code for check in checks)
    meta = {
        "tool": "tools/disasm_check/disasm_compare.py",
        "generated_at": generated_at,
        "argv": sys.argv,
        "python": sys.version.split()[0],
        "platform": platform.platform(),
        "machine": platform.machine(),
        "list": {"path": rel_or_abs(list_path), "sha256": sha256_file(list_path), "items": len(items),
                 "items_with_fallback": sum(1 for item in items if item.fallback),
                 "renames": [list(pair) for pair in rename_pairs]},
        "probe": {"path": rel_or_abs(probe), "sha256": sha256_file(probe)},
        "objdump": {"path": objdump.path, "flavor": objdump.flavor, "version": objdump.version,
                    "disassemble_args": objdump.disassemble, "symbol_args": [objdump.symbols, objdump.symbols_demangled]},
        "layouts": bool(args.layouts),
        "units": units,
        "require": args.require,
        "sides": {side: side_meta(side) for side in SIDES},
        "warnings": warnings,
        "result": {
            "exit_code": exit_code, "failing": failing, "uncovered": uncovered,
            "items": {code: counts.get(code, 0) for code in STATUS_TEXT},
            "fallback_used": [check.label for check in checks if check.fallback_used],
            "required": {check.pattern: check.code for check in required},
            "units": unit_stats,
        },
    }
    context = {
        "results": results, "units": units, "checks": checks, "required": required, "diffs": diffs,
        "exit_code": exit_code, "generated_at": generated_at, "meta": meta, "layouts": bool(args.layouts),
        "warnings": warnings, "unit_stats": unit_stats, "common": common, "only": only, "failing": failing,
        "unparsed": unparsed, "evaluator": evaluator,
        "unit_sources": {name: rel_or_abs(results["candidate"][name].plan.source) if UNIT_BY_NAME[name].probe
                         else UNIT_BY_NAME[name].command_of for name in units},
    }
    meta["elapsed_seconds"] = round(time.time() - started, 1)
    write_text(os.path.join(out, "report.md"), build_reports(context))
    write_text(os.path.join(out, "coverage.md"), build_coverage(context))
    write_text(os.path.join(out, "hashes.txt"), build_hashes(context))
    write_text(os.path.join(out, "diffs.txt"), build_diffs(context))
    write_text(os.path.join(out, "meta.json"), json.dumps(meta, ensure_ascii=False, indent=2) + "\n")

    for warning in warnings:
        print(f"disasm_compare: 注意：{warning}")
    restricted_text = f"，--units 限定未比较 {counts['restricted']}" if counts.get("restricted") else ""
    print("disasm_compare: 清单项 {}（一致 {}，不一致 {}，允许变更 {}，未覆盖 {}，未比较 {}，不适用 {}{}）".format(
        len(checks), counts.get("ok", 0), counts.get("diff", 0), counts.get("allowed", 0),
        counts.get("uncovered", 0), counts.get("skipped", 0), counts.get("na", 0), restricted_text))
    fallback_used = [check.label for check in checks if check.fallback_used]
    if fallback_used:
        print(f"disasm_compare: 按回退正则覆盖 {len(fallback_used)} 项：{'、'.join(fallback_used)}")
    if required:
        print(f"disasm_compare: 附加检查 {len(required)}，不一致 {sum(1 for c in required if c.code == 'diff')}")
    for name in units:
        stats = unit_stats[name]
        print(f"disasm_compare: {name}.o 基线 {stats['baseline']}、候选 {stats['candidate']} 个函数，共有 "
              f"{stats['common']}（不一致 {stats['diff']}），仅基线 {stats['only_baseline']}，仅候选 {stats['only_candidate']}")
    print(f"disasm_compare: 报告 {os.path.join(out, 'report.md')}，退出码 {exit_code}")
    print(f"差异总数: {failing}")
    return exit_code


def main(argv=None):
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    args = parse_args(argv)
    try:
        return compare(args)
    except Failure as error:
        print(f"disasm_compare: error: {error}", file=sys.stderr)
        return EXIT_ERROR


if __name__ == "__main__":
    sys.exit(main())
