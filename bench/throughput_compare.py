#!/usr/bin/env python3
"""ABBA runs of the throughput benchmarks and a median ns/msg threshold summary.

run        runs salias_fast_ring_compare (--bench fast_ring) or
           salias_fixed_channel_poll_compare (--bench fixed_poll) in the order
           before, after, after, before; each of the four slots invokes the
           benchmark --reps times with the arguments given after "--".  The
           JSON output is rewritten after every invocation and keeps each
           command, its raw stdout and stderr, and the parsed RESULT rows.
summarize  reads JSON written by "run" or by bench/compare.py and prints, per
           case, the median ns/msg of each version, the relative difference
           (after / before - 1) and whether after <= threshold * before.

ns/msg: fast_ring 1e9 / publish_msg_per_sec and fixed_poll 1000 / mmsg_s, per
invocation, then the median per version; bench/compare.py rows give median_ns.
Exit status: 0 success, 1 a case exceeds its threshold (summarize), 2 usage,
input or benchmark error.
"""

import argparse
import collections
import json
import math
import os
from pathlib import Path
import signal
import statistics
import subprocess
import sys

ORDER = ("before", "after", "after", "before")
DEFAULT_THRESHOLD = 1.03
# Benchmarks print 6 significant digits, so a relative 1e-9 only absorbs
# floating-point rounding: a ratio exactly equal to the threshold passes.
TOLERANCE = 1e-9
STDERR_TAIL = 400

Bench = collections.namedtuple("Bench", "metric factor conversion key_fields")
# ns/msg = factor / metric; key_fields name the workload of a RESULT row.
BENCHES = {
    "fast_ring": Bench("publish_msg_per_sec", 1e9, "1e9 / publish_msg_per_sec",
                       ("topology", "payload", "verification")),
    "fixed_poll": Bench("mmsg_s", 1e3, "1000 / mmsg_s", ("mode", "workload")),
}
# Kinds written by bench/compare.py: rows give median_ns and are keyed like its key().
COMPARE_PY_KINDS = ("hotpath", "receiver")
COMPARE_PY_KEY_FIELDS = ("case", "mode", "producers", "sparse", "batch")

Case = collections.namedtuple("Case", "name before after")


class Failure(Exception):
    """An error reported on one line with exit status 2."""


def parse_rows(stdout):
    """Return the name=value fields of every RESULT line, as bench/compare.py reads them."""
    rows = []
    for number, line in enumerate(stdout.splitlines(), 1):
        fields = line.split()
        if not fields or fields[0] != "RESULT":
            continue
        row = {}
        for field in fields[1:]:
            name, separator, value = field.partition("=")
            if not separator or not name:
                raise Failure(f"stdout line {number}: RESULT field {field!r} is not name=value")
            if name in row:
                raise Failure(f"stdout line {number}: RESULT field {name!r} appears twice")
            row[name] = value
        rows.append(row)
    if not rows:
        raise Failure("benchmark stdout has no RESULT line")
    return rows


def positive_field(row, name, kind):
    if name not in row:
        raise Failure(f"RESULT row lacks {name}, required for kind {kind}")
    try:
        value = float(row[name])
    except (TypeError, ValueError):
        raise Failure(f"RESULT field {name}={row[name]!r} is not a number") from None
    if not (math.isfinite(value) and value > 0):
        raise Failure(f"RESULT field {name}={row[name]} is not a finite positive number")
    return value


def measure(kind, rows):
    """Return (workload key, ns/msg) for each RESULT row of one invocation."""
    pairs = []
    for row in rows:
        if kind in BENCHES:
            bench = BENCHES[kind]
            missing = [name for name in bench.key_fields if name not in row]
            if missing:
                raise Failure(f"RESULT row lacks {', '.join(missing)}, required for kind {kind}")
            key = tuple((name, row[name]) for name in bench.key_fields)
            value = bench.factor / positive_field(row, bench.metric, kind)
        else:
            key = tuple((name, row[name]) for name in COMPARE_PY_KEY_FIELDS if name in row)
            if not key:
                raise Failure(f"RESULT row has none of {', '.join(COMPARE_PY_KEY_FIELDS)}")
            value = positive_field(row, "median_ns", kind)
        pairs.append((key, value))
    keys = [key for key, _ in pairs]
    if len(set(keys)) != len(keys):
        raise Failure("two RESULT rows of one run describe the same workload")
    return pairs


def case_name(kind, key):
    return kind + ":" + ",".join(f"{name}={value}" for name, value in key)


def case_names(kind, keys):
    return " ".join(case_name(kind, key) for key in keys)


def summarize_runs(kind, runs):
    """Median ns/msg per workload over the before runs and over the after runs."""
    samples = {}
    first = None
    for index, run in enumerate(runs, 1):
        pairs = measure(kind, run["rows"])
        keys = [key for key, _ in pairs]
        if first is None:
            first = keys
        elif keys != first:
            raise Failure(f"run {index} ({run['version']}) reports {case_names(kind, keys)}, "
                          f"but run 1 reports {case_names(kind, first)}")
        for key, value in pairs:
            samples.setdefault(key, {"before": [], "after": []})[run["version"]].append(value)
    return [Case(case_name(kind, key), statistics.median(values["before"]),
                 statistics.median(values["after"])) for key, values in samples.items()]


def kill_group(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except OSError:
        process.kill()


def execute(command, timeout):
    """Run one invocation in its own session, so that a timeout also kills forked workers.

    Returns (returncode, stdout, stderr); returncode is None after a timeout.
    """
    try:
        process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   encoding="utf-8", errors="replace", start_new_session=True)
    except OSError as error:
        raise Failure(f"cannot execute {command[0]}: {error.strerror or error}") from None
    with process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            kill_group(process)
            stdout, stderr = process.communicate()
            return None, stdout, stderr
        except BaseException:
            kill_group(process)
            raise
    return process.returncode, stdout, stderr


def exit_problem(returncode, stderr, timeout):
    if returncode is None:
        problem = f"benchmark timed out after {timeout:g} s; its process group was killed"
    elif returncode < 0:
        try:
            name = signal.Signals(-returncode).name
        except ValueError:
            name = f"signal {-returncode}"
        problem = f"benchmark was killed by {name}"
    else:
        problem = f"benchmark exited with status {returncode}"
    tail = " | ".join(stderr.strip().splitlines())[-STDERR_TAIL:]
    return problem + (f"; stderr: {tail}" if tail else "")


def executable(path, version):
    resolved = path.resolve()
    if not resolved.is_file() or not os.access(resolved, os.X_OK):
        raise Failure(f"{version} benchmark {path} is not an executable file")
    return resolved


def write_report(path, report):
    path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


def run_command(args, bench_args):
    if not 1 <= args.reps <= 100:
        raise Failure("--reps must be between 1 and 100")
    if not (math.isfinite(args.timeout) and args.timeout > 0):
        raise Failure("--timeout must be a positive number of seconds")
    if args.output.is_dir() or not args.output.parent.is_dir():
        raise Failure(f"--output {args.output} must be a file in an existing directory")
    bench = BENCHES[args.bench]
    executables = {"before": executable(args.before, "before"),
                   "after": executable(args.after, "after")}
    if args.output.resolve() in executables.values():
        raise Failure(f"--output {args.output} would overwrite a benchmark executable")
    report = dict(kind=args.bench, reps=args.reps, order="ABBA", metric=bench.metric,
                  conversion=f"ns_per_msg = {bench.conversion}", bench_args=bench_args,
                  runs=[])
    total = len(ORDER) * args.reps
    first = None
    for slot, version in enumerate(ORDER, 1):
        for rep in range(1, args.reps + 1):
            label = (f"[{len(report['runs']) + 1}/{total}] "
                     f"{version} slot {slot} rep {rep}/{args.reps}")
            command = [str(executables[version]), *bench_args]
            run = dict(version=version, slot=slot, rep=rep, command=command, returncode=None,
                       rows=[], ns_per_msg=[], stdout="", stderr="")
            report["runs"].append(run)
            try:
                run["returncode"], run["stdout"], run["stderr"] = execute(command, args.timeout)
                if run["returncode"] != 0:
                    raise Failure(exit_problem(run["returncode"], run["stderr"], args.timeout))
                run["rows"] = parse_rows(run["stdout"])
                pairs = measure(args.bench, run["rows"])
                keys = [key for key, _ in pairs]
                if first is None:
                    first = keys
                elif keys != first:
                    raise Failure(f"workload {case_names(args.bench, keys)} differs from "
                                  f"run 1 ({case_names(args.bench, first)})")
                run["ns_per_msg"] = [value for _, value in pairs]
            except Failure as error:
                run["error"] = str(error)
                write_report(args.output, report)
                raise Failure(f"{label}: {error}; results so far are in {args.output}") from None
            write_report(args.output, report)
            details = []
            for row, value in zip(run["rows"], run["ns_per_msg"]):
                seconds = f", seconds={row['seconds']}" if "seconds" in row else ""
                details.append(f"{value:.3f} ns/msg ({bench.metric}={row[bench.metric]}{seconds})")
            print(f"{label}: {'; '.join(details)}", flush=True)
    for case in summarize_runs(args.bench, report["runs"]):
        print(f"{case.name}: before {case.before:.3f} ns/msg, after {case.after:.3f} ns/msg "
              f"(median of {2 * args.reps} runs each), diff {case.after / case.before - 1:+.2%}")
    print(f"wrote {args.output}")
    return 0


def describe_versions(versions):
    groups = []
    for version in versions:
        if groups and groups[-1][0] == version:
            groups[-1][1] += 1
        else:
            groups.append([version, 1])
    return ", ".join(f"{version} x{count}" for version, count in groups) or "no runs"


def cases_of(data):
    if not isinstance(data, dict):
        raise Failure("expected a JSON object from throughput_compare.py run or bench/compare.py")
    kind = data.get("kind")
    if kind in BENCHES:
        reps = data.get("reps")
        if type(reps) is not int or reps < 1:
            raise Failure(f"reps must be a positive integer, got {reps!r}")
        expected = [version for version in ORDER for _ in range(reps)]
    elif kind in COMPARE_PY_KINDS:
        expected = list(ORDER)
    else:
        raise Failure(f"unsupported kind {kind!r}; expected one of "
                      f"{', '.join([*BENCHES, *COMPARE_PY_KINDS])}")
    if data.get("order") != "ABBA":
        raise Failure(f"order is {data.get('order')!r}, expected 'ABBA'")
    runs = data.get("runs")
    if not isinstance(runs, list) or not all(isinstance(run, dict) for run in runs):
        raise Failure("runs must be a list of objects")
    for index, run in enumerate(runs, 1):
        if run.get("error"):
            raise Failure(f"run {index} ({run.get('version')}) failed: {run['error']}")
        rows = run.get("rows")
        if not isinstance(rows, list) or not rows or not all(isinstance(row, dict) for row in rows):
            raise Failure(f"run {index} ({run.get('version')}) has no RESULT rows")
    versions = [run.get("version") for run in runs]
    if versions != expected:
        raise Failure(f"incomplete or out-of-order ABBA runs: expected "
                      f"{describe_versions(expected)}, found {describe_versions(versions)}")
    return summarize_runs(kind, runs)


def load_cases(path):
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except OSError as error:
        raise Failure(f"{path}: {error.strerror or error}") from None
    except ValueError as error:
        raise Failure(f"{path}: not a JSON file: {error}") from None
    try:
        return cases_of(data)
    except Failure as error:
        raise Failure(f"{path}: {error}") from None


def threshold_value(text, option):
    try:
        value = float(text)
    except ValueError:
        raise Failure(f"{option}: {text!r} is not a number") from None
    if not (math.isfinite(value) and value >= 1):
        raise Failure(f"{option}: {text} must be an after/before ns/msg ratio >= 1, such as 1.03")
    return value


def markdown_table(header, rows, align):
    widths = [max(map(len, column)) for column in zip(header, *rows)]

    def line(cells):
        padded = (cell.rjust(width) if side == "r" else cell.ljust(width)
                  for cell, width, side in zip(cells, widths, align))
        return "| " + " | ".join(padded) + " |"

    rule = "|" + "|".join("-" * (width + 1) + (":" if side == "r" else "-")
                          for width, side in zip(widths, align)) + "|"
    return "\n".join([line(header), rule, *(line(row) for row in rows)])


def summarize_command(args):
    default = threshold_value(args.threshold, "--threshold")
    overrides = {}
    for name, text in args.case_threshold:
        if name in overrides:
            raise Failure(f"--case-threshold {name} is given more than once")
        overrides[name] = threshold_value(text, f"--case-threshold {name}")
    cases, origin = [], {}
    for path in args.files:
        for case in load_cases(path):
            if case.name in origin:
                raise Failure(f"case {case.name} appears in both {origin[case.name]} and {path}")
            origin[case.name] = path
            cases.append(case)
    unknown = [name for name in overrides if name not in origin]
    if unknown:
        raise Failure(f"--case-threshold names unknown case(s) {', '.join(unknown)}; "
                      f"known cases: {', '.join(origin)}")
    rows, failed = [], []
    for case in cases:
        threshold = overrides.get(case.name, default)
        passed = case.after <= threshold * case.before * (1 + TOLERANCE)
        if not passed:
            failed.append(case.name)
        rows.append([case.name, f"{case.before:.3f}", f"{case.after:.3f}",
                     f"{case.after / case.before - 1:+.2%}",
                     f"{threshold:g}" + ("*" if case.name in overrides else ""),
                     "PASS" if passed else "FAIL"])
    header = ["case", "before ns/msg", "after ns/msg", "diff", "threshold", "verdict"]
    print(markdown_table(header, rows, "lrrrrl"))
    print()
    if overrides:
        print("* per-case threshold from --case-threshold")
    if failed:
        print(f"FAIL: {len(failed)} of {len(cases)} cases exceed their threshold: "
              f"{', '.join(failed)}")
        return 1
    print(f"PASS: {len(cases)} of {len(cases)} cases have after <= threshold x before "
          f"(median ns/msg)")
    return 0


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser(
        "run", help="ABBA-run one throughput benchmark",
        usage="%(prog)s BEFORE AFTER --bench {fast_ring,fixed_poll} [--reps N] "
              "[--timeout SECONDS] --output FILE -- [BENCH_ARG ...]",
        description="Invoke BEFORE and AFTER in the order before, after, after, before, "
                    "--reps times per slot, passing every argument after -- unchanged.")
    run.add_argument("before", type=Path, help="baseline benchmark executable")
    run.add_argument("after", type=Path, help="benchmark executable under test")
    run.add_argument("--bench", required=True, choices=sorted(BENCHES),
                     help="fast_ring: salias_fast_ring_compare; "
                          "fixed_poll: salias_fixed_channel_poll_compare")
    run.add_argument("--reps", type=int, default=11,
                     help="invocations per ABBA slot, 1..100 (default 11)")
    run.add_argument("--timeout", type=float, default=180,
                     help="seconds allowed per invocation (default 180)")
    run.add_argument("--output", type=Path, required=True,
                     help="JSON file, rewritten after every invocation")
    summarize = commands.add_parser(
        "summarize", help="per-case median ns/msg and threshold verdict",
        description="Print a Markdown table with the median ns/msg of each version per case, "
                    "the relative difference and the verdict after <= threshold * before.")
    summarize.add_argument("files", nargs="+", type=Path, metavar="FILE",
                           help="JSON from this script's run or from bench/compare.py")
    summarize.add_argument("--threshold", default=str(DEFAULT_THRESHOLD), metavar="FACTOR",
                           help="largest allowed after/before ns/msg ratio (default 1.03)")
    summarize.add_argument("--case-threshold", nargs=2, action="append", default=[],
                           metavar=("CASE", "FACTOR"),
                           help="threshold for one case, named as in the table; repeatable")
    return parser


def stop(signum, frame):
    """Turn SIGTERM into SystemExit so that the running benchmark is killed first."""
    raise SystemExit(128 + signum)


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    bench_args = []
    if argv[:1] == ["run"] and "--" in argv:
        split = argv.index("--")
        argv, bench_args = argv[:split], argv[split + 1:]
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            signal.signal(signal.SIGTERM, stop)
            return run_command(args, bench_args)
        return summarize_command(args)
    except Failure as error:
        print(f"{parser.prog}: error: {error}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print(f"{parser.prog}: interrupted", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
