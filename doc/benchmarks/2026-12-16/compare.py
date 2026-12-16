#!/usr/bin/env python3
"""Run identical two-process RTT and streaming workloads on v6.2.1, this tree and Aeron."""
import argparse
import hashlib
import importlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import zipfile

ROOT = Path(__file__).resolve().parents[3]
ARCHIVE = ROOT / "doc/benchmarks/2026-12-14/ipc-profiles.zip"
DIGEST = "ca80ad710c3679dbc6e686c5238d7de851ce73d67968ae4728603484282b3d22"
BASE = "b4ed95dd9410f557f1d40f9be5b314c3d38d70e4"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def prepare_sources(bundle, work, baseline):
    """Adapt only the Salias endpoint/configuration calls in the archived harness."""
    common = (bundle / "common.hpp").read_text()
    start = common.index("#ifdef LOW_LATENCY")
    end = common.index("struct Measurements", start)
    common = common[:start] + """template <salias::Mode M>
using ChannelFor = salias::Channel<M>;
template <class Channel>
void check_window(const Channel& ch) {
#ifdef BASELINE
  check(ch.capacity() == size_t(c.cap), "unexpected Salias capacity");
#else
  check(ch.publication_window() == size_t(c.window), "unexpected Salias publication window");
#endif
}
template <unsigned Chunk, unsigned Limit, class Subscriber, class Handler>
size_t drain_messages(Subscriber& sub, Handler handler) {
#ifdef BASELINE
  return sub.poll(Limit, handler);
#else
  return sub.template poll<Chunk, Limit>(handler);
#endif
}
""" + common[end:]
    (work / "common.hpp").write_text(common)
    for client in ("stream", "mean"):
        source = (bundle / (client + ".cpp")).read_text()
        source = source.replace("Mode::OrderedFanout", "Mode::OrderedMpmc")
        source = source.replace("Mode::FifoFanout", "Mode::FifoMpmc")
        source = source.replace("    check_endpoint(pub);\n", "").replace("    check_endpoint(sub);\n", "")
        if baseline:
            source = source.replace("claim->commit();", "pub.commit(std::move(*claim));")
        else:
            source = source.replace("salias::Config cfg;", """salias::Config cfg;
#ifdef LOW_LATENCY
    cfg.profile = salias::Profile::LowLatency;
#endif""")
            source = source.replace("->publisher();", "->publisher().value();")
            source = source.replace("->subscriber();", "->subscriber().value();")
            source = source.replace("claim->commit();", 'check(bool(pub.commit(std::move(*claim))), "commit");')
            source = source.replace("pub.offer(std::span", "pub.send(std::span")
            source = source.replace("if (out && *out) return ok;", "if (out) return ok;")
        (work / (client + ".cpp")).write_text(source)


def build(work):
    if digest(ARCHIVE) != DIGEST:
        raise ValueError("Unexpected workload archive")
    with zipfile.ZipFile(ARCHIVE) as archive:
        for name in ("probes.py", "final/clock-cost.cpp", "final/driver.py", "final/matrix.py",
                     "final/common.hpp", "final/mean.cpp", "final/stream.cpp"):
            archive.extract(name, work)
    sys.path.insert(0, str(work))
    probes = importlib.import_module("probes")
    bundle = work / "final"
    for name in ("driver.py", "matrix.py", "clock-cost.cpp"):
        shutil.copyfile(bundle / name, work / name)
    probes.prepare_aeron(ROOT, work)
    base = work / "baseline"
    base.mkdir()
    raw = subprocess.check_output(["git", "archive", BASE, "src/*.cpp", "src/*.hpp"], cwd=ROOT)
    subprocess.run(["tar", "xf", "-", "-C", base], input=raw, check=True)
    prepare_sources(bundle, work, True)
    probes.build(base, base, {x + "-v621": (x, ["-DBASELINE"]) for x in ("stream", "mean")}, work)
    prepare_sources(bundle, work, False)
    flags = {"t": [], "l": ["-DLOW_LATENCY"], "tc": ["-DCALLBACK"],
             "lc": ["-DLOW_LATENCY", "-DCALLBACK"]}
    targets = {x + "-" + tag: (x, opts) for tag, opts in flags.items() for x in ("stream", "mean")}
    targets["clock-cost"] = ("clock-cost", [])
    probes.build(work / "merged", ROOT, targets, work)
    binaries = ["aeron/binaries/aeronmd", "mean-v621", "stream-v621", *targets]
    return {p: digest(work / p) for p in binaries}


def plan(matrix, smoke):
    matrix.JOBS.clear()
    tags = ("v621", "t", "tc", "l", "lc", "a")
    single = ("v621", "t", "l", "a")
    for window, limit in ((8192, 8), (matrix.BIG, 64)):
        matrix.add(f"fifo{limit}", win=window, poll=limit, n=5_000_000, stride=0,
                   tags=tags, rounds=8)
    matrix.add("ordered64", mode="ordered", win=matrix.BIG, poll=64, n=3_000_000,
               stride=0, tags=tags, rounds=8)
    matrix.add("fanout", s=4, n=2_000_000, stride=0, tags=tags, rounds=8)
    matrix.add("mixed", op="mixoffer", size=4096, win=matrix.BIG, poll=64, n=400_000,
               stride=0, tags=single, rounds=8)
    for mode in ("claim", "single"):
        matrix.add("rtt_" + mode, kind="mean", op=mode, p=1, s=1, n=500_000,
                   warm=50_000, stride=0, tags=tags, rounds=8)
    if smoke:
        for case in matrix.JOBS.values():
            case.update(rounds=1, n=40_000, warm=10_000)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    if not __debug__:
        parser.error("Python assertions are required for validation")
    if not set(range(1, 12)) <= os.sched_getaffinity(0):
        parser.error("Workload uses logical CPUs 1 through 11")
    with tempfile.TemporaryDirectory(prefix="salias-paired-") as temp:
        work = Path(temp)
        binaries = build(work)
        metadata = dict(baseline=BASE, archive=DIGEST, binaries=binaries,
                        sources={str(p.relative_to(ROOT)): digest(p)
                                 for p in sorted((ROOT / "src").rglob("*")) if p.is_file()},
                        tool=subprocess.check_output(["mcpp", "--version"], text=True).strip(),
                        kernel=os.uname().release)
        (out / "inputs.json").write_text(json.dumps(metadata, indent=2) + "\n")
        matrix = importlib.import_module("matrix")
        plan(matrix, args.smoke)
        for stage in ("before", "after"):
            (out / f"clock-{stage}.txt").write_bytes(subprocess.check_output([work / "clock-cost"]))
            if stage == "before":
                matrix.run(out / "runs.jsonl", False, skip_load_check=args.smoke)
        os.chdir(ROOT)


if __name__ == "__main__":
    main()
