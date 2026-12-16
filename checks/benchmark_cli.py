"""Check the Linux IPC tools' argument boundaries and full verification counts."""
import subprocess
import sys
from pathlib import Path

bin_dir = Path(sys.argv[1])
fast = bin_dir / "salias_fast_ring_compare"
paced = bin_dir / "salias_fast_ring_latency"
fixed = bin_dir / "salias_fixed_channel_poll_compare"
ipc = bin_dir / "salias_ipc_compare"


def run(exe, *args, invalid=False):
    proc = subprocess.run([exe, *args], capture_output=True, text=True, timeout=15)
    if invalid:
        if proc.returncode != 2 or "RESULT " in proc.stdout:
            raise ValueError(f"Accepted invalid options: {exe.name} {args}: {proc.stdout}")
        return
    proc.check_returncode()
    [line] = [row for row in proc.stdout.splitlines() if row.startswith("RESULT ")]
    return dict(part.split("=", 1) for part in line.split()[1:])


for program in (fast, paced):
    for flag, value in (("--cpu-base", "-2"), ("--cpu-stride", "4294967297"),
                        ("--payload", "64X")):
        run(program, flag, value, invalid=True)
run(fast, "--messages", "7more", invalid=True)
run(fast, "--messages", "18446744073709551615", "--topology", "mpmc", invalid=True)
run(paced, "--seconds", "4294967297", invalid=True)
run(paced, "--rate", "3", "--topology", "mpsc", invalid=True)
run(fixed, "--messages", "-1", invalid=True)
run(fixed, "--poll-batch", "7", invalid=True)
for flags in (("--poll-limit", "0"), ("--poll-chunk", "3"), ("--producers", "4294967297"),
              ("--messages", "0"), ("--publish-path", "callback", "--batch-size", "2")):
    run(ipc, *flags, invalid=True)
for topology, participants in (("spsc", 1), ("mpsc", 2), ("spmc", 2), ("mpmc", 4)):
    for verification in ("none", "full"):
        row = run(fast, "--messages", "4097", "--topology", topology, "--verify", verification)
        expected = 4097 * participants
        if int(row["delivered"]) != expected or int(row["verified"]) != (
                expected if verification == "full" else 0):
            raise ValueError(f"Wrong delivery counts: {row}")
for invalid in (("--payload", "128"), ("--producers", "3"), ("--consumers", "3"),
                ("--profile", "low-latency"), ("--publish-path", "claim"), ("--batch-size", "2"),
                ("--publication-window", "512"), ("--poll-limit", "32"), ("--capacity", "4096")):
    run(ipc, "--scenario", "fixed", *invalid, invalid=True)
for producers, consumers in ((1, 1), (2, 1), (1, 2), (2, 2)):
    for size in (64, 256):
        row = run(ipc, "--scenario", "fixed", "--messages", "17011", "--verify", "full",
                  "--payload", str(size), "--producers", str(producers), "--consumers", str(consumers))
        expected = 17011 * producers * consumers
        if (row["scenario"] != "fixed" or row["publish_path"] != "callback" or
                int(row["verified"]) != expected or int(row["delivered"]) != expected):
            raise ValueError(f"FixedChannel verification failed: {row}")

for profile in ("throughput", "low-latency"):
    for path in ("send", "claim", "callback"):
        row = run(ipc, "--messages", "4097", "--producers", "2", "--consumers", "2",
                  "--profile", profile, "--publish-path", path, "--verify", "full")
        if row["profile"] != profile or int(row["verified"]) != 4097 * 4:
            raise ValueError(f"Wrong profile or count: {row}")
print("IPC CLI arguments, profiles, publication paths and delivery counts passed")
