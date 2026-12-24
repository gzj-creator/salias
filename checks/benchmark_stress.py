"""Exercise the stress suite and verify coverage of each public channel family."""
from pathlib import Path
import subprocess
import sys

exe = Path(sys.argv[1]) / "salias_bench_channel_stress"


def verify(cases, rounds, *args):
    output = subprocess.check_output([exe, *args], text=True, timeout=120)
    rows = [dict(field.split("=", 1) for field in line.split()[1:])
            for line in output.splitlines() if line.startswith("RESULT ")]
    for rd in range(1, rounds + 1):
        names = [r["case"] for r in rows if int(r["round"]) == rd]
        if set(names) != cases or len(names) != len(cases):
            raise ValueError(f"incomplete round {rd}: {set(names) ^ cases}")
    if len(rows) != rounds * len(cases) or any(
            int(r["messages"]) <= 0 or float(r["ns_per_msg"]) <= 0 for r in rows):
        raise ValueError("invalid stress suite counters")
    return output


expected = {"fifo_roundtrip_64b", "fifo_4p_64b", "ordered_4p_64b", "ttl_64b",
            "registration", "fanout_copy", "typed_fanout_copy", "latest_raw_wrap",
            "latest_checked", "latest_seek"}
for size in (64, 256, 1024):
    expected.update({f"raw_copy_{size}b", f"typed_copy_{size}b"})
for slots in (64, 1024):
    for workload in ("immediate", "idle", "concurrent"):
        expected.add(f"latest_{workload}_{slots}")
print(verify(expected, 3), end="")

workloads = {"fifo", "ordered", "fixed", "latest", "fifo_2p_64b", "ordered_2p_64b",
             "fifo_2p_64b_poll", "ordered_2p_64b_poll", "ordered_2p_64b_batch8_poll"}
verify({f"{workload}_{lifetime}" for workload in workloads
        for lifetime in ("scoped", "persistent")}, 10, "--compare-lifetimes")
print("Scoped and Persistent channel stress comparisons passed")
