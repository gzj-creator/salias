"""Exercise the stress suite and verify coverage of each public channel family."""
from pathlib import Path
import subprocess
import sys

exe = Path(sys.argv[1]) / "salias_bench_channel_stress"
output = subprocess.check_output([exe], text=True, timeout=120)
rows = [dict(field.split("=", 1) for field in line.split()[1:])
        for line in output.splitlines() if line.startswith("RESULT ")]
expected = {"fifo_roundtrip_64b", "fifo_4p_64b", "ordered_4p_64b", "ttl_64b",
            "registration", "fanout_copy", "typed_fanout_copy", "latest_message_window",
            "latest_reliable", "latest_checked", "latest_seek"}
for size in (64, 256, 1024):
    expected.update({f"raw_copy_{size}b", f"typed_copy_{size}b"})
for watermark in (50, 90):
    for workload in ("immediate", "idle", "concurrent"):
        expected.add(f"latest_{workload}_{watermark}")
for rd in range(1, 4):
    cases = [r["case"] for r in rows if int(r["round"]) == rd]
    if set(cases) != expected or len(cases) != len(expected):
        raise ValueError(f"incomplete round {rd}: {set(cases) ^ expected}")
if len(rows) != 3 * len(expected) or any(
        int(r["messages"]) <= 0 or float(r["ns_per_msg"]) <= 0 for r in rows):
    raise ValueError("invalid stress suite counters")
print(output, end="")
