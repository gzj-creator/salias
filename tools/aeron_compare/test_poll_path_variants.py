#!/usr/bin/env python3
"""复核历史轮询数据的文件、计数和采样范围。"""

import copy
from contextlib import redirect_stdout
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest

from export_poll_path_evidence import export


class PollEvidenceTests(unittest.TestCase):
    def fixture(self, root):
        source = root / "input"
        dataset = source / "screen"
        dataset.mkdir(parents=True)
        raw = dataset / "one.stdout"
        binary = source / "test-binary"
        binary.write_bytes(b"fixture binary")
        row = dict(variant="baseline", origin="attempt", rate=1000000, payload=64,
                   duration_s=2, phase="measured", profiled=False,
                   result=dict(published="2000000", delivered="2000000", latency_samples="125000",
                               **{f"latency_{metric}_ns": "100" for metric in ("p50", "p99", "p999", "max")}),
                   stdout=str(raw), command=[str(binary)],
                   binary_sha256=hashlib.sha256(binary.read_bytes()).hexdigest(),
                   min_mem_available_kib=1500 * 1024,
                   resources={"memory.events": "high 0\nmax 0\noom 0\noom_kill 0"})
        raw.write_text("RESULT " + " ".join(f"{key}={value}" for key, value in row["result"].items()) + "\n")
        row["stdout_sha256"] = hashlib.sha256(raw.read_bytes()).hexdigest()
        return source, dataset / "results.jsonl", row

    def test_profiles_and_warmup_are_not_performance_population(self):
        with tempfile.TemporaryDirectory() as directory, redirect_stdout(io.StringIO()):
            root = Path(directory)
            source, path, row = self.fixture(root)
            rows = [row, {**row, "phase": "warmup"}, {**row, "profiled": True}]
            path.write_text("".join(json.dumps(item) + "\n" for item in rows))
            manifest = export(source, root / "output")
            self.assertEqual(manifest["unprofiled_measured_runs"], 1)
            self.assertEqual(manifest["unprofiled_measured_messages"], 2000000)
            self.assertEqual(manifest["unprofiled_measured_samples"], 125000)
            self.assertEqual(manifest["groups"]["screen"][0]["rounds"], 1)

    def test_reject_tamper_count_and_pressure(self):
        for mutation in ("hash", "count", "pressure", "quantile", "binary"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                source, path, row = self.fixture(root)
                row = copy.deepcopy(row)
                if mutation == "hash":
                    Path(row["stdout"]).write_text("tampered\n")
                elif mutation == "count":
                    row["result"]["delivered"] = "1"
                elif mutation == "pressure":
                    row["resources"]["memory.events"] = "high 1"
                elif mutation == "quantile":
                    row["result"]["latency_p50_ns"] = "1"
                else:
                    Path(row["command"][0]).write_bytes(b"changed binary")
                path.write_text(json.dumps(row) + "\n")
                with self.assertRaises(ValueError):
                    export(source, root / "output")


if __name__ == "__main__":
    unittest.main()
