#!/usr/bin/env python3
"""Regression tests for experiment isolation, aggregation and scheduler evidence."""

import copy
import subprocess
import unittest
from unittest.mock import Mock, patch

from analyze_switches import correlate, parse_switches
from diagnose_design import stop_worker, summarize


class DesignDiagnosticsTests(unittest.TestCase):
    def test_summary_does_not_pool_rounds_or_profiles(self):
        record = dict(variant="baseline", origin="attempt", rate=1000000, payload=64,
                      phase="measured", profiled=False,
                      result={f"latency_{m}_ns": "100" for m in ("p50", "p99", "p999", "max")})
        second = copy.deepcopy(record)
        second["result"]["latency_p999_ns"] = "1000"
        profiled = {**record, "profiled": True}
        warmup = {**record, "phase": "warmup"}
        rows = summarize([record, second, profiled, warmup])
        self.assertEqual(rows[0]["rounds"], 2)
        self.assertEqual(rows[0]["p999"], dict(median_ns=550, min_ns=100, max_ns=1000))

    def test_summary_separates_scheduler_and_priority(self):
        record = dict(variant="baseline", origin="planned", rate=1000000, payload=64,
                      phase="measured", profiled=False,
                      result={f"latency_{m}_ns": "100" for m in ("p50", "p99", "p999", "max")})
        rows = summarize([record, {**record, "scheduler": "fifo-workers", "fifo_priority": 1},
                          {**record, "scheduler": "fifo-workers", "fifo_priority": 2}])
        self.assertEqual(len(rows), 3)

    def test_switch_correlation_uses_integer_monotonic_time(self):
        text = """ trace  123 [001] 84743.150012: PERF_RECORD_SWITCH OUT preempt
 trace  123 [001] 84743.150216: PERF_RECORD_SWITCH IN
 trace  456 [003] 84743.150001: PERF_RECORD_SWITCH OUT
 trace  456 [003] 84748.150001: PERF_RECORD_SWITCH IN
"""
        spans, cpus = parse_switches(text)
        self.assertEqual(spans[0]["off_cpu_ns"], 204000)
        self.assertEqual(cpus["123"], {1})
        event = dict(send_ns=84743150010983, receive_ns=84743150221080, latency_ns=210097)
        rows = correlate([event], spans)
        self.assertEqual(len(rows[0]["overlaps"]), 1)
        self.assertEqual(rows[0]["overlaps"][0]["overlap_ns"], 204000)

    @patch("diagnose_design.subprocess.run")
    def test_privileged_cleanup_targets_only_owned_process_group(self, run):
        run.return_value = Mock(returncode=0)
        process = Mock(pid=123456)
        process.wait.side_effect = [subprocess.TimeoutExpired("perf", 3), 0]
        stop_worker(process, privileged=True)
        self.assertEqual([call.args[0] for call in run.call_args_list], [
            ["sudo", "-n", "kill", "-TERM", "--", "-123456"],
            ["sudo", "-n", "kill", "-KILL", "--", "-123456"],
        ])

    @patch("diagnose_design.harness.stop")
    def test_plain_cleanup_does_not_request_privilege(self, stop):
        process = Mock()
        stop_worker(process)
        stop.assert_called_once_with(process)


if __name__ == "__main__":
    unittest.main()
