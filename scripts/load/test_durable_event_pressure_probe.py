#!/usr/bin/env python3
"""Unit tests for durable_event_pressure_probe.py."""

from __future__ import annotations

import argparse
import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


SCRIPT = Path(__file__).with_name("durable_event_pressure_probe.py")
SPEC = importlib.util.spec_from_file_location("durable_event_pressure_probe", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
probe = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = probe
SPEC.loader.exec_module(probe)


class DurableEventPressureProbeTests(unittest.TestCase):
    def test_parse_pressure_results_extracts_json_lines(self) -> None:
        results = probe.parse_pressure_results(
            'noise\nDURABLE_EVENT_PRESSURE_RESULT {"runs":3,"total_persisted_rows":1503}\n'
        )
        self.assertEqual(results, [{"runs": 3, "total_persisted_rows": 1503}])

    def test_safe_database_name_requires_test_or_smoke(self) -> None:
        self.assertEqual(
            probe.safe_database_name("astra_runtime_test_durable_event_pressure"),
            "astra_runtime_test_durable_event_pressure",
        )
        with self.assertRaises(ValueError):
            probe.safe_database_name("prod")
        with self.assertRaises(ValueError):
            probe.safe_database_name("astra-test")

    def test_build_command_sets_env_and_uses_lib_filter_without_exact(self) -> None:
        args = argparse.Namespace(
            profile="smoke",
            database="astra_runtime_test_durable_event_pressure",
            runs=7,
            text_deltas=1111,
            progress_rows=555,
        )
        command = probe.build_command(args)
        self.assertEqual(command.name, "durable_event_pressure")
        self.assertEqual(command.env["ASTRA_DURABLE_EVENT_PRESSURE_RUNS"], "7")
        self.assertEqual(command.env["ASTRA_DURABLE_EVENT_PRESSURE_PROBE"], "1")
        self.assertEqual(command.env["ASTRA_DURABLE_EVENT_PRESSURE_TEXT_DELTAS"], "1111")
        self.assertEqual(command.env["ASTRA_DURABLE_EVENT_PRESSURE_PROGRESS_ROWS"], "555")
        self.assertIn("durable_run_event_pressure_probe", command.command)
        self.assertIn("--lib", command.command)
        self.assertIn("--nocapture", command.command)
        self.assertNotIn("--exact", command.command)

    def test_build_summary_requires_one_machine_readable_result(self) -> None:
        args = probe.parse_args([])
        result = {"runs": 3, "text_deltas_per_run": 1001, "progress_rows_per_run": 525,
                  "path": "agent_run_events.durable_event_budget"}
        self.assertTrue(
            probe.build_summary(
                args,
                {"returncode": 0, "results": [result]},
            )["ok"]
        )
        self.assertFalse(
            probe.build_summary(
                args,
                {"returncode": 0, "results": []},
            )["ok"]
        )
        self.assertFalse(
            probe.build_summary(
                args,
                {"returncode": 1, "results": [result]},
            )["ok"]
        )

    def test_cli_verifies_reported_runs_against_requested_workload(self) -> None:
        cases = [
            ([], {"runs": 3}, 0),
            ([], {"runs": 1}, 1),
            (["--runs", "7"], {"runs": 7}, 0),
            (["--runs", "7"], {"runs": 3}, 1),
            (["--runs", "1"], {"runs": True}, 1),
            (["--runs", "3"], {"runs": 3.0}, 1),
            ([], {}, 1),
            (["--progress-rows", "1"], {"runs": 3, "progress_rows_per_run": 501}, 1),
            (["--text-deltas", "12"], {"runs": 3, "text_deltas_per_run": 12}, 0),
            ([], {"runs": 3, "text_deltas_per_run": 2}, 1),
            ([], {"runs": 3, "path": "other"}, 1),
        ]
        for options, result, expected_status in cases:
            result = {"path": "agent_run_events.durable_event_budget", "text_deltas_per_run": 1001,
                      "progress_rows_per_run": 525, **result}
            with self.subTest(options=options, result=result):
                with tempfile.TemporaryDirectory() as directory:
                    completed = subprocess.CompletedProcess(
                        args=["cargo"], returncode=0,
                        stdout="DURABLE_EVENT_PRESSURE_RESULT " + json.dumps(result) + "\n",
                        stderr="",
                    )
                    with patch.object(probe.subprocess, "run", return_value=completed) as run:
                        status = probe.main(["--output-dir", directory, *options])
                    summary = json.loads((Path(directory) / "summary.json").read_text())
                    requested = int(options[1]) if "--runs" in options else 3
                    self.assertEqual(run.call_args.kwargs["env"]["ASTRA_DURABLE_EVENT_PRESSURE_RUNS"], str(requested))
                    self.assertEqual(status, expected_status)
                    self.assertEqual(summary["ok"], expected_status == 0)
                    self.assertEqual(summary["expected_workload"]["runs"], requested)
                    self.assertEqual(summary["command"]["results"], [result])
                    self.assertEqual(bool(summary["failures"]), expected_status != 0)
                    if "--progress-rows" in options:
                        self.assertEqual(summary["observed_workload"]["progress_rows_per_run"], 501)

if __name__ == "__main__":
    unittest.main()
