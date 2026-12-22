#!/usr/bin/env python3
"""Unit tests for cleanup_pressure_probe.py."""

from __future__ import annotations

import argparse
import contextlib
import importlib.util
import io
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock


SCRIPT = Path(__file__).with_name("cleanup_pressure_probe.py")
SPEC = importlib.util.spec_from_file_location("cleanup_pressure_probe", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
probe = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = probe
SPEC.loader.exec_module(probe)


class CleanupPressureProbeTests(unittest.TestCase):
    def test_parse_pressure_results_extracts_json_lines(self) -> None:
        results = probe.parse_pressure_results(
            'noise\nCLEANUP_PRESSURE_RESULT {"path":"queue","rows_deleted":5}\nmore\n'
        )
        self.assertEqual(results, [{"path": "queue", "rows_deleted": 5}])

    def test_safe_database_name_requires_test_or_smoke(self) -> None:
        self.assertEqual(probe.safe_database_name("astra_test_cleanup"), "astra_test_cleanup")
        with self.assertRaises(ValueError):
            probe.safe_database_name("prod")
        with self.assertRaises(ValueError):
            probe.safe_database_name("astra-test")

    def test_build_commands_sets_rows_and_nocapture(self) -> None:
        args = argparse.Namespace(
            profile="smoke",
            database_base="astra_runtime_test_cleanup_pressure",
            queue_rows=3001,
        )
        commands = probe.build_commands(args)
        self.assertEqual([command.name for command in commands], [
            "agent_message_queue",
        ])
        self.assertEqual(commands[0].env["ASTRA_CLEANUP_PRESSURE_QUEUE_ROWS"], "3001")
        for command in commands:
            self.assertIn("--nocapture", command.command)
            self.assertIn("test", command.database)

    def test_invalid_queue_rows_stop_before_starting_cleanup(self) -> None:
        for rows in ("-1", "0", "1000", str(2**63)):
            with self.subTest(rows=rows), tempfile.TemporaryDirectory() as directory:
                output = Path(directory) / "probe"
                stderr = io.StringIO()
                with (
                    mock.patch.object(probe, "run_command", return_value={"returncode": 1}) as run,
                    contextlib.redirect_stdout(io.StringIO()),
                    contextlib.redirect_stderr(stderr),
                    self.assertRaises(SystemExit) as raised,
                ):
                    probe.main(["--queue-rows", rows, "--output-dir", str(output)])
                self.assertEqual(raised.exception.code, 2)
                self.assertIn("--queue-rows", stderr.getvalue())
                run.assert_not_called()
                self.assertFalse(output.exists())

    def test_queue_rows_preserve_profiles_and_rust_boundaries(self) -> None:
        for options, expected in [
            ([], "2005"),
            (["--profile", "pressure"], "10000"),
            (["--queue-rows", "1001"], "1001"),
            (["--queue-rows", str(2**63 - 1)], str(2**63 - 1)),
        ]:
            with self.subTest(options=options):
                command, = probe.build_commands(probe.parse_args(options))
                self.assertEqual(command.env["ASTRA_CLEANUP_PRESSURE_QUEUE_ROWS"], expected)

    def test_summary_requires_a_completed_measurement(self) -> None:
        args = argparse.Namespace(profile="smoke", database_base="astra_test_cleanup")
        measurement = {"path": "queue", "rows_deleted": 5}
        args.queue_rows = None
        for results in [
            [],
            [{"returncode": 0, "results": []}],
            [{"returncode": 0, "results": [measurement]}],
        ]:
            with self.subTest(results=results):
                self.assertFalse(probe.build_summary(args, results)["ok"])

    def test_summary_checks_the_reported_cleanup_workload(self) -> None:
        for options, rows in [
            ([], 2005),
            (["--profile", "pressure"], 10000),
            (["--queue-rows", "3010"], 3010),
        ]:
            args = probe.parse_args(options)
            measurement = {
                "path": "agent_message_queue.expired",
                "rows_inserted": rows,
                "rows_deleted": rows,
                "remaining_queue_rows": 0,
                "remaining_delivery_rows": 0,
            }
            for exit_code, results in [(1, [measurement]), (0, [measurement, measurement])]:
                command = {"returncode": exit_code, "results": results}
                self.assertFalse(probe.build_summary(args, [command])["ok"])
            for changes, expected in [
                ({}, True),
                ({"rows_inserted": rows - 1, "rows_deleted": rows - 1}, False),
                ({"rows_deleted": rows - 1}, False),
                ({"remaining_queue_rows": 1}, False),
                ({"remaining_delivery_rows": 1}, False),
                ({"remaining_delivery_rows": False}, False),
                ({"rows_inserted": float(rows)}, False),
                ({"path": "other"}, False),
            ]:
                with self.subTest(options=options, changes=changes):
                    result = {"returncode": 0, "results": [{**measurement, **changes}]}
                    self.assertEqual(probe.build_summary(args, [result])["ok"], expected)

    def test_build_summary_marks_any_failed_command_not_ok(self) -> None:
        args = probe.parse_args([])
        measurement = {
            "path": "agent_message_queue.expired",
            "rows_inserted": 2005,
            "rows_deleted": 2005,
            "remaining_queue_rows": 0,
            "remaining_delivery_rows": 0,
        }
        first = {"name": "a", "returncode": 0, "results": [measurement]}
        second = {"name": "b", "returncode": 1, "results": [measurement]}
        self.assertTrue(probe.build_summary(args, [first])["ok"])
        summary = probe.build_summary(args, [first, second])
        self.assertFalse(summary["ok"])


if __name__ == "__main__":
    unittest.main()
