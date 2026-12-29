#!/usr/bin/env python3
"""Unit tests for db_capacity_report.py."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


if __package__:
    from . import db_capacity_report as reporter
else:
    import db_capacity_report as reporter


SCRIPT = Path(__file__).with_name("db_capacity_report.py")


def probe_summary(
    *,
    total: int = 300,
    completed: int = 300,
    failed: int = 0,
    error_codes: dict[str, int] | None = None,
    contract_violations: list[str] | None = None,
    failure_reasons: dict[str, int] | None = None,
    outcomes: dict[str, int] | None = None,
) -> dict[str, object]:
    return {
        "base_url": "http://127.0.0.1:17001",
        "profile": "500-cli" if total >= 500 else "300-cli",
        "total": total,
        "completed": completed,
        "failed": failed,
        "error_codes": error_codes or {},
        "contract_violations": contract_violations or [],
        "failure_reasons": failure_reasons or {},
        "outcomes": outcomes or {"completed": completed},
    }


def slow_summary(
    *,
    slow_sql_count: int = 0,
    pool_wait_count: int = 0,
    pool_wait_by_kind: dict[str, int] | None = None,
    slow_sql_by_summary: dict[str, int] | None = None,
    top_elapsed_secs: float = 0.0,
) -> dict[str, object]:
    top_slow_sql = []
    if top_elapsed_secs > 0:
        top_slow_sql.append({"elapsed_secs": top_elapsed_secs, "summary": "COMMIT"})
    return {
        "slow_sql_count": slow_sql_count,
        "pool_wait_count": pool_wait_count,
        "pool_wait_by_kind": pool_wait_by_kind or {},
        "slow_sql_by_summary": slow_sql_by_summary or {},
        "top_slow_sql": top_slow_sql,
    }


class DbCapacityReportTests(unittest.TestCase):
    def test_structured_pool_timeout_blocks_release(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            probe = root / "summary.json"
            probe.write_text(json.dumps(probe_summary()), encoding="utf-8")
            log = root / "api.log"
            # The resource governor logs the SQLx error separately from its message.
            record = {
                "timestamp": "2026-07-03T05:54:00Z",
                "target": "astra_services::resource_governor",
                "fields": {
                    "message": "failed to record session creation",
                    "error": "pool timed out while waiting for an open connection",
                },
            }
            log.write_text(json.dumps(record) + "\n", encoding="utf-8")
            subprocess.run(
                [sys.executable, str(SCRIPT.with_name("extract_slow_sql.py")),
                 "--log", str(log), "--output-dir", tmp],
                check=True, capture_output=True, text=True,
            )
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--probe-summary", str(probe),
                 "--slow-sql-summary", str(root / "slow-sql-summary.json"), "--require-release-safe"],
                capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
            report = json.loads(result.stdout)
            self.assertFalse(report["release_safe"])
            self.assertEqual(report["verdict"], "db_saturation_boundary")
            self.assertEqual(report["evidence"]["db_pool_wait_by_kind"], {"pool_timeout": 1})

    def check_sql_window(
        self, summaries: list[str], top: int | None, expected_verdict: str, shapes: dict[str, int]
    ) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            log = root / "api.log"
            probe = root / "summary.json"
            probe.write_text(json.dumps(probe_summary()), encoding="utf-8")
            with log.open("w", encoding="utf-8") as handle:
                for summary in summaries:
                    record = {
                        "timestamp": "2026-07-03T05:54:00Z",
                        "fields": {
                            "message": "slow statement: execution time exceeded alert threshold",
                            "summary": summary,
                            "elapsed_secs": 12.5,
                        },
                    }
                    print(json.dumps(record), file=handle)

            args = [sys.executable, str(SCRIPT.with_name("extract_slow_sql.py")),
                    "--log", str(log), "--output-dir", tmp]
            if top is not None:
                args.extend(["--top", str(top)])
            subprocess.run(args, check=True, capture_output=True, text=True)
            slow = root / "slow-sql-summary.json"
            extracted = json.loads(slow.read_text(encoding="utf-8"))
            limit = 30 if top is None else top
            self.assertEqual(len(extracted["slow_sql_by_summary"]), min(limit, len(set(summaries))))
            self.assertEqual(len(extracted["top_slow_sql"]), min(limit, len(summaries)))

            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--probe-summary", str(probe),
                 "--slow-sql-summary", str(slow), "--require-release-safe"],
                check=False, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 1, result.stderr)
            report = json.loads(result.stdout)
            self.assertEqual(report["verdict"], expected_verdict)
            self.assertFalse(report["release_safe"])
            evidence = report["evidence"]
            self.assertEqual(evidence["top_elapsed_secs"], 12.5)
            self.assertEqual(evidence["sql_shape_counts"], shapes)
            self.assertEqual(evidence["distinct_slow_sql_summaries"], len(set(summaries)))

    def test_zero_display_rows_preserve_slow_statement_warning(self) -> None:
        self.check_sql_window(["SELECT 1"], 0, "db_pressure_watch", {"SELECT": 1})

    def test_default_top_does_not_hide_an_infrequent_sql_shape(self) -> None:
        summaries = [f"SELECT id FROM t{i}" for i in range(30)] * 4 + ["COMMIT"]
        self.check_sql_window(summaries, None, "db_saturation_boundary", {"SELECT": 120, "COMMIT": 1})

    def test_clean_sample_is_release_safe(self) -> None:
        report = reporter.build_report(
            probe_summary(total=300, completed=300),
            slow_summary(slow_sql_count=11),
            reporter.Thresholds(),
        )

        self.assertEqual(report["verdict"], "release_safe_capacity_sample")
        self.assertTrue(report["release_safe"])
        self.assertEqual(report["failure_modes"], [])

    def test_release_gate_exact_threshold_boundaries(self) -> None:
        clean = "release_safe_capacity_sample"
        watch = "db_pressure_watch"
        saturated = "db_saturation_boundary"
        broad = {
            "slow_sql_by_summary": {"SELECT x": 30, "SELECT y": 30, "UPDATE x": 20, "UPDATE y": 20},
            "top_elapsed_secs": 10.0,
        }
        cases = (
            ("pool zero", {}, clean),
            ("pool warning", {"pool_wait_count": 1}, watch),
            ("pool below saturation", {"pool_wait_count": 49}, watch),
            ("pool saturation", {"pool_wait_count": 50}, saturated),
            ("pool timeout", {"pool_wait_by_kind": {"pool_timeout": 1}}, saturated),
            ("slow SQL below warning", {"slow_sql_count": 49}, clean),
            ("slow SQL warning", {"slow_sql_count": 50}, watch),
            ("elapsed below warning", {"top_elapsed_secs": 9.99}, clean),
            ("elapsed warning", {"top_elapsed_secs": 10.0}, watch),
            ("broad below saturation", {**broad, "slow_sql_count": 99}, watch),
            ("broad saturation", {**broad, "slow_sql_count": 100}, saturated),
            ("single SQL shape", {**broad, "slow_sql_count": 100,
                "slow_sql_by_summary": {"SELECT a": 25, "SELECT b": 25, "SELECT c": 25, "SELECT d": 25}}, watch),
            ("three distinct SQL", {**broad, "slow_sql_count": 100,
                "slow_sql_by_summary": {"SELECT a": 40, "SELECT b": 30, "UPDATE c": 30}}, watch),
            ("broad below elapsed", {**broad, "slow_sql_count": 100, "top_elapsed_secs": 9.99}, watch),
        )
        for label, fields, expected in cases:
            with self.subTest(case=label):
                report = reporter.build_report(probe_summary(), slow_summary(**fields), reporter.Thresholds())
                self.assertEqual(report["verdict"], expected)
                self.assertEqual(report["release_safe"], expected == clean)

    def test_empty_probe_is_not_release_safe(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "summary.json"
            for sample in ({}, probe_summary(total=0, completed=0)):
                with self.subTest(sample=sample):
                    path.write_text(json.dumps(sample), encoding="utf-8")
                    result = subprocess.run(
                        [sys.executable, str(SCRIPT), "--probe-summary", str(path),
                         "--require-release-safe"],
                        capture_output=True, text=True, check=False,
                    )
                    self.assertEqual(result.returncode, 1)
                    report = json.loads(result.stdout)
                    self.assertFalse(report["release_safe"])
                    self.assertIn("no_probe_requests", report["failure_modes"])
                    self.assertNotEqual(report["verdict"], "release_safe_capacity_sample")

    def test_release_gate_requires_an_explicit_failure_count(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "summary.json"
            for fields, expected_exit in (({}, 1), ({"failed": "0"}, 1), ({"failed": 0}, 0)):
                with self.subTest(fields=fields):
                    sample = {"total": 1, "completed": 1, "contract_violations": [], **fields}
                    path.write_text(json.dumps(sample), encoding="utf-8")
                    result = subprocess.run(
                        [sys.executable, str(SCRIPT), "--probe-summary", str(path),
                         "--require-release-safe"],
                        capture_output=True, text=True, check=False,
                    )
                    self.assertEqual(result.returncode, expected_exit, result.stderr)
                    report = json.loads(result.stdout)
                    self.assertEqual(report["release_safe"], expected_exit == 0)
                    if expected_exit:
                        self.assertIsNone(report["evidence"]["failed"])

    def test_release_gate_requires_well_formed_contract_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "summary.json"
            for value in (None, "bad", {}, [None], [False], [" "], "missing"):
                with self.subTest(value=value):
                    sample = probe_summary()
                    if value == "missing":
                        del sample["contract_violations"]
                    else:
                        sample["contract_violations"] = value
                    path.write_text(json.dumps(sample))
                    result = subprocess.run([sys.executable, str(SCRIPT), "--probe-summary", str(path),
                        "--require-release-safe"], capture_output=True, text=True)
                    self.assertEqual(result.returncode, 1)
                    self.assertIn("invalid_contract_violations", json.loads(result.stdout)["failure_modes"])

    def test_invalid_request_counts_cannot_be_a_clean_baseline(self) -> None:
        for fields in (
            {"total": True}, {"total": 1.5}, {"total": -1},
            {"completed": True}, {"completed": 1.0}, {"completed": -1}, {"completed": 2},
            {"failed": None}, {"failed": False}, {"failed": 0.5},
            {"failed": -1}, {"failed": 1},
        ):
            with self.subTest(fields=fields):
                sample = {"total": 1, "completed": 1, "failed": 0, **fields}
                report = reporter.build_report(sample, None, reporter.Thresholds())
                self.assertFalse(report["release_safe"])
                self.assertEqual(report["verdict"], "contract_or_request_failure")
                self.assertIn("invalid_request_counts", report["failure_modes"])
                self.assertNotIn("clean baseline", reporter.format_markdown(report))

    def test_partial_counts_remain_incomplete(self) -> None:
        sample = probe_summary(total=10, completed=8, failed=1)
        report = reporter.build_report(sample, None, reporter.Thresholds())
        self.assertEqual(report["failure_modes"], ["incomplete_requests"])
        self.assertFalse(report["release_safe"])
        self.assertNotIn("clean baseline", reporter.format_markdown(report))

    def test_pool_timeouts_and_broad_slowdown_are_db_saturation(self) -> None:
        report = reporter.build_report(
            probe_summary(
                total=500,
                completed=454,
                failed=46,
                error_codes={"run_admission_timeout": 46},
                contract_violations=[
                    "run_control_errors:86",
                    "edge_dispatch_error_events:5",
                ],
            ),
            slow_summary(
                slow_sql_count=205,
                pool_wait_count=59,
                pool_wait_by_kind={"acquire_slow": 55, "pool_timeout": 4},
                slow_sql_by_summary={
                    "SELECT run_id, user_id, session_id, ...": 54,
                    "COMMIT": 32,
                    "UPDATE run_display_projections SET status ...": 32,
                    "UPDATE agent_sessions SET event_count ...": 29,
                },
                top_elapsed_secs=50.3,
            ),
            reporter.Thresholds(),
        )

        self.assertEqual(report["verdict"], "db_saturation_boundary")
        self.assertFalse(report["release_safe"])
        self.assertIn("db_saturation", report["failure_modes"])
        self.assertIn("admission_limited", report["failure_modes"])
        self.assertTrue(report["evidence"]["broad_slowdown"])

    def test_network_failure_without_db_pressure_is_harness_failure(self) -> None:
        report = reporter.build_report(
            probe_summary(
                total=300,
                completed=0,
                failed=300,
                failure_reasons={"network:connection closed": 300},
                outcomes={"network": 300},
            ),
            slow_summary(),
            reporter.Thresholds(),
        )

        self.assertEqual(report["verdict"], "external_or_harness_failure")
        self.assertIn("external_or_harness_failure_suspected", report["failure_modes"])
        self.assertFalse(report["release_safe"])

    def test_admission_timeout_is_not_harness_failure(self) -> None:
        report = reporter.build_report(
            probe_summary(
                total=500,
                completed=450,
                failed=50,
                error_codes={"run_admission_timeout": 50},
                failure_reasons={"error_code:run_admission_timeout": 50},
            ),
            slow_summary(),
            reporter.Thresholds(),
        )

        self.assertEqual(report["verdict"], "admission_limited")
        self.assertIn("admission_limited", report["failure_modes"])
        self.assertNotIn("external_or_harness_failure_suspected", report["failure_modes"])

    def test_require_release_safe_returns_nonzero_for_saturation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            probe_path = tmp_path / "summary.json"
            slow_path = tmp_path / "slow-sql-summary.json"
            probe_path.write_text(
                json.dumps(
                    probe_summary(
                        total=500,
                        completed=454,
                        failed=46,
                        error_codes={"run_admission_timeout": 46},
                    )
                ),
                encoding="utf-8",
            )
            slow_path.write_text(
                json.dumps(
                    slow_summary(
                        slow_sql_count=120,
                        pool_wait_count=1,
                        pool_wait_by_kind={"pool_timeout": 1},
                    )
                ),
                encoding="utf-8",
            )

            result = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--probe-summary",
                    str(probe_path),
                    "--slow-sql-summary",
                    str(slow_path),
                    "--require-release-safe",
                ],
                check=False,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )

        self.assertEqual(result.returncode, 1)
        self.assertIn("db_saturation_boundary", result.stdout)


if __name__ == "__main__":
    unittest.main()
