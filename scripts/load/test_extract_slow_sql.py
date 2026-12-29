#!/usr/bin/env python3
"""Unit tests for extract_slow_sql.py."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
import tempfile
import unittest
from io import StringIO
from pathlib import Path
from unittest.mock import patch


SCRIPT = Path(__file__).with_name("extract_slow_sql.py")
SPEC = importlib.util.spec_from_file_location("extract_slow_sql", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
extractor = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = extractor
SPEC.loader.exec_module(extractor)


class ExtractSlowSqlTests(unittest.TestCase):
    def test_pool_waits_match_structured_errors_once_per_record(self) -> None:
        timeout = "pool timed out while waiting for an open connection"
        fields = [
            {"message": timeout, "error": timeout},
            {"message": "write failed", "error": f"DB query: {timeout}"},
            {"error": timeout},
            {"message": "write failed", "error": {"detail": timeout}},
            {"message": "write failed", "error": "unrelated", "request_id": timeout},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "api.log"
            records = ({"timestamp": "2026-07-03T05:54:00Z", "fields": row} for row in fields)
            log.write_text("".join(json.dumps(row) + "\n" for row in records), encoding="utf-8")
            report = extractor.build_report(log, None, None, 0.0)
        self.assertEqual(report.summary(10)["pool_wait_by_kind"], {"pool_timeout": 3})
        self.assertEqual(report.pool_wait_rows[1].message, "write failed")

    def test_reads_only_one_record_before_yielding(self) -> None:
        first = '{"timestamp":"2026-07-03T05:53:00Z"}\n'
        stream = StringIO(first + "{}\n")
        with patch.object(Path, "open", return_value=stream):
            records = extractor.iter_json_log_records(Path("api_server.log"))
            self.assertEqual(next(records), {"timestamp": "2026-07-03T05:53:00Z"})
            self.assertEqual(stream.tell(), len(first))
            self.assertEqual(list(records), [{}])

    def test_counts_lines_outside_the_window(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "api_server.log"
            old = {"timestamp": "2026-07-03T05:53:00Z"}
            log_path.write_text(
                json.dumps(old) + "\n  \ninvalid\n[]\n{}\n", encoding="utf-8"
            )

            report = extractor.build_report(
                log_path,
                extractor.parse_timestamp("2026-07-03T05:54:00Z"),
                end=None,
                min_elapsed_secs=0.0,
            )

        self.assertEqual(report.json_records, 2)
        self.assertEqual(report.skipped_lines, 2)
        self.assertEqual(report.slow_sql_rows, [])
        self.assertEqual(report.pool_wait_rows, [])

    def test_build_report_extracts_slow_sql_and_pool_waits(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log_path = Path(tmp) / "api_server.log"
            log_path.write_text(
                "\n".join(
                    [
                        "plain startup line",
                        json.dumps(
                            {
                                "timestamp": "2026-07-03T05:53:00Z",
                                "level": "WARN",
                                "target": "sqlx::query",
                                "fields": {
                                    "message": extractor.SLOW_SQL_MESSAGE,
                                    "summary": "SELECT old",
                                    "db.statement": "SELECT 1",
                                    "elapsed_secs": 9.0,
                                },
                            }
                        ),
                        json.dumps(
                            {
                                "timestamp": "2026-07-03T05:54:00Z",
                                "level": "WARN",
                                "target": "sqlx::query",
                                "fields": {
                                    "message": extractor.SLOW_SQL_MESSAGE,
                                    "summary": "UPDATE agent_runs SET total_prompt_tokens ...",
                                    "db.statement": "\nUPDATE agent_runs\n SET total_prompt_tokens = ?\n",
                                    "elapsed_secs": 30.5,
                                    "rows_affected": 1,
                                    "rows_returned": 0,
                                },
                                "span": {
                                    "request_id": "req-1",
                                    "http.route": "/chat/stream",
                                },
                            }
                        ),
                        json.dumps(
                            {
                                "timestamp": "2026-07-03T05:54:01Z",
                                "level": "WARN",
                                "target": "sqlx::pool::acquire",
                                "fields": {
                                    "message": (
                                        "acquired connection, but time to acquire exceeded slow threshold"
                                    ),
                                    "aquired_after_secs": 2.5,
                                },
                            }
                        ),
                        json.dumps(
                            {
                                "timestamp": "2026-07-03T05:54:02Z",
                                "level": "ERROR",
                                "target": "astra.agent",
                                "fields": {
                                    "message": (
                                        "failed to persist core events: "
                                        "pool timed out while waiting for an open connection"
                                    ),
                                },
                                "spans": [{"request_id": "req-2", "http.route": "/chat/stream"}],
                            }
                        ),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )

            report = extractor.build_report(
                log_path,
                extractor.parse_timestamp("2026-07-03T05:53:59Z"),
                extractor.parse_timestamp("2026-07-03T05:54:03Z"),
                min_elapsed_secs=1.0,
            )
            output_dir = Path(tmp) / "out"
            extractor.write_report(report, output_dir, top=10)

            slow_tsv = (output_dir / "slow-sql.tsv").read_text(encoding="utf-8")
            pool_tsv = (output_dir / "db-pool-waits.tsv").read_text(encoding="utf-8")
            summary = json.loads((output_dir / "slow-sql-summary.json").read_text(encoding="utf-8"))

        self.assertEqual(report.skipped_lines, 1)
        self.assertEqual(len(report.slow_sql_rows), 1)
        self.assertEqual(len(report.pool_wait_rows), 2)
        self.assertIn("UPDATE agent_runs SET total_prompt_tokens = ?", slow_tsv)
        self.assertIn("req-1", slow_tsv)
        self.assertIn("acquire_slow", pool_tsv)
        self.assertIn("pool_timeout", pool_tsv)
        self.assertEqual(summary["slow_sql_count"], 1)
        self.assertEqual(summary["pool_wait_by_kind"], {"acquire_slow": 1, "pool_timeout": 1})

    def test_cli_keeps_multiline_log_fields_in_one_tsv_row(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "api.log"
            out = Path(tmp) / "out"
            row = {"timestamp": "2026-07-03T05:54:00Z", "fields": {
                "message": extractor.SLOW_SQL_MESSAGE,
                "elapsed_secs": 2,
                "summary": "SELECT id\r\nFROM items",
                "error": "pool timed out while waiting for an open connection",
                "db.statement": "SELECT id\r\nFROM items\rWHERE\tactive = 1",
            }}
            row["span"] = {"request_id": "user\tquery", "http.route": "a\rb"}
            log.write_text(json.dumps(row) + "\n", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--log", str(log), "--output-dir", str(out)],
                check=True, capture_output=True, text=True,
            )
            for filename, width in (("slow-sql.tsv", 8), ("slow-sql-counts.tsv", 2), ("db-pool-waits.tsv", 8)):
                lines = (out / filename).read_text(encoding="utf-8").splitlines()
                self.assertEqual(len(lines), 1, filename)
                self.assertEqual(len(lines[0].split("\t")), width, filename)
            columns = (out / "slow-sql.tsv").read_text(encoding="utf-8").rstrip("\n").split("\t")
            self.assertEqual(columns[-1], "SELECT id FROM items WHERE active = 1")
            self.assertEqual(json.loads(result.stdout)["top_slow_sql"][0]["statement"], columns[-1])

    def test_cli_writes_finite_durations_to_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "api.log"
            out = Path(tmp) / "out"
            rows = [
                {"timestamp": "2026-07-03T05:54:00Z", "fields": {
                    "message": extractor.SLOW_SQL_MESSAGE, "elapsed_secs": value,
                }}
                for value in ("NaN", "Infinity", "1e999", True, "2.5", 0)
            ]
            rows.append({"timestamp": "2026-07-03T05:54:01Z", "fields": {
                "message": "acquired connection, but time to acquire exceeded slow threshold",
                "acquired_after_secs": "Infinity",
            }})
            log.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--log", str(log), "--output-dir", str(out)],
                check=True, capture_output=True, text=True,
            )
            report = json.loads(result.stdout)
            self.assertEqual(report["slow_sql_count"], 2)
            self.assertEqual([r["elapsed_secs"] for r in report["top_slow_sql"]], [2.5, 0])
            self.assertEqual(report, json.loads((out / "slow-sql-summary.json").read_text()))
            self.assertEqual(report["pool_wait_count"], 1)
            self.assertEqual((out / "db-pool-waits.tsv").read_text().split("\t")[4], "")

    def test_cli_rejects_nonfinite_elapsed_threshold(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "api.log"
            log.touch()
            out = Path(tmp) / "out"
            for threshold in ("nan", "inf"):
                with self.subTest(threshold=threshold):
                    result = subprocess.run(
                        [sys.executable, str(SCRIPT), "--log", str(log), "--output-dir", str(out),
                         "--min-elapsed-secs", threshold],
                        capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, 2)
                    self.assertIn("--min-elapsed-secs", result.stderr)
                    self.assertFalse(out.exists())

    def test_cli_orders_pool_waits_by_actual_time(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "api.log"
            out = Path(tmp) / "out"
            # Include whole seconds, fractional seconds, equivalent offsets,
            # and one later event whose local clock looks earlier.
            times = [
                "2026-07-03T05:54:01.100Z",
                "2026-07-03T01:54:02-04:00",
                "2026-07-03T05:54:01Z",
                "2026-07-03T07:54:01+02:00",
                "2026-07-03T05:54:00.999Z",
                "2026-07-03T05:54:01.123456999Z",
                "2026-07-03T07:54:01.12345601+02:00",
                "2026-07-03T05:54:01.123456Z",
                "2026-07-03T05:54:01.123456010Z",
            ]
            rows = [
                {
                    "timestamp": value,
                    "fields": {"message": "pool timed out while waiting for an open connection"},
                    "span": {"request_id": f"req-{index}"},
                }
                for index, value in enumerate(times)
            ]
            log.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(SCRIPT), "--log", str(log), "--output-dir", str(out)],
                check=True, capture_output=True, text=True,
            )
            report = json.loads(result.stdout)
            self.assertEqual(report["pool_wait_count"], len(times))
            fields = [line.split("\t") for line in (out / "db-pool-waits.tsv").read_text().splitlines()]
            # Equal instants retain input order even across offsets and precisions.
            order = [4, 2, 3, 0, 7, 6, 8, 5, 1]
            self.assertEqual([(row[5], row[0]) for row in fields], [(f"req-{i}", times[i]) for i in order])

    def test_cli_filters_and_reports_nanosecond_bounds(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            log = Path(tmp) / "api.log"
            times = [f"2026-07-03T05:54:01.123456{ns}Z" for ns in ("001", "500", "999")]
            messages = [extractor.SLOW_SQL_MESSAGE, "pool timed out while waiting for an open connection"]
            log.write_text("".join(json.dumps({
                "timestamp": ts, "fields": {"message": message, "elapsed_secs": 1},
            }) + "\n" for ts in times for message in messages), encoding="utf-8")
            cmd = [sys.executable, str(SCRIPT), "--log", str(log), "--output-dir", tmp]
            output = subprocess.check_output(
                cmd + ["--start", "2026-07-03T07:54:01.1234565+02:00", "--end", times[1]], text=True,
            )
            report = json.loads(output)
            self.assertEqual((report["start"], report["end"]), (times[1], times[1]))
            self.assertEqual((report["slow_sql_count"], report["pool_wait_count"]), (1, 1))
            self.assertEqual(report["top_slow_sql"][0]["timestamp"], times[1])
            invalid = subprocess.run(cmd + ["--start", times[2], "--end", times[0]], capture_output=True)
            self.assertEqual(invalid.returncode, 2)

    def test_parse_timestamp_rejects_invalid_input(self) -> None:
        self.assertIsNone(extractor.parse_timestamp("not-a-time"))


if __name__ == "__main__":
    unittest.main()
