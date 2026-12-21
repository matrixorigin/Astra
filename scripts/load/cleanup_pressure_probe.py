#!/usr/bin/env python3
"""Run live MatrixOne cleanup pressure probes and summarize their results.

The probe orchestrates ignored Rust integration tests. The Rust tests own the
actual fixture setup and cleanup semantics; this runner gives operators one
repeatable command that captures timings and machine-readable output.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


RESULT_RE = re.compile(r"^CLEANUP_PRESSURE_RESULT\s+({.*})$", re.MULTILINE)

# db_cleanup_expired_pressure_probe parses i64 and needs more than one
# QUEUE_CLEANUP_BATCH_LIMIT (1,000) to exercise multiple cleanup batches.
MIN_QUEUE_ROWS = 1_001
MAX_QUEUE_ROWS = 2**63 - 1

PROFILE_DEFAULTS = {
    "smoke": {
        "queue_rows": 2_005,
    },
    "pressure": {
        "queue_rows": 10_000,
    },
}


@dataclass(frozen=True)
class ProbeCommand:
    name: str
    command: list[str]
    database: str
    env: dict[str, str]


def parse_pressure_results(text: str) -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    for match in RESULT_RE.finditer(text):
        results.append(json.loads(match.group(1)))
    return results


def safe_database_name(value: str) -> str:
    if not value:
        raise ValueError("database name cannot be empty")
    if not all(ch.isascii() and (ch.isalnum() or ch == "_") for ch in value):
        raise ValueError(f"database name must be a simple identifier: {value!r}")
    if "test" not in value and "smoke" not in value:
        raise ValueError(
            f"refusing cleanup pressure probe against non-test database name: {value}"
        )
    return value


def profile_defaults(profile: str) -> dict[str, int]:
    try:
        return PROFILE_DEFAULTS[profile].copy()
    except KeyError as exc:
        raise ValueError(f"unknown profile: {profile}") from exc


def build_commands(args: argparse.Namespace) -> list[ProbeCommand]:
    defaults = profile_defaults(args.profile)
    queue_rows = defaults["queue_rows"] if args.queue_rows is None else args.queue_rows
    base = safe_database_name(args.database_base)

    common_env = {
        "ASTRA_TEST_DB_IT": "1",
        "ASTRA_AUTO_CREATE_DATABASE": "1",
        "ASTRA_DATABASE_PREFIX": os.environ.get("ASTRA_DATABASE_PREFIX", ""),
    }
    manifest = ["cargo", "test", "--manifest-path", "Cargo.toml"]

    return [
        ProbeCommand(
            name="agent_message_queue",
            database=safe_database_name(f"{base}_queue"),
            env={
                **common_env,
                "ASTRA_DATABASE": f"{base}_queue",
                "ASTRA_CLEANUP_PRESSURE_QUEUE_ROWS": str(queue_rows),
            },
            command=[
                *manifest,
                "-p",
                "astra-messaging",
                "db_transport::tests::db_cleanup_expired_pressure_probe",
                "--",
                "--ignored",
                "--exact",
                "--nocapture",
            ],
        ),
    ]


def run_command(probe: ProbeCommand, output_dir: Path) -> dict[str, Any]:
    env = os.environ.copy()
    env.update(probe.env)
    started = time.monotonic()
    completed = subprocess.run(
        probe.command,
        cwd=Path(__file__).resolve().parents[2],
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=False,
    )
    elapsed_ms = int((time.monotonic() - started) * 1000)
    (output_dir / f"{probe.name}.stdout.log").write_text(completed.stdout, encoding="utf-8")
    (output_dir / f"{probe.name}.stderr.log").write_text(completed.stderr, encoding="utf-8")
    combined = f"{completed.stdout}\n{completed.stderr}"
    return {
        "name": probe.name,
        "database": probe.database,
        "command": probe.command,
        "returncode": completed.returncode,
        "elapsed_ms": elapsed_ms,
        "results": parse_pressure_results(combined),
    }


def completed_cleanup(command: dict[str, Any], expected_rows: int) -> bool:
    results = command.get("results", [])
    if expected_rows <= 0 or command["returncode"] != 0 or len(results) != 1:
        return False
    measurement = results[0]
    if not isinstance(measurement, dict) or measurement.get("path") != "agent_message_queue.expired":
        return False
    # Match the counters emitted by db_cleanup_expired_pressure_probe.
    expected = {
        "rows_inserted": expected_rows,
        "rows_deleted": expected_rows,
        "remaining_queue_rows": 0,
        "remaining_delivery_rows": 0,
    }
    return all(
        type(measurement.get(key)) is int and measurement[key] == value
        for key, value in expected.items()
    )


def build_summary(args: argparse.Namespace, command_results: list[dict[str, Any]]) -> dict[str, Any]:
    rows = args.queue_rows if args.queue_rows is not None else profile_defaults(args.profile)["queue_rows"]
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "profile": args.profile,
        "database_base": args.database_base,
        "ok": bool(command_results) and all(completed_cleanup(result, rows) for result in command_results),
        "commands": command_results,
    }


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=sorted(PROFILE_DEFAULTS), default="smoke")
    parser.add_argument(
        "--database-base",
        default="astra_runtime_test_cleanup_pressure",
        help="base MatrixOne database name; must contain 'test' or 'smoke'",
    )
    parser.add_argument(
        "--queue-rows", type=int,
        help=f"expired agent_message_queue rows (minimum {MIN_QUEUE_ROWS})",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="directory for logs and summary; defaults under tmp/cleanup-pressure/",
    )
    args = parser.parse_args(argv)
    if args.queue_rows is not None and not MIN_QUEUE_ROWS <= args.queue_rows <= MAX_QUEUE_ROWS:
        parser.error(f"--queue-rows must be between {MIN_QUEUE_ROWS} and {MAX_QUEUE_ROWS}")
    return args


def main(argv: list[str]) -> int:
    args = parse_args(argv)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output_dir = args.output_dir or Path("tmp") / "cleanup-pressure" / timestamp
    output_dir.mkdir(parents=True, exist_ok=True)

    command_results = []
    for probe in build_commands(args):
        print(f"running {probe.name} pressure probe against {probe.database}", flush=True)
        command_results.append(run_command(probe, output_dir))

    summary = build_summary(args, command_results)
    summary_path = output_dir / "summary.json"
    summary_path.write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {summary_path}")
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
