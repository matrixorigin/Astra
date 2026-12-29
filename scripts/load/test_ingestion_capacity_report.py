"""Offline checks for the capacity gates, including explicit negative controls."""

import unittest
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from ingestion_capacity_report import evaluate


def foreground_workload(seconds, rate=20):
    offered = rate * seconds
    return {"rate": rate, "seconds": seconds, "offered": offered, "failed": 0, "skipped": 0,
            "completion": {"samples": offered, "p95": 2_000}}


def evidence():
    return {"source_unchanged_during_run": True, "result": {
        "schema_version": 1, "unresolved_at_declared_drain_deadline": 0,
        "late_terminal_resolutions": 0,
        "scope": "single_process_ingestion_shared_pool", "measurement_complete": True,
        "duration_eligible_for_sustained_claim": True, "scheduled": 132_000,
        "generator_missed": 0, "submitted": 132_000, "reconciled_durable": 132_000,
        "all": {"committed_inserted": 132_000, "committed_replayed": 0,
            "rejected_before_acceptance": 0, "rejected_after_acceptance": 0,
            "unknown_before_acceptance": 0, "unknown_after_acceptance": 0},
        "unresolved_observations": 0, "reconciled_unknown_durable": 0,
        "resident_events_after_shutdown": 0, "measured_arrivals": {"owner_committed": [1200] * 100},
        "foreground_baseline": foreground_workload(10),
        "foreground_contended": foreground_workload(660),
        "warmup_seconds": 60, "measurement_seconds": 600, "rate": 200,
        "distribution": "Uniform", "samples": [{"elapsed_ms": seconds * 1000,
            "resident_events": 100, "oldest_accepted_ms": 1000} for seconds in range(60, 660)],
    }}


class CapacityGates(unittest.TestCase):
    def test_missing_cutoff_and_negative_counts_are_invalid(self):
        data = evidence()
        del data["result"]["late_terminal_resolutions"]
        with self.assertRaises(KeyError):
            evaluate(data)
        data = evidence()
        data["result"]["generator_missed"] = -1
        with self.assertRaises(ValueError):
            evaluate(data)

    def test_rate_accounting_and_temporal_coverage_are_required(self):
        for modify in (
            lambda r: r.update(rate=500),
            lambda r: r.update(submitted=131999),
            lambda r: r.update(samples=r["samples"][:4]),
            lambda r: r.update(samples=r["samples"][:200] + r["samples"][210:]),
        ):
            data = evidence()
            modify(data["result"])
            self.assertFalse(evaluate(data)["eligible_single_process_ingestion_rate"])

    def test_measured_owner_totals_allow_misses_in_either_phase(self):
        for deficit, eligible in ((-1, False), (0, True), (1, True), (2, False)):
            with self.subTest(deficit=deficit):
                data = evidence()
                result = data["result"]
                result["generator_missed"] = 1
                result["submitted"] -= 1
                result["reconciled_durable"] -= 1
                result["all"]["committed_inserted"] -= 1
                result["measured_arrivals"]["owner_committed"][0] -= deficit
                self.assertIs(evaluate(data)["eligible_single_process_ingestion_rate"], eligible)

    def test_cli_exit_status(self):
        incomplete = evidence()
        incomplete["result"]["measured_arrivals"]["owner_committed"] = [1] * 100
        for data, expected in ((evidence(), 0), (incomplete, 1), ({}, 1), ({"result": []}, 1)):
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "evidence.json"
                path.write_text(json.dumps(data))
                result = subprocess.run([sys.executable,
                    str(Path(__file__).with_name("ingestion_capacity_report.py")), str(path)],
                    capture_output=True, text=True)
                self.assertEqual(result.returncode, expected)
                self.assertEqual(json.loads(result.stdout)["eligible_single_process_ingestion_rate"], expected == 0)

    def test_cli_rejects_wrong_types_for_capacity_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "evidence.json"
            for key, invalid in (
                ("source_unchanged_during_run", "false"),
                ("measurement_complete", "false"),
                ("duration_eligible_for_sustained_claim", "false"),
                ("measurement_complete", 1),
                ("schema_version", True),
                ("schema_version", 1.0),
            ):
                with self.subTest(key=key, invalid=invalid):
                    data = evidence()
                    target = data if key == "source_unchanged_during_run" else data["result"]
                    target[key] = invalid
                    path.write_text(json.dumps(data))
                    result = subprocess.run(
                        [sys.executable, str(Path(__file__).with_name("ingestion_capacity_report.py")), str(path)],
                        capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, 1, result.stdout)
                    report = json.loads(result.stdout)
                    self.assertIs(report["eligible_single_process_ingestion_rate"], False)
                    self.assertEqual(report["failures"], ["malformed evidence (ValueError)"])

    def test_clean_sustained_profile_is_eligible(self):
        self.assertTrue(evaluate(evidence())["eligible_single_process_ingestion_rate"])

    def test_foreground_completions_must_cover_both_workloads(self):
        for phase in ("baseline", "contended"):
            for samples in (0, 1, 13_201):
                with self.subTest(phase=phase, samples=samples):
                    data = evidence()
                    data["result"][f"foreground_{phase}"]["completion"]["samples"] = samples
                    report = evaluate(data)
                    self.assertFalse(report["eligible_single_process_ingestion_rate"])
                    self.assertIn(f"foreground {phase} workload incomplete", report["failures"])

    def test_foreground_schedule_must_match_the_probe(self):
        for baseline, contended in (
            (foreground_workload(0), foreground_workload(660)),
            (foreground_workload(10, 0), foreground_workload(660, 0)),
            (foreground_workload(10), foreground_workload(660, 19)),
            (foreground_workload(10), foreground_workload(600)),
            (foreground_workload(10), dict(foreground_workload(1), seconds=660)),
        ):
            with self.subTest(baseline=baseline, contended=contended):
                data = evidence()
                data["result"].update(foreground_baseline=baseline, foreground_contended=contended)
                self.assertFalse(evaluate(data)["eligible_single_process_ingestion_rate"])

        data = evidence()
        data["result"].update(foreground_baseline=foreground_workload(17, 7),
                              foreground_contended=foreground_workload(660, 7))
        self.assertTrue(evaluate(data)["eligible_single_process_ingestion_rate"])

    def test_foreground_counts_are_required_and_typed(self):
        data = evidence()
        del data["result"]["foreground_baseline"]["offered"]
        with self.assertRaises(KeyError):
            evaluate(data)
        data = evidence()
        data["result"]["foreground_contended"]["completion"]["samples"] = 13_200.0
        with self.assertRaises(ValueError):
            evaluate(data)

    def test_smoke_cannot_be_promoted_to_sustained_capacity(self):
        data = evidence()
        data["result"]["duration_eligible_for_sustained_claim"] = False
        self.assertFalse(evaluate(data)["eligible_single_process_ingestion_rate"])

    def test_source_change_rejection_unknown_and_foreground_regression_each_fail(self):
        for modify in (
            lambda d: d.update(source_unchanged_during_run=False),
            lambda d: d["result"]["all"].update(rejected_before_acceptance=1),
            lambda d: d["result"]["all"].update(unknown_after_acceptance=1),
            lambda d: d["result"]["foreground_contended"]["completion"].update(p95=20_000),
            lambda d: d["result"].update(generator_missed=133),
        ):
            data = evidence()
            modify(data)
            self.assertFalse(evaluate(data)["eligible_single_process_ingestion_rate"])

    def test_backlog_growth_and_age_are_not_hidden_by_eventual_drain(self):
        for field, value in (("resident_events", 1000), ("oldest_accepted_ms", 6000)):
            data = evidence()
            for sample in data["result"]["samples"][-150:]:
                sample[field] = value
            self.assertFalse(evaluate(data)["eligible_single_process_ingestion_rate"])

    def test_backlog_growth_only_fails_above_the_exact_budget(self):
        # At 200 events/s the budget is 20. First and last quarters each
        # have 150 samples, with means of 120.02 and 140.02 at the boundary.
        for extra in (-1, 0, 1):
            with self.subTest(extra=extra):
                data = evidence()
                samples = data["result"]["samples"]
                for sample in samples[:150]:
                    sample["resident_events"] = 120
                for sample in samples[-150:]:
                    sample["resident_events"] = 140
                samples[0]["resident_events"] += 3
                samples[-1]["resident_events"] += 3 + extra
                report = evaluate(data)
                self.assertIs(report["eligible_single_process_ingestion_rate"], extra <= 0)
                self.assertAlmostEqual(report["first_to_last_quarter_backlog_growth"], (3000 + extra) / 150)

    def test_large_backlog_is_reported_without_rounding_integer_growth(self):
        data = evidence()
        growth = 2**53 + 1
        for sample in data["result"]["samples"][-150:]:
            sample["resident_events"] += growth
        report = evaluate(data)
        self.assertFalse(report["eligible_single_process_ingestion_rate"])
        self.assertEqual(report["first_to_last_quarter_backlog_growth"], growth)


if __name__ == "__main__":
    unittest.main()
