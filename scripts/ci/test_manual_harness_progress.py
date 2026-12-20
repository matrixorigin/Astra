"""Real supervisor/replay entrypoints, including interruption and safe-prefix recovery."""
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import signal
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

import manual_harness as h

SHA = "a" * 40
SCRIPT = Path(h.__file__).resolve()
SUPERVISOR = SCRIPT.parents[1] / "harness/process_supervisor.py"


def supervised(command):
    return [sys.executable, str(SUPERVISOR), "run", "--owner-pid", str(os.getpid()),
            "--identity", "manual-progress-test", "--", *command]


def execution_diagnostic():
    return {"final_state":None, "interruption_kind":None, "error_kind":None,
            "error_code":None, "observed_provider_errors":[], "server_admission_not_dispatched":False,
            "stream":None, "journal":None}


def row(name, status="passed"):
    checks = [{"type":"judger", "severity":"quality", "score":None,
               "passed":None, "evaluation":"unscored", "diagnostic":None},
              {"type":"hard_judger", "severity":"hard", "score":None,
               "passed":status == "passed", "evaluation":"reported", "diagnostic":None}]
    return {"case":name, "model":"model", "run_index":0, "status":status,
            "has_warnings":False, "failure_class":None if status == "passed" else "Unknown",
            "exit_code":0 if status == "passed" else 1, "criteria":checks,
            "steps":[{"step_index":0, "passed":status == "passed", "duration_ms":100,
                      "criteria":[dict(c) for c in checks], "execution_diagnostic":execution_diagnostic()}],
            "token_usage_coverage":None, "terminal_reported":dict.fromkeys(h.METRICS, 10),
            "execution_diagnostic":execution_diagnostic()}


def events(statuses=("passed", "passed")):
    result = []
    def add(kind, **fields):
        result.append({"schema":h.SCHEMA, "type":kind, "run_id":"cli", "sequence":len(result)+1, **fields})
    add("suite_started", total=len(statuses), commit=SHA)
    for index in range(len(statuses)):
        add("case_queued", case=f"case-{index}", model="model", run_index=0, queue_position=index+1)
    for index, status in enumerate(statuses):
        if status not in ("cancelled", "unavailable"):
            add("case_started", case=f"case-{index}", model="model", run_index=0)
            add("case_progress", case=f"case-{index}", model="model", run_index=0, phase="settled", elapsed_ms=2500)
        add("case_completed", row=row(f"case-{index}", status))
    counts = Counter(statuses)
    add("suite_completed", total=len(statuses), wall_time_ms=5000, **{s:counts[s] for s in h.STATUSES})
    return result


def write_events(root, data, tail=b""):
    (root / "progress.jsonl").write_bytes(b"".join(json.dumps(e).encode()+b"\n" for e in data)+tail)


class ManualHarnessProgressTests(unittest.TestCase):
    def test_reportable_runtime_errors_survive_diagnostic_validation(self):
        # The SDK contract test checks this vocabulary against Rust ErrorKind.
        tags = SCRIPT.parents[2] / "packages/sdk/src/explain-analyze-error-kinds.json"
        for kind in json.loads(tags.read_text()):
            with self.subTest(kind=kind):
                h.safe_execution_diagnostic({**execution_diagnostic(), "error_kind": kind,
                                             "observed_provider_errors":[kind]})

    def test_successful_case_with_efficiency_warning_is_visible_without_regrading(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = events(("passed",))
            completed = next(event for event in data if event["type"] == "case_completed")
            completed["row"]["has_warnings"] = True
            completed["row"]["criteria"].append({
                "type":"duration_between", "severity":"soft", "score":None,
                "passed":False, "evaluation":"reported",
                "diagnostic":{"kind":"count", "min":0, "max":90000, "actual":90001},
            })
            write_events(root, data)
            (root / "execution.json").write_text(json.dumps({"exit_code":0, "termination":"finished"}))
            replay = h.Replay(SHA)
            with patch("builtins.print") as printed:
                replay.read(root / "progress.jsonl", emit=True)
            self.assertTrue(any("PASSED (WARNINGS)" in str(call) for call in printed.call_args_list))
            code, summary = self.publish(root)
            self.assertEqual(code, 0)
            self.assertTrue(summary["success"])
            self.assertEqual(summary["runs"][0]["status"], "passed")
            published = (root / "job-summary").read_text()
            self.assertIn("passed (warnings)", published)
            self.assertIn("duration_between (soft)", published)

    def test_pass_keeps_intermediate_failures_and_partial_evidence_visible(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = events(("passed",))
            result = next(e["row"] for e in data if e["type"] == "case_completed")
            journal = {"skipped_lines":0, "dropped_lines":0, "integrity_errors":0,
                       "last_event":"step_completed", "last_provider_failure":None,
                       "event_counts":{"tool_call_failed":1, "tool_call_skipped":2,
                                       "tool_call_completed":4, "llm_round_failed":1},
                       "loop_boundaries":{"llm_round":{}, "child_barrier":{}}}
            result["execution_diagnostic"]["journal"] = journal
            step = result["steps"][0]["execution_diagnostic"]
            step["journal"] = journal
            step["observed_provider_errors"] = ["rate_limit"]
            write_events(root, data)
            (root / "execution.json").write_text(json.dumps({"exit_code":0, "termination":"finished"}))
            with patch("builtins.print") as printed:
                h.Replay(SHA).read(root / "progress.jsonl", emit=True)
            code, summary = self.publish(root)
            self.assertEqual(code, 0)
            self.assertTrue(summary["success"])
            for text in (str(printed.call_args_list), (root / "job-summary").read_text()):
                self.assertIn("1 failed tool call", text)
                self.assertIn("2 skipped tool calls", text)
                self.assertIn("1 failed model request", text)
                self.assertIn("provider errors rate_limit", text)
            journal["integrity_errors"] = 1
            self.assertIn("partial journal", h.observed_events(result))
            result["execution_diagnostic"]["journal"] = None
            self.assertIn("journal unavailable", h.observed_events(result))

    def test_execution_diagnostics_survive_failed_summary_without_regrading(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = events(("failed",))
            result = next(e["row"] for e in data if e["type"] == "case_completed")
            diagnostic = result["execution_diagnostic"]
            fixture = SCRIPT.parents[2] / "crates/astra-test-harness/tests/fixtures/progress_diagnostic.json"
            wire = json.loads(fixture.read_text())
            self.assertEqual(wire["schema"], h.SCHEMA)
            h.safe_execution_diagnostic(wire["execution_diagnostic"])
            diagnostic.update(wire["execution_diagnostic"], observed_provider_errors=["rate_limit"])
            diagnostic["stream"] = {"identity_verified":True, "has_diagnostics":False, "last_event":"terminated_completed",
                                    "event_counts":{"run_started":1, "terminated_completed":1}}
            diagnostic["journal"] = {"skipped_lines":0, "dropped_lines":0, "integrity_errors":0,
                                     "last_event":"turn_error", "event_counts":{"turn_error":1},
                                     "loop_boundaries":{"llm_round":{"root":{"textless_response_retry":1}}, "child_barrier":{"root":{"results_adopted":1}}},
                                     "last_provider_failure":{
                                         "event":"llm_round_failed", "run_scope":"root",
                                         "error_kind":"provider_deadline", "failure_stage":"provider",
                                         "deadline_phase":"waiting_provider_response",
                                         "dispatch_started":True, "provider_completed":False}}
            write_events(root, data)
            (root / "report.json").write_text("private-sentinel")
            (root / "execution.json").write_text(json.dumps({"exit_code":1, "termination":"finished"}))
            code, summary = self.publish(root, "failure", cli=True)
            self.assertEqual(code, 1)
            self.assertIsNone(summary["observation_error"])
            self.assertEqual(summary["runs"][0]["execution_diagnostic"], diagnostic)
            self.assertEqual(summary["runs"][0]["status"], "failed")
            self.assertEqual(summary["runs"][0]["exit_code"], 1)
            self.assertIn("contract_violation", (root / "job-summary").read_text())
            self.assertIn("rate_limit", (root / "job-summary").read_text())
            self.assertIn("terminated_completed", (root / "job-summary").read_text())
            self.assertIn("waiting_provider_response", (root / "job-summary").read_text())
            self.assertIn("results_adopted", (root / "job-summary").read_text())
            self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())

    def test_step_journal_diagnostics_survive_summary_without_borrowing_root_failure(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = events(("failed",))
            result = next(e["row"] for e in data if e["type"] == "case_completed")
            journal = {"skipped_lines":0, "dropped_lines":0, "integrity_errors":0,
                       "last_event":"llm_round_failed", "event_counts":{"llm_round_failed":1},
                       "loop_boundaries":{"llm_round":{}, "child_barrier":{}},
                       "last_provider_failure":{
                           "event":"llm_round_failed", "run_scope":"root", "error_kind":"provider_deadline",
                           "failure_stage":"provider", "deadline_phase":"waiting_provider_response",
                           "dispatch_started":True, "provider_completed":False}}
            result["steps"][0]["execution_diagnostic"]["journal"] = journal
            result["execution_diagnostic"]["error_kind"] = "auth"
            unknown = {**journal, "last_provider_failure":None, "integrity_errors":1, "skipped_lines":1}
            result["steps"].append({**result["steps"][0], "step_index":1,
                "execution_diagnostic":{**execution_diagnostic(), "journal":unknown}})
            write_events(root, data)
            (root / "execution.json").write_text(json.dumps({"exit_code":1, "termination":"finished"}))
            code, summary = self.publish(root, "failure", cli=True)
            self.assertEqual(code, 1)
            self.assertIsNone(summary["observation_error"])
            projected = summary["runs"][0]
            self.assertEqual(projected["execution_diagnostic"]["error_kind"], "auth")
            self.assertEqual(projected["steps"][0]["execution_diagnostic"]["journal"], journal)
            self.assertEqual(projected["steps"][1]["execution_diagnostic"]["journal"], unknown)
            self.assertIn("waiting_provider_response", (root / "job-summary").read_text())

    def test_execution_diagnostics_reject_private_tags_and_extra_payload(self):
        h.safe_execution_diagnostic(execution_diagnostic())
        for errors in (None, "rate_limit", ["private-sentinel"], [{}], ["rate_limit", "rate_limit"],
                       ["rate_limit", "auth"]):
            with self.subTest(errors=errors), self.assertRaises(ValueError):
                h.safe_execution_diagnostic({**execution_diagnostic(), "observed_provider_errors":errors})
        for key in ("final_state", "interruption_kind", "error_kind", "error_code", "detail"):
            with self.subTest(key=key), self.assertRaises(ValueError):
                h.safe_execution_diagnostic({**execution_diagnostic(), key:"private-sentinel"})
        stream = {"identity_verified":True, "has_diagnostics":False, "last_event":"terminated_completed",
                  "event_counts":{"terminated_completed":1}}
        for changes in ({"last_event":"private-sentinel"}, {"reason":"private-sentinel"},
                        {"event_counts":{"private-sentinel":1}},
                        {"event_counts":{"terminated_completed":True}}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                h.safe_execution_diagnostic({**execution_diagnostic(), "stream":{**stream, **changes}})
        result = row("case", "failed")
        result["steps"][0]["execution_diagnostic"]["error_code"] = "private-sentinel"
        with self.assertRaises(ValueError):
            h.safe_row(result)
        failure = {"event":"llm_round_failed", "run_scope":"root", "error_kind":"provider_deadline",
                   "failure_stage":"provider", "deadline_phase":"waiting_provider_response",
                   "dispatch_started":True, "provider_completed":False}
        journal = {"skipped_lines":0, "dropped_lines":0, "integrity_errors":0,
                   "last_event":"llm_round_failed", "event_counts":{"llm_round_failed":1},
                   "last_provider_failure":failure, "loop_boundaries":{"llm_round":{}, "child_barrier":{}}}
        for key in ("run_scope", "error_kind", "failure_stage", "deadline_phase", "message"):
            with self.subTest(provider_field=key), self.assertRaises(ValueError):
                h.safe_execution_diagnostic({**execution_diagnostic(), "journal":{
                    **journal, "last_provider_failure":{**failure, key:"private-sentinel"}}})

    def test_loop_boundaries_reject_private_scopes_reasons_and_invalid_counts(self):
        valid = {"llm_round":{"root":{"textless_response_retry":1}},
                 "child_barrier":{"other_run":{"results_adopted":1}}}
        h.safe_loop_boundaries(valid)
        for changes in ({"llm_round":{"private-sentinel":{"stop":1}}},
                        {"llm_round":{"root":{"private-sentinel":1}}},
                        {"child_barrier":{"root":{"results_adopted":True}}},
                        {"child_barrier":{"root":{"results_adopted":-1}}},
                        {"detail":"private-sentinel"}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                h.safe_loop_boundaries({**valid, **changes})

    def test_cache_scope_evidence_survives_summary_without_regrading(self):
        diagnostic = {"kind":"cache_scope", "scope":"conversation_turns",
                      "observations":None, "post_cold_cache_read_tokens":None,
                      "executions":[{"capture":"snapshot_pending", "run_matches":True,
                                     "session_matches":True, "scope_count":None,
                                     "cache_read_tokens":None}], "executions_omitted":0}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = events(("failed",))
            result = next(e["row"] for e in data if e["type"] == "case_completed")
            result["steps"] = []
            result["criteria"] = [{"type":"prompt_cache_reuse_scope", "severity":"hard",
                                   "score":None, "passed":False, "evaluation":"reported",
                                   "diagnostic":diagnostic}]
            write_events(root, data)
            (root / "report.json").write_text("private-sentinel")
            (root / "execution.json").write_text(json.dumps({"exit_code":1,"termination":"finished"}))
            code, summary = self.publish(root, "failure", cli=True)
            self.assertEqual(code, 1)
            self.assertIsNone(summary["observation_error"])
            self.assertEqual(summary["runs"][0]["criteria"][0]["diagnostic"], diagnostic)
            self.assertIn("snapshot_pending", (root / "job-summary").read_text())
            self.assertFalse(summary["runs"][0]["criteria"][0]["passed"])
            self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())

    def test_cache_scope_projection_rejects_private_or_malformed_fields(self):
        valid = {"kind":"cache_scope", "scope":"conversation_turns",
                 "observations":2, "post_cold_cache_read_tokens":"9800",
                 "executions":[], "executions_omitted":0}
        h.safe_diagnostic(valid, 0)
        for changes in [{"detail":"private-sentinel"}, {"scope":"private-sentinel"},
                        {"post_cold_cache_read_tokens":"private-sentinel"},
                        {"post_cold_cache_read_tokens":None}, {"observations":False},
                        {"post_cold_cache_read_tokens":str(1 << 128)},
                        {"executions":[{"capture":"private-sentinel"}]}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                h.safe_diagnostic(dict(valid, **changes), 0)

    def test_journal_diagnostics_survive_public_summary_without_raw_payload(self):
        diagnostics = [
            ("journal_tool_argument_set", {"kind":"journal_coverage", "expected":3,
             "matched":2, "unexpected":1, "invalid":0}, "matched 2/3"),
            ("journal_tool_call_count", {"kind":"journal_count", "min":1, "max":1,
             "actual":2, "considered":5, "outcome_matches":5, "missing":1,
             "type_mismatch":1, "value_mismatch":1}, "observed 2"),
            ("journal_tool_success_ratio", {"kind":"journal_ratio", "min":0.9,
             "min_calls":3, "allowed_failures":1, "terminal":4, "succeeded":2,
             "failed":2, "pending":1, "adjusted_terminal":3}, "adjusted ratio=2/3"),
        ]
        for kind, diagnostic, expected in diagnostics:
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                data = events(("failed",))
                result = next(e["row"] for e in data if e["type"] == "case_completed")
                result["criteria"] = [{"type":kind, "severity":"hard", "score":None,
                    "passed":False, "evaluation":"reported", "diagnostic":diagnostic}]
                write_events(root, data)
                (root / "report.json").write_text("private-sentinel")
                (root / "execution.json").write_text(json.dumps({"exit_code":1,"termination":"finished"}))
                code, summary = self.publish(root, "failure", cli=True)
                self.assertEqual(code, 1)
                self.assertIsNone(summary["observation_error"])
                self.assertEqual(summary["runs"][0]["criteria"][0]["diagnostic"], diagnostic)
                self.assertIn(expected, (root / "job-summary").read_text())
                self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())
                for changes in ({"raw":"private-sentinel"}, {"actual":"private-sentinel"},
                                {"min":True}, {"considered":-1}):
                    with self.assertRaises(ValueError):
                        h.safe_diagnostic(dict(diagnostic, **changes), 0)

    def test_journal_diagnostics_reject_inconsistent_accounting(self):
        count = {"kind":"journal_count", "min":1, "max":1, "actual":0,
                 "considered":1, "outcome_matches":1, "missing":1,
                 "type_mismatch":0, "value_mismatch":0}
        ratio = {"kind":"journal_ratio", "min":0.9, "min_calls":3,
                 "allowed_failures":1, "terminal":4, "succeeded":2,
                 "failed":2, "pending":0, "adjusted_terminal":3}
        coverage = {"kind":"journal_coverage", "expected":3, "matched":3, "unexpected":0, "invalid":0}
        for value, changes in [(coverage, {"matched":4}), (coverage, {"invalid":-1}),
                               (count, {"actual":1}), (count, {"considered":0}),
                               (ratio, {"terminal":3}), (ratio, {"adjusted_terminal":4}),
                               (ratio, {"min":float("nan")}), (ratio, {"min_calls":0})]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                h.safe_diagnostic(dict(value, **changes), 0)

    def test_judge_failure_accepts_only_fixed_typed_metadata(self):
        base = {"kind":"judge", "assessment":"unavailable", "threshold":0.8,
                "failure":{"error_kind":"provider_deadline", "stage":"completion"}}
        h.safe_diagnostic(base, 0)
        for failure in (None, {}, {"error_kind":{}, "stage":"completion"},
                        {"error_kind":"unknown", "stage":[]},
                        {"error_kind":"private-sentinel", "stage":"completion"},
                        {"error_kind":"unknown", "stage":"private-sentinel"},
                        {**base["failure"], "detail":"private-sentinel"}):
            with self.subTest(failure=failure), self.assertRaises(ValueError):
                h.safe_diagnostic({**base, "failure":failure}, 0)
        with self.assertRaises(ValueError):
            h.safe_diagnostic({**base, "assessment":"accepted"}, 0)

    def test_captured_root_lifecycle_is_a_closed_unavailable_diagnostic(self):
        for state in ("running", "waiting", "paused", "delegated", "interrupted", "failed", "cancelled"):
            diagnostic = {"kind": "child_adoption", "status": "unavailable", "reason": f"root_{state}"}
            h.safe_diagnostic(diagnostic, 0)
            with self.assertRaises(ValueError):
                h.safe_diagnostic({**diagnostic, "status": "contradicted"}, 0)
            with self.assertRaises(ValueError):
                h.safe_diagnostic({**diagnostic, "root_id": "private"}, 0)
        with self.assertRaises(ValueError):
            h.safe_diagnostic({"kind": "child_adoption", "status": "unavailable", "reason": "root_private_payload"}, 0)

    def test_failed_required_combination_explains_soft_child_without_regrading(self):
        child = {"type":"duration_between", "severity":"soft", "score":None,
                 "passed":False, "evaluation":"reported", "diagnostic":{
                     "kind":"count", "min":0, "max":45000, "actual":49489}}
        parent = {"type":"all_of", "severity":"hard", "score":None,
                  "passed":False, "evaluation":"reported", "diagnostic":{
                      "kind":"composite", "checks":[child]}}
        lines = list(h.check_lines([parent], "root"))
        self.assertIn("all_of (hard): Required combination failed", lines[0])
        self.assertIn("duration_between (soft)", lines[1])
        self.assertIn("observed 49489", lines[1])
        self.assertFalse(parent["passed"])
        self.assertFalse(child["passed"])
        result = row("incomplete", "failed")
        self.assertTrue(any("zero counters do not prove" in line for line in h.row_checks(result)))

    def test_failure_summary_explains_observations_and_judges_without_regrading(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            data = events(("failed",))
            result = next(e["row"] for e in data if e["type"] == "case_completed")
            result["steps"] = []
            check = {"type":"execution_tool_count", "severity":"hard", "score":None,
                     "passed":False, "evaluation":"reported", "diagnostic":{
                         "kind":"tool_count", "min":1, "max":1, "actual":0,"considered":1,
                         "expected_ok":False, "outcome_matches":1, "error_matches":None, "predicate_matches":[1,0,0],
                         "predicate_mismatches":[
                             {"predicate_index":index,"failure_count":1,"first_mismatch":{
                                 "path":path,"reason":"scalar_mismatch","expected_type":"string","actual_type":"string"}}
                             for index,path in [(1,"/error_kind"),(2,"/status")]],
                         "observed_outcomes":[{"count":1,"outcome":{"disposition":"rejected","ok":False,
                             "status":"rejected","error_kind":"tool_invalid_args","execution":"not_executed","validation":None}}],
                         "outcomes_omitted":0}}
            result["criteria"] = [check]
            write_events(root, data)
            (root / "execution.json").write_text(json.dumps({"exit_code":1,"termination":"finished"}))
            code, _ = self.publish(root, "failure", cli=True)
            self.assertEqual(code, 1)
            summary = (root / "job-summary").read_text()
            self.assertIn("expected 1..1, observed 0", summary)
            self.assertIn("[1, 0, 0]", summary)
            self.assertIn("scalar_mismatch", summary)
            self.assertIn("/error_kind", summary)
            self.assertIn("not configured", summary)
            self.assertIn("tool_invalid_args", summary)
            self.assertIn("Failure stage: argument validation", summary)
            self.assertIn("exact invalid field is unknown", summary)
            command = subprocess.run([sys.executable, str(SCRIPT), "summary", "--root", str(root)],
                env={**os.environ, "ASTRA_BUILD_SOURCE_GIT_SHA":SHA,
                     "GITHUB_STEP_SUMMARY":str(root / "job-summary"), "HARNESS_OUTCOME":"failure"},
                capture_output=True, text=True, timeout=5)
            self.assertEqual(command.returncode, 1)
            self.assertIn("Final failure analysis", command.stdout)
            self.assertIn("tool_invalid_args", command.stdout)
            self.assertIn("does not prove the requested model was checked", command.stdout)
            self.assertEqual(json.loads((root / "summary.json").read_text())["runs"][0]["criteria"][0]
                             ["diagnostic"]["observed_outcomes"], check["diagnostic"]["observed_outcomes"])
            mismatch = check["diagnostic"]["predicate_mismatches"][0]
            for field, bad in [("reason", "private-sentinel"), ("actual_value", "private-sentinel"),
                               ("actual_type", {}), ("path", "/" + "x" * 512)]:
                original = dict(mismatch["first_mismatch"])
                mismatch["first_mismatch"][field] = bad
                write_events(root, data)
                _, invalid = self.publish(root, "failure")
                self.assertEqual(invalid["observation_error"], "invalid_progress")
                self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())
                mismatch["first_mismatch"] = original
            outcome = check["diagnostic"]["observed_outcomes"][0]["outcome"]
            outcome["validation"] = {"issues":[{"code":"required","path":"/description"}], "omitted":3}
            write_events(root, data)
            _, accepted = self.publish(root, "failure")
            self.assertIsNone(accepted["observation_error"])
            summary = (root / "job-summary").read_text()
            self.assertIn("required at /description", summary)
            self.assertIn("omitted validation issues=3", summary)
            outcome["validation"] = None
            for status in ("timeout", "still_running", "launched"):
                outcome["status"] = status
                write_events(root, data)
                _, accepted = self.publish(root, "failure")
                self.assertIsNone(accepted["observation_error"])
                self.assertIn(status, (root / "job-summary").read_text())
            outcome["status"] = "rejected"
            for field in ("status", "error_kind", "execution", "disposition", "ok", "validation"):
                prior = outcome[field]
                outcome[field] = "private-sentinel"
                write_events(root, data)
                _, invalid = self.publish(root, "failure")
                self.assertEqual(invalid["observation_error"], "invalid_progress")
                self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())
                outcome[field] = prior
            for assessment in ("rejected", "unavailable"):
                check.update(type="hard_judger", diagnostic={"kind":"judge", "threshold":0.8,"assessment":assessment, "failure": {"error_kind":"provider_deadline", "stage":"completion"} if assessment == "unavailable" else None})
                write_events(root, data)
                code, _ = self.publish(root, "failure")
                self.assertEqual(code, 1)
                self.assertIn(f"LLM judge {assessment}", (root / "job-summary").read_text())
            check["diagnostic"]["detail"] = "private-sentinel"
            write_events(root, data)
            _, summary = self.publish(root, "failure")
            self.assertEqual(summary["observation_error"], "invalid_progress")
            self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())

    def test_child_proof_reason_survives_real_summary_entrypoint(self):
        for status, reason in [("proven", None),
                               ("contradicted", "result_digest_mismatch"),
                               ("contradicted", "mutation_mismatch"),
                               ("unavailable", "adoption_evidence_unavailable")]:
            with self.subTest(status=status), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                passed = status == "proven"
                data = events(("passed" if passed else "failed",))
                result = next(e["row"] for e in data if e["type"] == "case_completed")
                diagnostic = {"kind":"child_adoption", "status":status, "reason":reason}
                if reason == "mutation_mismatch":
                    diagnostic["mutation"] = {"expected": "read_only", "actual": "unknown", "requested_persona": "custom"}
                result["steps"] = []
                result["criteria"] = [{"type":"execution_child_results_adopted",
                    "severity":"hard", "score":None, "passed":passed,
                    "evaluation":"reported", "diagnostic":diagnostic}]
                write_events(root, data)
                (root / "report.json").write_text("private-sentinel")
                (root / "execution.json").write_text(json.dumps({"exit_code":0 if passed else 1,
                                                                "termination":"finished"}))
                code, summary = self.publish(root, "success" if passed else "failure", cli=True)
                self.assertEqual(code, 0 if passed else 1)
                self.assertIsNone(summary["observation_error"])
                self.assertEqual(summary["runs"][0]["criteria"][0]["diagnostic"], diagnostic)
                if not passed:
                    self.assertIn(f"{status}: {reason}", (root / "job-summary").read_text())
                self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())

    def test_child_mutation_observation_is_closed_and_not_a_verdict_override(self):
        base = {"kind": "child_adoption", "status": "contradicted", "reason": "mutation_mismatch"}
        for actual in (None, "unknown", "read_only", "may_mutate", "must_mutate"):
            for persona in ("omitted", "explore", "code_review", "task", "general_purpose", "custom", "unavailable"):
                diagnostic = dict(base, mutation={"expected": "read_only", "actual": actual, "requested_persona": persona})
                self.assertIsNone(h.safe_diagnostic(diagnostic, 0))
                check = {"type": "execution_child_results_adopted", "severity": "hard", "score": None,
                         "passed": False, "evaluation": "reported", "diagnostic": diagnostic}
                self.assertIn("mutation observations", " ".join(h.check_lines([check], "root")))
        valid = dict(base, mutation={"expected": "read_only", "actual": "unknown", "requested_persona": "omitted"})
        for field in ("expected", "actual", "requested_persona", "private-field"):
            bad = dict(valid, mutation=dict(valid["mutation"], **{field: "private-sentinel"}))
            with self.assertRaises(ValueError): h.safe_diagnostic(bad, 0)
        for reason in ("model_mismatch", None):
            with self.assertRaises(ValueError): h.safe_diagnostic(dict(valid, reason=reason), 0)
        for status in ("proven", "unavailable"):
            with self.assertRaises(ValueError): h.safe_diagnostic(dict(valid, status=status), 0)

    def test_child_proof_diagnostic_rejects_untrusted_reasons_and_fields(self):
        valid = {"kind":"child_adoption", "status":"contradicted", "reason":"model_mismatch"}
        for changes in [{"reason":"private-sentinel"}, {"detail":"private-sentinel"},
                        {"status":"proven"}, {"status":"unavailable"},
                        {"status":{}}, {"reason":[]}]:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                h.safe_diagnostic(dict(valid, **changes), 0)

    def publish(self, root, outcome="success", *, cli=False):
        with patch.dict(os.environ, {"ASTRA_BUILD_SOURCE_GIT_SHA":SHA, "GITHUB_STEP_SUMMARY":str(root / "job-summary"),
                                    "HARNESS_OUTCOME":outcome}):
            code = subprocess.run([sys.executable, str(SCRIPT), "summary", "--root", str(root)],
                                  capture_output=True, timeout=5).returncode if cli else h.publish(root)
        return code, json.loads((root / "summary.json").read_text())

    def test_terminal_statuses_and_grading_are_preserved_without_full_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_events(root, events(h.STATUSES))
            (root / "execution.json").write_text(json.dumps({"exit_code":1, "termination":"finished"}))
            # The finalizer must not read private full reports even if present.
            (root / "report.json").write_text("private-sentinel")
            code, summary = self.publish(root)
            self.assertEqual(code, 1)
            self.assertTrue(summary["complete"])
            self.assertEqual(summary["counts"]["completed"], 4)
            self.assertEqual([r["status"] for r in summary["runs"]], list(h.STATUSES))
            self.assertIsNone(summary["runs"][0]["criteria"][0]["passed"])
            self.assertTrue(summary["runs"][0]["criteria"][1]["passed"])
            self.assertFalse(summary["runs"][1]["steps"][0]["passed"])
            self.assertEqual(summary["runs"][0]["case_elapsed_ms"], 2500)
            self.assertIsNone(summary["runs"][2]["case_elapsed_ms"])
            self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())
            self.assertIn("failed", (root / "job-summary").read_text())
            write_events(root, events(("passed",)))
            (root / "execution.json").write_text(json.dumps({"exit_code":0, "termination":"finished"}))
            self.assertTrue(self.publish(root)[1]["success"])
            self.assertFalse(self.publish(root, "failure")[1]["success"])  # supervisor failure cannot be hidden
            for invalid in [{"exit_code":{"private":"private-sentinel"}, "termination":"finished"},
                            {"exit_code":False, "termination":"finished"}]:
                (root / "execution.json").write_text(json.dumps(invalid))
                _, summary = self.publish(root)
                self.assertFalse(summary["success"])
                self.assertNotIn("private-sentinel", (root / "summary.json").read_text())

    def test_preflight_failure_without_case_progress_is_not_a_score(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "execution.json").write_text(json.dumps({"exit_code": 1, "termination": "finished"}))
            (root / "report.preflight.json").write_text(json.dumps({"status": "failed", "failure": {
                "stage": "execution", "final_state": "interrupted", "interruption_kind": "provider_deadline"}}))
            code, summary = self.publish(root, "failure")
            self.assertEqual(code, 1)
            self.assertFalse(summary["complete"])
            self.assertFalse(summary["success"])
            self.assertIsNone(summary["counts"]["planned"])
            self.assertEqual(summary["counts"]["completed"], 0)
            self.assertEqual(summary["incomplete_reason"], "no_case_progress")

    def test_missing_terminal_truncation_gaps_and_malformed_records_keep_valid_prefix(self):
        data = events()
        end = next(i for i, e in enumerate(data) if e["type"] == "case_completed") + 1
        prefix = data[:end]
        for tail, reason in [(b"", None), (b'{"private-sentinel":', "truncated_record"),
                             (b'{"schema":"private-sentinel"}\n', "invalid_progress"),
                             (json.dumps(data[end]).replace('"case": "case-1"',
                                 '"case":"private-sentinel","case":"case-1"').encode()+b"\n", "invalid_progress"),
                             (json.dumps({**data[end], "sequence":999}).encode()+b"\n", "invalid_progress")]:
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_events(root, prefix, tail)
                code, summary = self.publish(root)
                self.assertEqual(code, 1)
                self.assertFalse(summary["complete"])
                self.assertEqual(summary["counts"]["passed"], 1)
                self.assertEqual(summary["counts"]["waiting"], 1)
                self.assertEqual(summary["observation_error"], reason)
                self.assertNotIn("private-sentinel", (root / "progress.safe.jsonl").read_text())
                self.assertIn("Incomplete", (root / "job-summary").read_text())
        for mutate in [lambda e:e.update(sequence=999), lambda e:e.update(private="private-sentinel"),
                       lambda e:e["row"]["criteria"][0].update(score=float("nan")),
                       lambda e:e["row"]["criteria"][1].update(evaluation="unscored"),
                       lambda e:e["row"]["criteria"][0].update(passed=True),
                       lambda e:e["row"]["criteria"][1].update(passed=False),
                       lambda e:e["row"].update(steps={})]:
            replay = h.Replay(SHA)
            for item in data[:end-1]:
                replay.accept(item)
            bad = json.loads(json.dumps(data[end-1]))
            mutate(bad)
            with self.assertRaises((ValueError, TypeError)):
                replay.accept(bad)
        replay = h.Replay(SHA)
        replay.accept(events(("passed",))[0])
        replay.accept(events(("passed",))[1])
        with self.assertRaises(ValueError):
            replay.accept({**events(("passed",))[1], "sequence":3, "case":"excess-case"})

    def test_required_check_consistency_at_each_owner_without_regrading(self):
        for scope in ("root", "step"):
            for kind, severity, score, evaluation in (("hard_judger", "hard", None, "reported"),
                                                      ("duration_between", "soft", None, "reported"),
                                                      ("judger", "quality", 0.0, "scored")):
                for status in ("passed", "failed"):
                    with self.subTest(scope=scope, severity=severity, status=status), tempfile.TemporaryDirectory() as tmp:
                        root = Path(tmp)
                        data = events((status,))
                        result = next(e["row"] for e in data if e["type"] == "case_completed")
                        # A failed case can still have a passed step; only the owner matters.
                        result["steps"][0]["passed"] = True
                        for checks in (result["criteria"], result["steps"][0]["criteria"]):
                            checks[1]["passed"] = True
                        checks = result["criteria"] if scope == "root" else result["steps"][0]["criteria"]
                        checks[1].update(type=kind, severity=severity, score=score, evaluation=evaluation, passed=False)
                        write_events(root, data)
                        (root / "execution.json").write_text(json.dumps({"exit_code":0, "termination":"finished"}))
                        code, summary = self.publish(root)
                        invalid = severity == "hard" and (scope == "step" or status == "passed")
                        self.assertEqual(summary["observation_error"], "invalid_progress" if invalid else None)
                        self.assertEqual(summary["complete"], not invalid)
                        self.assertEqual(code, 0 if not invalid and status == "passed" else 1)
                        if not invalid:
                            self.assertEqual(summary["runs"][0]["status"], status)

    def test_judge_severity_contradictions_preserve_prefix_regardless_of_verdict(self):
        for kind, correct in (("hard_judger", "hard"), ("judger", "quality")):
            verdicts = (("passed", True), ("passed", False), ("failed", True), ("failed", False))
            if kind == "judger":
                verdicts += (("passed", None), ("failed", None))
            for severity in (s for s in ("hard", "soft", "quality") if s != correct):
                for scope in ("root", "step"):
                    for status, passed in verdicts:
                        with self.subTest(kind=kind, severity=severity, scope=scope, status=status, passed=passed), tempfile.TemporaryDirectory() as tmp:
                            root = Path(tmp)
                            data = events(("passed", status, "passed"))
                            end = next(i for i,e in enumerate(data) if e["type"] == "case_completed" and e["row"]["case"] == "case-1")
                            result = data[end]["row"]
                            checks = result["criteria"] if scope == "root" else result["steps"][0]["criteria"]
                            checks[1].update(type=kind, severity=severity, passed=passed,
                                             score=0.5 if kind == "judger" and passed is not None else None,
                                             evaluation="scored" if kind == "judger" and passed is not None else
                                                        "unscored" if kind == "judger" else "reported")
                            write_events(root, data[:end])
                            baseline = h.Replay(SHA)
                            baseline.read(root / "progress.jsonl")
                            write_events(root, data)
                            code, summary = self.publish(root)
                            self.assertEqual(code, 1)
                            self.assertEqual(summary["observation_error"], "invalid_progress")
                            self.assertFalse(summary["complete"])
                            self.assertFalse(summary["success"])
                            self.assertEqual(summary["counts"], baseline.counts())
                            self.assertEqual(summary["running"], list(baseline.active.values()))
                            self.assertEqual(summary["waiting"], list(baseline.queued.values()))
                            self.assertEqual((root / "progress.safe.jsonl").read_bytes(), b''.join(baseline.records))

    def test_malformed_tail_preserves_accepted_state_and_safe_prefix(self):
        data = events(("passed", "passed", "passed"))
        for event in data:
            item = event.get("row", event)
            if item.get("case") == "case-0":
                item["case"] += " 中文"
        end = next(i for i,e in enumerate(data) if e["type"] == "case_started" and e["case"] == "case-1") + 1
        prefix = data[:end]  # One completed, one active, one queued.
        poison = {**data[end], "phase":chr(0xd800)}
        tails = [b'[' * 20000 + b'0' + b']' * 20000 + b'\n', json.dumps(poison).encode()+b'\n']
        tails.extend(json.dumps({**data[end], "elapsed_ms":v}).encode()+b'\n' for v in (1 << 64, 10**400))
        for tail in tails:
            with self.subTest(tail_bytes=len(tail)), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                write_events(root, prefix)
                replay = h.Replay(SHA)
                replay.read(root / "progress.jsonl")
                baseline = (replay.sequence, replay.offset, replay.summary({}), list(replay.records))
                write_events(root, prefix, tail + json.dumps(data[end]).encode()+b'\n')
                replay.read(root / "progress.jsonl", final=True)
                self.assertEqual(replay.error, "invalid_progress")
                self.assertEqual((replay.sequence, replay.offset, replay.records), (baseline[0], baseline[1], baseline[3]))
                self.assertEqual(replay.summary({})["running"], baseline[2]["running"])
                code, summary = self.publish(root, cli=True)
                self.assertEqual(code, 1)
                self.assertFalse(summary["success"])
                self.assertEqual(summary["counts"], baseline[2]["counts"])
                self.assertEqual((root / "progress.safe.jsonl").read_bytes(), b''.join(baseline[3]))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            write_events(root, prefix + [{**data[end], "elapsed_ms":(1 << 64) - 1}])
            _, summary = self.publish(root, cli=True)
            self.assertIsNone(summary["observation_error"])
            self.assertEqual(summary["running"][0]["elapsed_ms"], (1 << 64) - 1)

    def stub(self, root, mode):
        fixture = root / "fixture.json"
        data = events()
        end = next(i for i,e in enumerate(data) if e["type"] == "case_completed")+1
        prefix = data[:end] + [data[end]]
        terminal = events(("passed", "cancelled"))
        # The active second case keeps its start fact; cancellation isn't fabricated on hard kill.
        terminal = terminal[:-2] + [data[end]] + terminal[-2:]
        for i,e in enumerate(terminal):
            e["sequence"] = i+1
        fixture.write_text(json.dumps({"prefix":prefix, "all":data, "cancel":terminal}))
        stub = root / "stub.py"
        stub.write_text("""import json,os,signal,sys,time
from pathlib import Path
mode=sys.argv[1]
if '--help' in sys.argv:
    print('--progress-file' if mode != 'unsupported' else 'no supported option')
    raise SystemExit(0)
root=Path(sys.argv[2])
root.joinpath('argv.json').write_text(json.dumps(sys.argv[1:]))
data=json.loads(root.joinpath('fixture.json').read_text())
out=Path(sys.argv[sys.argv.index('--progress-file')+1])
def emit(items):
    with out.open('w') as f:
        for item in items: f.write(json.dumps(item)+'\\n'); f.flush()
print('private-sentinel',flush=True)
if mode=='success': emit(data['all']); raise SystemExit(0)
if mode=='detached':
    pid=os.fork()
    if pid==0:
        os.setsid()
        signal.signal(signal.SIGTERM,signal.SIG_IGN)
        signal.signal(signal.SIGINT,signal.SIG_IGN)
        root.joinpath('detached.pid').write_text(str(os.getpid()))
        while True: time.sleep(.05)
emit(data['prefix'])
if mode=='malformed':
    with out.open('a') as f: f.write(json.dumps(dict(data['all'][len(data['prefix'])],phase=chr(0xd800)))+'\\n'); f.flush()
if mode=='graceful':
    def stop(sig,frame): emit(data['cancel']); raise SystemExit(0)
    signal.signal(signal.SIGINT,stop)
    signal.signal(signal.SIGTERM,stop)
else: signal.signal(signal.SIGINT,signal.SIG_IGN)
while True: time.sleep(.05)
""")
        # Supervisor probes the executable, so use a thin argv-preserving launcher.
        launcher = root / "stub"
        launcher.write_text(f"#!/bin/sh\nexec {sys.executable} '{stub}' '{mode}' '{root}' \"$@\"\n")
        launcher.chmod(0o700)
        return launcher

    @unittest.skipUnless(sys.platform.startswith("linux"), "CI supervisor requires Linux")
    def test_actual_supervisor_live_output_graceful_stop_and_hard_kill(self):
        for mode, expected, complete in [("success",0,True), ("graceful",124,True), ("stuck",124,False), ("unsupported",2,False),
                                         ("malformed",1,False)]:
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                launcher = self.stub(root, mode)
                started = time.monotonic()
                result = subprocess.run(supervised([sys.executable, str(SCRIPT), "run", "--root", str(root),
                    "--timeout-seconds", ".6", "--grace-seconds", ".5", "--", str(launcher),
                    "--filter", "hello* $(touch unexpected)"]), capture_output=True, text=True,
                    env={**os.environ, "ASTRA_BUILD_SOURCE_GIT_SHA":SHA}, timeout=5)
                self.assertEqual(result.returncode, expected, result.stderr)
                self.assertLess(time.monotonic()-started, 4)
                self.assertNotIn("private-sentinel", result.stdout+result.stderr)
                code, summary = self.publish(root)
                self.assertEqual(summary["complete"], complete)
                self.assertEqual(code, 0 if mode == "success" else 1)
                if mode != "unsupported":
                    self.assertIn("[harness] PASSED", result.stdout)
                    self.assertIn("counts", result.stdout)
                    self.assertFalse((root / "unexpected").exists())
                else:
                    self.assertFalse((root / "argv.json").exists())
                if mode == "stuck":
                    self.assertEqual(summary["counts"]["running"], 1)
                    self.assertEqual(summary["counts"]["cancelled"], 0)
                if mode == "malformed":
                    self.assertEqual(summary["observation_error"], "invalid_progress")
                    self.assertEqual(summary["counts"]["passed"], 1)
                    self.assertEqual(summary["running"][0]["elapsed_ms"], 0)

    @unittest.skipUnless(sys.platform.startswith("linux"), "CI supervisor requires Linux")
    def test_user_cancel_is_forwarded_and_has_a_distinct_nonpassing_exit(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            launcher = self.stub(root, "graceful")
            process = subprocess.Popen(supervised([sys.executable, str(SCRIPT), "run", "--root", str(root),
                "--timeout-seconds", "10", "--grace-seconds", "1", "--", str(launcher)]),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                env={**os.environ, "ASTRA_BUILD_SOURCE_GIT_SHA":SHA})
            try:
                end = time.monotonic() + 3
                while not (root / "progress.jsonl").exists() and time.monotonic() < end:
                    time.sleep(.05)
                self.assertTrue((root / "progress.jsonl").exists())
                process.send_signal(signal.SIGINT)
                stdout, stderr = process.communicate(timeout=4)
                self.assertEqual(process.returncode, 130, stderr)
                self.assertNotIn("private-sentinel", stdout + stderr)
                _, summary = self.publish(root)
                self.assertEqual(summary["execution"]["termination"], "cancelled")
                self.assertFalse(summary["success"])
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()

    @unittest.skipUnless(sys.platform.startswith("linux"), "CI supervisor requires Linux")
    def test_cancel_finalization_survives_repeated_supervisor_signals(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            launcher = self.stub(root, "graceful")
            wrapper = root / "slow_finalizer.py"
            wrapper.write_text("import sys,time\n"
                f"sys.path.insert(0, {str(SCRIPT.parent)!r})\n"
                "import manual_harness as h\n"
                "original=h.write_json\n"
                "def write(path,value):\n"
                "    if path.name=='execution.json' and value.get('exit_code')==130: time.sleep(.15)\n"
                "    return original(path,value)\n"
                "h.write_json=write\n"
                "raise SystemExit(h.main())\n")
            process = subprocess.Popen(supervised([sys.executable, str(wrapper), "run", "--root", str(root),
                "--timeout-seconds", "10", "--grace-seconds", "1", "--", str(launcher)]),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                env={**os.environ, "ASTRA_BUILD_SOURCE_GIT_SHA":SHA})
            try:
                end = time.monotonic() + 3
                while not (root / "progress.jsonl").exists() and time.monotonic() < end:
                    time.sleep(.01)
                self.assertTrue((root / "progress.jsonl").exists())
                process.send_signal(signal.SIGINT)
                stdout, stderr = process.communicate(timeout=4)
                self.assertEqual(process.returncode, 130, stderr)
                self.assertNotIn("private-sentinel", stdout + stderr)
                execution = json.loads((root / "execution.json").read_text())
                self.assertEqual(execution, {"exit_code":130, "termination":"cancelled"})
                summary = json.loads((root / "summary.json").read_text())
                self.assertEqual(summary["execution"], execution)
                self.assertFalse(summary["success"])
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()

    @unittest.skipUnless(sys.platform.startswith("linux"), "existing process supervisor uses Linux subreaper")
    def test_existing_supervisor_reaps_separately_grouped_descendants_after_hard_stop(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            launcher = self.stub(root, "detached")
            pid = None
            try:
                result = subprocess.run(supervised([sys.executable, str(SCRIPT), "run", "--root", str(root),
                    "--timeout-seconds", ".6", "--grace-seconds", ".3", "--", str(launcher)]),
                    capture_output=True, text=True, env={**os.environ, "ASTRA_BUILD_SOURCE_GIT_SHA":SHA}, timeout=9)
                self.assertEqual(result.returncode, 124, result.stderr)
                pid = int((root / "detached.pid").read_text())
                with self.assertRaises(ProcessLookupError):
                    os.kill(pid, 0)
                _, summary = self.publish(root, "failure")
                self.assertFalse(summary["success"])
                self.assertEqual(summary["counts"]["running"], 1)
            finally:
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass


if __name__ == "__main__":
    unittest.main()
