#!/usr/bin/env python3

from __future__ import annotations

from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from itertools import permutations
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cancel_stale_pr_runs import (  # noqa: E402
    ACTIVE_RUN_STATUSES,
    GitHubApi,
    MAX_SUPERSEDED_RUNS,
    RejectRedirects,
    SupersededHead,
    cancel_superseded_runs,
    parse_args,
    select_superseded_runs,
)


OLD_SHA = "a" * 40
CURRENT_SHA = "b" * 40
NEWER_SHA = "c" * 40
LATEST_SHA = "d" * 40


def workflow_run(
    run_id: int,
    *,
    sha: str = OLD_SHA,
    status: str = "in_progress",
    repository_id: int = 101,
    branch: str = "fix/runtime",
) -> dict[str, object]:
    return {
        "id": run_id,
        "name": "Test Suite",
        "status": status,
        "head_sha": sha,
        "head_branch": branch,
        "head_repository": {"id": repository_id, "full_name": "contributor/Astra"},
    }


class FakeApi:
    def __init__(self, runs: list[dict[str, object]]) -> None:
        self.runs = runs
        self.get_pr = Mock(side_effect=AssertionError("unexpected PR lookup"))
        self.listed_heads: list[str] = []
        self.cancelled: list[int] = []
        self.finished_before_cancel: set[int] = set()

    def list_runs(self, repository: str, head_sha: str, *, include_target: bool = False) -> list[dict[str, object]]:
        self.listed_heads.append(head_sha)
        return self.runs

    def cancel_run(self, repository: str, run_id: int) -> bool:
        if run_id in self.finished_before_cancel:
            return False
        self.cancelled.append(run_id)
        return True


class SelectSupersededRunsTests(unittest.TestCase):
    def test_selects_only_the_exact_fork_ref_sha_and_active_status(self) -> None:
        head = SupersededHead(101, "fix/runtime", OLD_SHA)
        runs = [
            workflow_run(1),
            workflow_run(2, sha=CURRENT_SHA),
            workflow_run(3, repository_id=202),
            workflow_run(4, branch="fix/other"),
            workflow_run(5, status="completed"),
            {"id": 6, "status": "queued", "head_sha": OLD_SHA},
        ]

        self.assertEqual(
            [run["id"] for run in select_superseded_runs(runs, head)], [1]
        )

    def test_deduplicates_a_run_observed_during_pagination(self) -> None:
        head = SupersededHead(101, "fix/runtime", OLD_SHA)
        run = workflow_run(7)

        self.assertEqual(
            [item["id"] for item in select_superseded_runs([run, run], head)], [7]
        )

    def test_every_controller_order_cancels_old_generations_only(self) -> None:
        runs = [
            workflow_run(1, sha=OLD_SHA),
            workflow_run(2, sha=CURRENT_SHA),
            workflow_run(3, sha=NEWER_SHA),
            workflow_run(4, sha=LATEST_SHA),
        ]

        for controller_order in permutations((OLD_SHA, CURRENT_SHA, NEWER_SHA)):
            with self.subTest(controller_order=controller_order):
                selected = {
                    int(run["id"])
                    for sha in controller_order
                    for run in select_superseded_runs(
                        runs, SupersededHead(101, "fix/runtime", sha)
                    )
                }

                self.assertEqual(selected, {1, 2, 3})


class GitHubApiTests(unittest.TestCase):
    def test_list_runs_filters_by_superseded_sha_and_follows_pagination(self) -> None:
        api = GitHubApi("test-token")
        second_page = "https://api.github.com/repos/matrixorigin/Astra/actions/runs?page=2"
        api._request = Mock(  # type: ignore[method-assign]
            side_effect=[
                (
                    json.dumps({"workflow_runs": [workflow_run(1)]}).encode(),
                    {"Link": f'<{second_page}>; rel="next"'},
                ),
                (json.dumps({"workflow_runs": [workflow_run(2)]}).encode(), {}),
            ]
        )

        self.assertEqual(
            [run["id"] for run in api.list_runs("matrixorigin/Astra", OLD_SHA)],
            [1, 2],
        )
        first_url = api._request.call_args_list[0].args[1]
        self.assertIn(f"head_sha={OLD_SHA}", first_url)
        self.assertIn("event=pull_request", first_url)

    def test_request_rejects_a_foreign_origin_before_sending_the_token(self) -> None:
        api = GitHubApi("test-token")

        with self.assertRaisesRegex(RuntimeError, "another origin"):
            api._request("GET", "https://example.test/steal")
        with self.assertRaisesRegex(RuntimeError, "another origin"):
            api._request("GET", "http://api.github.com/cleartext")

    def test_client_rejects_a_cleartext_api_root(self) -> None:
        with self.assertRaisesRegex(ValueError, "must use HTTPS"):
            GitHubApi("test-token", "http://api.github.com")

    def test_redirect_handler_never_forwards_the_token(self) -> None:
        handler = RejectRedirects()

        with self.assertRaisesRegex(RuntimeError, "through a redirect"):
            handler.redirect_request(
                Mock(),
                Mock(),
                302,
                "Found",
                {},
                "https://example.test/steal",
            )

    def test_pagination_cycle_fails_instead_of_waiting_forever(self) -> None:
        api = GitHubApi("test-token")
        repeated_page = (
            "https://api.github.com/repos/matrixorigin/Astra/actions/runs?page=2"
        )
        api._request = Mock(  # type: ignore[method-assign]
            return_value=(
                json.dumps({"workflow_runs": []}).encode(),
                {"Link": f'<{repeated_page}>; rel="next"'},
            )
        )

        with self.assertRaisesRegex(RuntimeError, "pagination"):
            api.list_runs("matrixorigin/Astra", OLD_SHA)

    def test_cancel_treats_a_completion_race_as_terminal(self) -> None:
        for code in (409, 500):
            with self.subTest(code=code):
                api = GitHubApi("test-token")
                api._request = Mock(  # type: ignore[method-assign]
                    side_effect=[
                        HTTPError("url", code, "Cancellation failed", {}, None),
                        (json.dumps({"status": "completed"}).encode(), {}),
                    ]
                )

                self.assertFalse(api.cancel_run("matrixorigin/Astra", 42))

    def test_cancel_preserves_errors_for_an_active_run(self) -> None:
        for code in (409, 500):
            with self.subTest(code=code):
                api = GitHubApi("test-token")
                active = json.dumps({"status": "in_progress"}).encode(), {}
                api._request = Mock(  # type: ignore[method-assign]
                    side_effect=[
                        HTTPError("url", code, "Cancellation failed", {}, None),
                        active,
                        active,
                        active,
                    ]
                )

                with (
                    patch("cancel_stale_pr_runs.time.sleep") as sleep,
                    self.assertRaisesRegex(RuntimeError, "refused to cancel active"),
                ):
                    api.cancel_run("matrixorigin/Astra", 42)
                self.assertEqual(sleep.call_count, 2)

    def test_cancel_waits_for_an_already_requested_cancellation(self) -> None:
        api = GitHubApi("test-token")
        api._request = Mock(  # type: ignore[method-assign]
            side_effect=[
                HTTPError("url", 409, "Conflict", {}, None),
                (json.dumps({"status": "in_progress"}).encode(), {}),
                (json.dumps({"status": "completed"}).encode(), {}),
            ]
        )

        with patch("cancel_stale_pr_runs.time.sleep") as sleep:
            self.assertFalse(api.cancel_run("matrixorigin/Astra", 42))
        sleep.assert_called_once()


class CancelSupersededRunsTests(unittest.TestCase):
    def test_cancels_every_active_status_but_not_completed_runs(self) -> None:
        runs = [
            workflow_run(index, status=status)
            for index, status in enumerate(sorted(ACTIVE_RUN_STATUSES), start=1)
        ]
        runs.append(workflow_run(100, status="completed"))
        api = FakeApi(runs)

        with redirect_stdout(StringIO()):
            found, cancelled = cancel_superseded_runs(
                api,
                "matrixorigin/Astra",
                SupersededHead(101, "fix/runtime", OLD_SHA),
            )

        self.assertEqual(
            (found, cancelled),
            (len(ACTIVE_RUN_STATUSES), len(ACTIVE_RUN_STATUSES)),
        )
        self.assertEqual(api.listed_heads, [OLD_SHA])

    def test_completion_race_is_not_reported_as_a_failed_cancellation(self) -> None:
        api = FakeApi([workflow_run(1), workflow_run(2)])
        api.finished_before_cancel.add(2)

        with redirect_stdout(StringIO()):
            found, cancelled = cancel_superseded_runs(
                api,
                "matrixorigin/Astra",
                SupersededHead(101, "fix/runtime", OLD_SHA),
            )

        self.assertEqual((found, cancelled), (2, 1))
        self.assertEqual(api.cancelled, [1])

    def test_one_failure_does_not_prevent_other_runs_from_being_cancelled(self) -> None:
        api = Mock()
        api.list_runs.return_value = [workflow_run(1), workflow_run(2)]
        api.cancel_run.side_effect = [RuntimeError("transient failure"), True]

        with (
            redirect_stderr(StringIO()),
            redirect_stdout(StringIO()),
            self.assertRaisesRegex(RuntimeError, "failed to cancel 1 workflow run"),
        ):
            cancel_superseded_runs(
                api,
                "matrixorigin/Astra",
                SupersededHead(101, "fix/runtime", OLD_SHA),
            )

        self.assertEqual(
            [call.args for call in api.cancel_run.call_args_list],
            [("matrixorigin/Astra", 1), ("matrixorigin/Astra", 2)],
        )

    def test_unexpected_cancellation_fanout_fails_before_mutation(self) -> None:
        api = FakeApi(
            [workflow_run(run_id) for run_id in range(1, MAX_SUPERSEDED_RUNS + 2)]
        )

        with self.assertRaisesRegex(RuntimeError, "unexpectedly large"):
            cancel_superseded_runs(
                api,
                "matrixorigin/Astra",
                SupersededHead(101, "fix/runtime", OLD_SHA),
            )

        self.assertEqual(api.cancelled, [])


class DraftCancellationTests(unittest.TestCase):
    repo = "matrixorigin/Astra"
    head = SupersededHead(101, "fix/runtime", OLD_SHA)
    pr = {"state": "open", "draft": True,
          "head": {"sha": OLD_SHA, "ref": "fix/runtime", "repo": {"id": 101}}}

    @staticmethod
    def ready(run_id, name="test", title="Test Suite pr=12 base=abc", event="pull_request", **kwargs):
        return {**workflow_run(run_id, **kwargs), "event": event,
                "path": f".github/workflows/{name}.yml", "display_title": title, "pull_requests": []}

    def test_only_prior_ready_runs_for_this_pr_are_cancelled(self):
        api = FakeApi([
            self.ready(1),
            self.ready(2, "static-checks", "Static Checks pr=12"),
            self.ready(3, "harness-regression", "Harness regression (live) pr=12", "pull_request_target"),
            self.ready(4, title="Test Suite pr=123 base=abc"),
            self.ready(5, title="Draft / Test Suite pr=12 base=abc"),
            self.ready(6, "static-checks", "Draft / Static Checks pr=12"),
            self.ready(7, "supersede-pr-runs", event="pull_request_target"),
            self.ready(8, event="push"),
            self.ready(9, branch="different"),
            self.ready(10, sha=NEWER_SHA),
            self.ready(11, repository_id=102),
            self.ready(12, status="completed"),
        ])
        def after_listing(repo, number):
            self.assertEqual((repo, number), (self.repo, 12))
            self.assertEqual(api.listed_heads, [OLD_SHA])
            # A subsequent Ready event on this SHA must not be swept up.
            api.runs.append(self.ready(13))
            return self.pr

        api.get_pr = after_listing
        with redirect_stdout(StringIO()):
            cancel_superseded_runs(api, self.repo, self.head, draft_pr=12)
        self.assertEqual(api.cancelled, [1, 2, 3])

    def test_delayed_draft_controller_cannot_cancel_ready_or_changed_pr(self):
        for change in ({"draft": False}, {"state": "closed"}, {"draft": None},
                       {"head": {**self.pr["head"], "sha": CURRENT_SHA}},
                       {"head": {**self.pr["head"], "repo": None}}):
            with self.subTest(change=change), redirect_stdout(StringIO()):
                api = FakeApi([self.ready(1)])
                api.get_pr = Mock(return_value={**self.pr, **change})
                cancel_superseded_runs(api, self.repo, self.head, draft_pr=12)
                self.assertEqual(api.cancelled, [])

    def test_synchronize_cancels_both_groups_on_the_previous_head(self):
        runs = [self.ready(1), self.ready(2, title="Draft / Test Suite pr=12 base=abc"),
                self.ready(3, "static-checks", "Static Checks pr=12"),
                self.ready(4, "static-checks", "Draft / Static Checks pr=12"),
                self.ready(5, "pr-title", "Check PR title"),
                self.ready(6, "pr-title", "Draft: PR metadata"),
                self.ready(7, sha=NEWER_SHA)]
        api = FakeApi(runs)
        with redirect_stdout(StringIO()):
            cancel_superseded_runs(api, self.repo, self.head)
        self.assertEqual(api.cancelled, [1, 2, 3, 4, 5, 6])

    def test_live_state_failure_never_cancels(self):
        api = FakeApi([self.ready(1)])
        api.get_pr = Mock(side_effect=RuntimeError("unavailable"))
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            cancel_superseded_runs(api, self.repo, self.head, draft_pr=12)
        self.assertEqual(api.cancelled, [])


class ArgumentContractTests(unittest.TestCase):
    def test_option_shaped_head_ref_remains_a_value(self) -> None:
        args = parse_args(
            [
                "--repository=matrixorigin/Astra",
                "--head-repository-id=101",
                "--head-ref=--repository",
                f"--superseded-head-sha={OLD_SHA}",
            ]
        )

        self.assertEqual(args.head_ref, "--repository")


class WorkflowSecurityContractTests(unittest.TestCase):
    def test_controller_executes_only_the_trusted_base_revision(self) -> None:
        workflow = (
            Path(__file__).resolve().parents[2]
            / ".github/workflows/supersede-pr-runs.yml"
        ).read_text(encoding="utf-8")

        for required in (
            "pull_request_target:",
            "actions: write",
            "contents: read",
            "ref: ${{ github.workflow_sha }}",
            "persist-credentials: false",
            "github.event.pull_request.head.repo.full_name != github.repository",
            "SUPERSEDED_HEAD_SHA: ${{ github.event.before }}",
            "github.event.pull_request.head.sha",
            '--draft-pr="$PR_NUMBER"',
            "python3 scripts/ci/cancel_stale_pr_runs.py",
            '--head-ref="$HEAD_REF"',
        ):
            with self.subTest(required=required):
                self.assertIn(required, workflow)
        permissions = workflow.partition("permissions:\n")[2].partition("\n\n")[0]
        self.assertEqual(permissions, "  actions: write\n  contents: read\n  pull-requests: read")
        self.assertEqual(workflow.count("uses: actions/checkout@"), 1)
        refs = [
            line.strip()
            for line in workflow.splitlines()
            if line.strip().startswith("ref:")
        ]
        self.assertEqual(refs, ["ref: ${{ github.workflow_sha }}"])
        self.assertNotIn("secrets.", workflow)
        self.assertNotRegex(workflow, r"(?m)^\s*concurrency:")

    def test_pull_request_concurrency_isolated_by_pr_number(self) -> None:
        root = Path(__file__).resolve().parents[2]
        expected = "${{ github.event.pull_request.number"
        for relative in (
            ".github/workflows/harness-regression.yml",
            ".github/workflows/pr-title.yml",
            ".github/workflows/static-checks.yml",
            ".github/workflows/test.yml",
        ):
            with self.subTest(workflow=relative):
                self.assertIn(expected, (root / relative).read_text(encoding="utf-8"))

    def test_draft_transitions_dispatch_without_a_new_commit(self) -> None:
        workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
        for name in ("test", "static-checks", "harness-regression", "pr-title"):
            with self.subTest(workflow=name):
                event = "pull_request_target" if name == "harness-regression" else "pull_request"
                workflow = (workflows / f"{name}.yml").read_text(encoding="utf-8")
                trigger = workflow.split(f"\n  {event}:\n", 1)[1].split("\n\n", 1)[0]
                types = next(line.split(":", 1)[1].strip() for line in trigger.splitlines()
                             if line.strip().startswith("types:"))
                events = {value.strip() for value in types.strip("[]").split(",")}
                expected = {"opened", "synchronize", "reopened", "ready_for_review"}
                expected.add("edited" if name == "pr-title" else "converted_to_draft")
                self.assertEqual(events, expected)

    def test_cancellation_bound_covers_every_pull_request_workflow(self) -> None:
        workflows = Path(__file__).resolve().parents[2] / ".github/workflows"
        pull_request_workflows = [
            path.name
            for pattern in ("*.yml", "*.yaml")
            for path in workflows.glob(pattern)
            if "\n  pull_request:\n" in path.read_text(encoding="utf-8")
        ]

        self.assertEqual(
            sorted(pull_request_workflows),
            ["pr-title.yml", "static-checks.yml", "test.yml"],
        )
        # A rapid Ready transition may leave both groups active on one SHA.
        self.assertLessEqual(2 * len(pull_request_workflows), MAX_SUPERSEDED_RUNS)

    def test_pr_jobs_do_not_resist_workflow_cancellation(self) -> None:
        root = Path(__file__).resolve().parents[2]
        for relative in (
            ".github/workflows/static-checks.yml",
            ".github/workflows/test.yml",
        ):
            workflow = (root / relative).read_text(encoding="utf-8")
            job_level_always = [
                line
                for line in workflow.splitlines()
                if line.startswith("    if:") and "always()" in line
            ]
            with self.subTest(workflow=relative):
                self.assertEqual(job_level_always, [])
                self.assertIn("if: ${{ !cancelled()", workflow)


if __name__ == "__main__":
    unittest.main()
