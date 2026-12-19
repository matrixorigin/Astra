"""Cross-workflow contracts for same-head transitions and Mergify admission."""

from pathlib import Path
import re
import subprocess
import sys
import unittest

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
from cancel_stale_pr_runs import parse_args  # noqa: E402


GITHUB = Path(__file__).resolve().parents[2] / ".github"


def load_workflow(name):
    # PyYAML resolves the unquoted GitHub Actions key "on" as a YAML 1.1 boolean.
    workflow = yaml.safe_load((GITHUB / "workflows" / f"{name}.yml").read_text())
    if True in workflow:
        workflow["on"] = workflow.pop(True)
    return workflow


def render(template, draft, number=42):
    """Evaluate only the PR fields and two-way names used by these workflows."""
    def field(match):
        expr = match[1].strip()
        if expr == "github.workflow":
            return "workflow"
        if expr in ("github.event.pull_request.number", "github.event.pull_request.number || github.ref"):
            return str(number)
        choice = re.fullmatch(r"github\.event\.pull_request\.draft && '([^']+)' \|\| '([^']*)'", expr)
        if choice:
            return choice[1 if draft else 2]
        raise ValueError(f"Unexpected workflow expression: {expr}")

    return re.sub(r"\$\{\{(.*?)\}\}", field, template)


class DraftQueueTests(unittest.TestCase):
    def test_delayed_draft_cannot_supersede_ready_on_the_same_commit(self):
        for name in ("test", "static-checks", "harness-regression", "pr-title"):
            with self.subTest(workflow=name):
                concurrency = load_workflow(name)["concurrency"]
                self.assertIs(concurrency["cancel-in-progress"], True)
                group = concurrency["group"]
                self.assertNotEqual(render(group, True), render(group, False))
                for draft in (True, False):
                    self.assertNotEqual(render(group, draft), render(group, draft, 43))

    def test_controller_routes_both_transitions_to_the_correct_head(self):
        workflow = load_workflow("supersede-pr-runs")
        self.assertEqual(set(workflow["on"]["pull_request_target"]["types"]),
                         {"synchronize", "converted_to_draft"})
        job = workflow["jobs"]["cancel-stale-runs"]
        step = next(s for s in job["steps"] if "run" in s)
        # Capture the argv of the actual shell step without calling GitHub.
        script = 'set -eu\npython3() { printf "%s\\n" "$@"; }\n' + step["run"]
        for action, head, number in (("synchronize", "a", None), ("converted_to_draft", "b", 42)):
            with self.subTest(action=action):
                result = subprocess.run(["bash", "-c", script], check=True, capture_output=True,
                                        text=True, env={"ACTION": action, "SUPERSEDED_HEAD_SHA": "a" * 40,
                                                        "CURRENT_HEAD_SHA": "b" * 40, "PR_NUMBER": "42",
                                                        "REPOSITORY": "matrixorigin/Astra",
                                                        "HEAD_REPOSITORY_ID": "123", "HEAD_REF": "topic"})
                args = parse_args(result.stdout.splitlines()[1:])
                self.assertEqual(args.superseded_head_sha, head * 40)
                self.assertEqual(args.draft_pr, number)

    def test_metadata_check_isolated_on_drafts(self):
        title = load_workflow("pr-title")["jobs"]["title"]["name"]
        self.assertEqual(render(title, False), "Check PR title")
        self.assertNotEqual(render(title, True), render(title, False))

    def test_auto_queue_and_merge_require_real_ready_checks(self):
        config = yaml.safe_load((GITHUB / "mergify.yml").read_text())
        queue = next(q for q in config["queue_rules"] if q["name"] == "main")
        self.assertEqual(queue["branch_protection_injection_mode"], "queue")
        self.assertEqual(queue["queue_conditions"], queue["merge_conditions"])
        automatic = [r for r in config["pull_request_rules"] if "queue" in r["actions"]]
        self.assertTrue(automatic)
        for rule in automatic:
            self.assertEqual(rule["actions"]["queue"]["name"], "main")
            self.assertIn("-draft", rule["conditions"])
        required = {"-draft"}
        for workflow, job, expected in (
            ("static-checks", "check", "check"),
            ("test", "test-online-core", "Test: online (core)"),
        ):
            template = load_workflow(workflow)["jobs"][job]["name"]
            self.assertEqual(render(template, False), expected)
            self.assertNotIn(render(template, True), ("check", "Test: online (core)"))
            required.add(f"check-success=@github-actions/{expected}")
        for phase in ("queue_conditions", "merge_conditions"):
            with self.subTest(phase=phase):
                self.assertTrue(required.issubset(queue[phase]), required.difference(queue[phase]))
