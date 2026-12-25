#!/usr/bin/env python3
"""Classify changed paths into Astra CI execution scopes.

The classifier is deliberately conservative: an unknown diff or a change to CI
itself enables every scope. Documentation and repository-governance changes are
handled by the always-on lightweight repository checks. The same event also
selects macOS runners by a static PR-author ID allowlist, with hosted execution
for known noneligible sources and no paid route for unavailable metadata.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys


# GitHub account IDs survive login renames. Login values are review annotations.
MACOS_RUNNER_AUTHORS = {
    39627130: "XuPeng-SH",
    52204121: "loveRhythm1990",
    26336316: "gouhongshen",
    49699333: "dependabot[bot]",
    2245572: "zuyu",
    4965857: "dengn",
    85048713: "MatrixAdventurer",
    176287284: "endlesschasey-ai",
    49832303: "aptend",
    169294: "fengttt",
    28526327: "plane-hjh",
    523063: "aunjgr",
    134036682: "Lundomn",
}
MACOS_SELF_HOSTED_LABELS = ["self-hosted", "macOS", "ARM64", "mac-arm64-mini"]
MACOS_MAIN_LABELS = ["self-hosted", "macOS", "ARM64", "mac-arm64-main"]


def select_macos_runner(event_name: str, event: dict, *, main_enabled: bool = False) -> list[str]:
    # Main has a dedicated host that never executes PR code.
    if main_enabled and event_name == "push" and isinstance(event, dict) and event.get("ref") == "refs/heads/main":
        return MACOS_MAIN_LABELS.copy()
    if event_name == "pull_request":
        if not isinstance(event, dict):
            return []
        pull_request = event.get("pull_request")
        author = pull_request.get("user") if isinstance(pull_request, dict) else None
        author_id = author.get("id") if isinstance(author, dict) else None
        if type(author_id) is not int or author_id <= 0:
            return []
        if author_id in MACOS_RUNNER_AUTHORS:
            return MACOS_SELF_HOSTED_LABELS.copy()
        return ["macos-15"]
    if (event_name == "push" and isinstance(event, dict)
            and isinstance(event.get("ref"), str) and event["ref"].startswith("refs/")):
        return ["macos-15"]
    return []


SCOPES = (
    "rust",
    "sdk",
    "web",
    "desktop",
    "desktop_stdio",
    "harness",
    "script_contracts",
    "test_cli",
    "test_runtime",
    "test_services",
    "test_core",
    "test_macos",
    "ci_contracts",
    "moi_compatibility",
    "online_core",
    "online_integration",
)
RUST_SCOPES = (
    "rust",
    "test_cli",
    "test_runtime",
    "test_services",
    "test_core",
    "test_macos",
    "online_core",
    "online_integration",
)
SERVICE_CRATES = {"services", "astra-turn-core", "astra-plan", "astra-prompts"}
LIGHTWEIGHT_ROOT_FILES = {
    ".editorconfig",
    ".gitattributes",
    ".gitignore",
    "CITATION.cff",
    "CODE_OF_CONDUCT.md",
    "CONTRIBUTING.md",
    "LICENSE",
    "README.md",
    "SUPPORT.md",
}


def _scopes(*enabled: str) -> dict[str, bool]:
    return {scope: scope in enabled for scope in SCOPES}


def _enable(result: dict[str, bool], *scopes: str) -> None:
    for scope in scopes:
        result[scope] = True


def _normalize(path: str) -> str:
    normalized = path.strip().replace("\\", "/")
    while normalized.startswith("./"):
        normalized = normalized[2:]
    return normalized


def _is_lightweight(path: str) -> bool:
    return (
        path in LIGHTWEIGHT_ROOT_FILES
        or path.endswith((".md", ".mdc"))
        or path.startswith(
            (
                ".agent/",
                ".claude/",
                ".cursor/",
                ".github/CODEOWNERS",
                ".github/ISSUE_TEMPLATE/",
                ".github/PULL_REQUEST_TEMPLATE.md",
                ".github/dependabot.yml",
                ".github/mergify.yml",
                ".github/release.yml",
                ".kiro/",
                "deployment/",
                "docs/",
                "monitoring/",
                "plans/",
                "scripts/",
            )
        )
    )


def _rust_scope_for(path: str, result: dict[str, bool]) -> None:
    _enable(result, "rust")
    parts = path.split("/")
    crate = parts[1] if len(parts) > 1 else ""
    is_test_only = "/tests/" in path or path.endswith(("/tests.rs", "/test.rs"))

    if crate == "astra-cli":
        _enable(result, "test_cli", "test_macos")
        return
    if crate == "runtime":
        _enable(result, "test_runtime")
        if is_test_only:
            if path == "crates/runtime/tests/client_compatibility.rs":
                # This ignored integration runs in the shared CLI job only.
                _enable(result, "test_cli")
            online_lane = "online_integration" if "/tests/" in path else "online_core"
            _enable(result, online_lane)
        else:
            # Runtime is consumed by the CLI and the bridge-hook tests in shard D.
            _enable(result, "test_cli", "test_core", "test_macos", "online_core", "online_integration")
        return
    if crate in SERVICE_CRATES:
        _enable(result, "test_services")
        if crate == "services":
            _enable(result, "online_core")
        elif crate == "astra-plan":
            _enable(result, "online_integration")
        elif crate == "astra-turn-core" and not is_test_only:
            _enable(result, "online_core")
        if not is_test_only:
            # These crates feed both runtime orchestration and CLI execution.
            _enable(result, "test_runtime", "test_cli", "test_macos")
        return

    _enable(result, "test_core", "test_macos")
    if not is_test_only:
        # Core crates are shared broadly. Keep their downstream behavioral gates
        # conservative; workspace clippy also compiles every downstream target.
        _enable(
            result,
            "test_services",
            "test_runtime",
            "test_cli",
            "online_core",
            "online_integration",
        )


def classify(paths: list[str], *, pull_request: bool = True) -> dict[str, bool]:
    normalized = {_normalize(path) for path in paths if _normalize(path)}
    if not normalized:
        return _scopes(*SCOPES)

    result = _scopes()
    for path in normalized:
        # Changes to routing or workflow behavior must exercise every route.
        if path.startswith((".github/workflows/", ".github/actions/", "scripts/ci/")) or path == "Makefile":
            return _scopes(*SCOPES)

        if path in {
            "Cargo.toml",
            "crates/astra-cli/src/cli/app_server.rs",
            "desktop/scripts/verify-stdio.mjs",
            "desktop/scripts/verify-stdio-release.sh",
            "desktop/src/main/astra-process.ts",
            "desktop/src/main/cli.ts",
            "desktop/src/main/index.ts",
            "desktop/src/main/turn-execution.ts",
        }:
            _enable(result, "desktop_stdio")

        if (
            path in {"Cargo.toml", "Cargo.lock", "rust-toolchain.toml"}
            or path.startswith((".cargo/", ".config/nextest"))
        ):
            _enable(result, *RUST_SCOPES)
            continue
        # Node/reflow consumers run on Linux; native Mac selection is separate
        # and monotone so a mixed diff still retains its native coverage.
        if path == ".nvmrc":
            _enable(result, "sdk", "web", "test_cli", "online_integration")
            continue
        if path.startswith("vendor/"):
            # Vendored Rust code is a compiler input, not an unknown-area
            # fallback. Keep downstream Rust lanes without unrelated Node tests.
            _enable(result, *RUST_SCOPES)
            continue
        if path.startswith("packages/python/") and not _is_lightweight(path):
            # The CLI job exercises both Python suites. Node uses the same peer.
            _enable(result, "test_cli")
            if path == "packages/python/fixture_stdio.py":
                _enable(result, "sdk")
            continue
        if path.startswith("packages/sdk/"):
            _enable(result, "sdk", "web")
            if path == "packages/sdk/src/explain-analyze-error-kinds.json":
                # Both Rust ErrorKind and the harness diagnostic validator consume it.
                _enable(result, "test_core", "ci_contracts")
            continue
        if path.startswith("web/"):
            _enable(result, "web")
            # browser_session_next_db_it drives both sides of the browser fixture.
            if (
                path.startswith("web/app/e2e/browser-session/")
                or path == "web/e2e/browser-session-recovery.mjs"
            ):
                _enable(result, "online_integration")
            continue
        if path.startswith("desktop/"):
            if not _is_lightweight(path):
                _enable(result, "desktop")
            continue
        if path.startswith("scripts/tui-reflow/"):
            _enable(result, "test_cli")
            continue
        if path.startswith("scripts/harness/"):
            _enable(result, "harness")
            continue
        if path.startswith(("scripts/e2e/", "scripts/load/", "scripts/schema/")):
            _enable(result, "script_contracts")
            continue
        if path.startswith("config/") or path in {".env.example", ".env.production.example"}:
            _enable(
                result,
                "rust",
                "test_core",
                "test_macos",
                "test_runtime",
                "online_core",
                "online_integration",
            )
            continue
        if path in {"Dockerfile", ".dockerignore"}:
            # Lint checks the pinned toolchain; core's repo_layout_contract
            # checks Docker stages and workspace inputs as well.
            _enable(result, "rust", "test_core", "test_macos")
            continue
        if path.startswith("crates/"):
            _rust_scope_for(path, result)
            continue
        if _is_lightweight(path):
            continue

        # A new or unclassified area must not silently bypass its relevant gate.
        return _scopes(*SCOPES)

    # Pushes keep the full consumer checks. On PRs, scripts can affect CI
    # contracts without changing the Rust consumer or its MatrixOne stack.
    backend = not pull_request or result["rust"] or any(
        path.startswith("deployment/") for path in normalized
    )
    result["moi_compatibility"] = backend
    if backend or ".nvmrc" in normalized or any(path.startswith("scripts/") for path in normalized):
        _enable(result, "ci_contracts")
    if backend and result["web"]:
        _enable(result, "online_integration")
    return result


def changed_paths_from_event() -> list[str]:
    event_path = os.environ.get("GITHUB_EVENT_PATH")
    if not event_path:
        raise RuntimeError("GITHUB_EVENT_PATH is not set")
    event = json.loads(Path(event_path).read_text(encoding="utf-8"))
    if "pull_request" in event:
        base = event["pull_request"]["base"]["sha"]
        pull_request_head = event["pull_request"]["head"]["sha"]
        head = os.environ.get("GITHUB_SHA")
        if not head:
            raise RuntimeError("GITHUB_SHA is not set for pull request scope detection")

        # GitHub tests pull requests at a synthetic merge commit. Diffing the
        # current base tip directly against the feature head also includes
        # base-only changes when the branches have diverged, which can select
        # unrelated expensive lanes. Trust the tested merge only after its
        # parents match the event's base and head commits exactly.
        parents = subprocess.check_output(
            ["git", "rev-list", "--parents", "-n", "1", head],
            stderr=subprocess.STDOUT,
            text=True,
        ).strip().split()
        if parents != [head, base, pull_request_head]:
            raise RuntimeError(
                "GITHUB_SHA is not the pull request merge commit described by the event"
            )
    else:
        base = event.get("before")
        head = event.get("after") or os.environ.get("GITHUB_SHA")
    if not base or not head or set(base) == {"0"}:
        return []
    # A rename affects both the source and destination scopes. Name-only
    # output with rename detection reports just the destination, which can
    # silently skip validation for the code removed from the source area.
    output = subprocess.check_output(
        ["git", "diff", "--no-renames", "--name-only", "-z", base, head],
        stderr=subprocess.STDOUT,
    )
    return [item.decode("utf-8") for item in output.split(b"\0") if item]


def emit(scopes: dict[str, bool], paths: list[str], *, fallback: str | None = None) -> None:
    if fallback:
        print(f"::warning::{fallback}; enabling every CI scope", file=sys.stderr)
    for scope in SCOPES:
        print(f"{scope}={'true' if scopes[scope] else 'false'}")
    print("changed_paths=" + (", ".join(sorted(paths)) or "<unknown; full fallback>"))

    try:
        event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
        labels = select_macos_runner(
            os.environ.get("GITHUB_EVENT_NAME", ""), event,
            main_enabled=os.environ.get("ASTRA_MACOS_MAIN_ENABLED") == "1"
        )
    except (KeyError, OSError, ValueError, TypeError):
        labels = []
    runner_json = json.dumps(labels, separators=(",", ":"))
    print("macos_runner=" + runner_json)

    github_output = os.environ.get("GITHUB_OUTPUT")
    if github_output:
        with Path(github_output).open("a", encoding="utf-8") as output:
            for scope in SCOPES:
                output.write(f"{scope}={'true' if scopes[scope] else 'false'}\n")
            output.write("macos_runner=" + runner_json + "\n")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("paths", nargs="*", help="explicit changed paths; omit in GitHub Actions")
    args = parser.parse_args()
    try:
        paths = args.paths or changed_paths_from_event()
        emit(classify(paths, pull_request=os.environ.get("GITHUB_EVENT_NAME") == "pull_request"), paths)
    except (
        OSError,
        RuntimeError,
        subprocess.CalledProcessError,
        KeyError,
        TypeError,
        ValueError,
    ) as error:
        # Scope detection is an optimization, never a reason to omit validation.
        emit(_scopes(*SCOPES), [], fallback=f"CI scope detection failed: {error}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
