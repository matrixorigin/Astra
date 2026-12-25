#!/usr/bin/env python3
"""Run a filtered `cargo test` and fail when the filter selects no tests.

Cargo exits successfully when a name filter matches nothing, so a renamed
module would silently turn a focused CI step into a no-op. This lists the
selected tests first, then runs them.

    python scripts/ci/run_cargo_test_filter.py FILTER CARGO_TEST_ARG...
"""

import subprocess
import sys


def listed_tests(output):
    """Test names from `cargo test -- --list` output."""
    return [line[: -len(": test")] for line in output.splitlines() if line.endswith(": test")]


def run(filter_name, cargo_args, runner=subprocess.run):
    command = ["cargo", "test", *cargo_args, filter_name]
    listing = runner([*command, "--", "--list"], stdout=subprocess.PIPE, text=True)
    if listing.returncode != 0:
        return listing.returncode
    tests = listed_tests(listing.stdout)
    if not tests:
        print(f"No tests match the filter {filter_name!r}.", file=sys.stderr)
        return 1
    print(f"Running {len(tests)} tests matching {filter_name!r}.", flush=True)
    return runner(command).returncode


def main(argv):
    if len(argv) < 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    return run(argv[0], argv[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
