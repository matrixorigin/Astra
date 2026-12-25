#!/usr/bin/env python3
"""Run a filtered `cargo test` and fail when no selected test runs.

Cargo exits successfully when a name filter matches nothing or only ignored
tests, so a renamed module would silently turn a focused CI step into a
no-op. This runs the tests once, echoes their output and counts the tests
that passed or failed in the libtest summaries.

    python scripts/ci/run_cargo_test_filter.py FILTER CARGO_TEST_ARG...
"""

import re
import subprocess
import sys


SUMMARY = re.compile(r"^test result: \w+\. (\d+) passed; (\d+) failed;")


def executed_tests(output):
    """Tests that passed or failed across every libtest summary."""
    return sum(
        int(match.group(1)) + int(match.group(2))
        for line in output.splitlines()
        if (match := SUMMARY.match(line))
    )


def stream_cargo(command):
    """Run Cargo, echo its test output as it arrives and return it.

    Output is relayed as raw bytes, so test output that the console code
    page cannot represent is neither rejected nor altered.
    """
    lines = []
    echo = getattr(sys.stdout, "buffer", None)
    with subprocess.Popen(command, stdout=subprocess.PIPE) as process:
        for raw in process.stdout:
            line = raw.decode("utf-8", errors="replace")
            if echo is None:
                sys.stdout.write(line)
            else:
                echo.write(raw)
            sys.stdout.flush()
            lines.append(line)
    return process.returncode, "".join(lines)


def run(filter_name, cargo_args, runner=stream_cargo):
    returncode, output = runner(["cargo", "test", *cargo_args, filter_name])
    if returncode != 0:
        return returncode
    executed = executed_tests(output)
    if executed == 0:
        print(
            f"No test matching the filter {filter_name!r} ran; it selects none or only ignored tests.",
            file=sys.stderr,
        )
        return 1
    print(f"Ran {executed} tests matching {filter_name!r}.", flush=True)
    return 0


def main(argv):
    if len(argv) < 1:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    return run(argv[0], argv[1:])


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
