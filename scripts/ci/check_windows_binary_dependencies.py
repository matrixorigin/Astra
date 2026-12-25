#!/usr/bin/env python3
"""Reject portable Windows binaries that require redistributable runtime DLLs."""

import argparse
import re
import subprocess
from pathlib import Path


DEPENDENCY = re.compile(r"^\s*([A-Za-z0-9_.-]+\.dll)\s*$", re.IGNORECASE)
FORBIDDEN = re.compile(
    r"^(?:vcruntime|msvcp|msvcr|concrt|libssl|libcrypto)", re.IGNORECASE
)
STACK_RESERVE = re.compile(r"^\s*([0-9A-Fa-f]+)\s+size of stack reserve\s*$", re.IGNORECASE)
MINIMUM_STACK_RESERVE = 8 * 1024 * 1024


def parse_dependencies(output):
    """Extract DLL names from dumpbin /dependents output."""
    dependencies = {}
    for line in output.splitlines():
        match = DEPENDENCY.match(line)
        if match:
            name = match.group(1)
            dependencies.setdefault(name.lower(), name)
    return sorted(dependencies.values(), key=str.lower)


def forbidden_dependencies(dependencies):
    return [name for name in dependencies if FORBIDDEN.match(name)]


def checked_stack_reserve(output):
    values = [int(match.group(1), 16) for line in output.splitlines()
              if (match := STACK_RESERVE.match(line))]
    if not values:
        raise RuntimeError("no PE stack reserve was parsed")
    value = values[-1]
    if value < MINIMUM_STACK_RESERVE:
        raise RuntimeError(
            f"PE stack reserve {value} is below {MINIMUM_STACK_RESERVE} bytes"
        )
    return value


def dumpbin_output(binary, option):
    result = subprocess.run(
        ["dumpbin", "/nologo", option, str(binary)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"dumpbin {option} failed for {binary}: {result.stdout}{result.stderr}".strip()
        )
    return result.stdout


def check_binary(binary):
    dependencies = parse_dependencies(dumpbin_output(binary, "/dependents"))
    if not dependencies:
        raise RuntimeError(f"no DLL dependencies parsed for {binary}")
    print(f"{binary}: {', '.join(dependencies)}")
    forbidden = forbidden_dependencies(dependencies)
    if forbidden:
        raise RuntimeError(
            f"{binary} requires redistributable runtime DLLs: {', '.join(forbidden)}"
        )
    stack_reserve = checked_stack_reserve(dumpbin_output(binary, "/headers"))
    print(f"{binary}: stack reserve {stack_reserve} bytes")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binaries", type=Path, nargs="+")
    args = parser.parse_args()
    for binary in args.binaries:
        check_binary(binary)


if __name__ == "__main__":
    main()
