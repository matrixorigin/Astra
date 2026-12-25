import subprocess
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO

from run_cargo_test_filter import listed_tests, run


class FakeCargo:
    def __init__(self, listing, listing_code=0, test_code=0):
        self.listing = listing
        self.listing_code = listing_code
        self.test_code = test_code
        self.commands = []

    def __call__(self, command, **_kwargs):
        self.commands.append(command)
        if command[-1] == "--list":
            return subprocess.CompletedProcess(command, self.listing_code, stdout=self.listing)
        return subprocess.CompletedProcess(command, self.test_code)


LISTING = """\
cli::auth_flow::uc::tests::login_publishes_credentials: test
cli::auth_flow::uc::device_code::tests::polling_times_out: test

2 tests, 0 benchmarks
"""


def quiet(call):
    with redirect_stdout(StringIO()), redirect_stderr(StringIO()) as stderr:
        return call(), stderr.getvalue()


class RunCargoTestFilterTests(unittest.TestCase):
    def test_listing_keeps_only_test_names(self):
        self.assertEqual(listed_tests(LISTING), [
            "cli::auth_flow::uc::tests::login_publishes_credentials",
            "cli::auth_flow::uc::device_code::tests::polling_times_out",
        ])

    def test_selected_tests_run_with_the_same_arguments(self):
        cargo = FakeCargo(LISTING)
        code, _ = quiet(lambda: run("cli::auth_flow::uc::", ["--locked", "-p", "astra-cli", "--lib"], cargo))
        self.assertEqual(code, 0)
        self.assertEqual(cargo.commands, [
            ["cargo", "test", "--locked", "-p", "astra-cli", "--lib", "cli::auth_flow::uc::", "--", "--list"],
            ["cargo", "test", "--locked", "-p", "astra-cli", "--lib", "cli::auth_flow::uc::"],
        ])

    def test_a_filter_that_matches_nothing_fails_without_running(self):
        cargo = FakeCargo("\n0 tests, 0 benchmarks\n")
        code, stderr = quiet(lambda: run("renamed::module", ["-p", "astra-cli"], cargo))
        self.assertEqual(code, 1)
        self.assertIn("No tests match the filter 'renamed::module'", stderr)
        self.assertEqual(cargo.commands, [
            ["cargo", "test", "-p", "astra-cli", "renamed::module", "--", "--list"],
        ])

    def test_listing_and_test_failures_keep_their_exit_codes(self):
        cargo = FakeCargo("", listing_code=101)
        self.assertEqual(quiet(lambda: run("windows_", [], cargo))[0], 101)
        self.assertEqual(cargo.commands, [["cargo", "test", "windows_", "--", "--list"]])
        cargo = FakeCargo(LISTING, test_code=101)
        self.assertEqual(quiet(lambda: run("windows_", [], cargo))[0], 101)


if __name__ == "__main__":
    unittest.main()
