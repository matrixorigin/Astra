import os
import shutil
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path

from run_cargo_test_filter import executed_tests, run, stream_cargo


class FakeCargo:
    def __init__(self, output, returncode=0):
        self.output = output
        self.returncode = returncode
        self.commands = []

    def __call__(self, command):
        self.commands.append(command)
        return self.returncode, self.output


RAN = """\
running 2 tests
test cli::auth_flow::uc::tests::login_publishes_credentials ... ok
test cli::auth_flow::uc::device_code::tests::polling_times_out ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 6094 filtered out; finished in 0.20s

"""

IGNORED_ONLY = """\
running 1 test
test windows_probe ... ignored

test result: ok. 0 passed; 0 failed; 1 ignored; 0 measured; 0 filtered out; finished in 0.00s

"""


def quiet(call):
    with redirect_stdout(StringIO()), redirect_stderr(StringIO()) as stderr:
        return call(), stderr.getvalue()


class RunCargoTestFilterTests(unittest.TestCase):
    def test_executed_tests_sum_passed_and_failed_across_binaries(self):
        second = "test result: FAILED. 1 passed; 2 failed; 3 ignored; 0 measured; 0 filtered out\n"
        self.assertEqual(executed_tests(RAN + second), 5)
        self.assertEqual(executed_tests(IGNORED_ONLY), 0)

    def test_selected_tests_run_once_with_the_given_arguments(self):
        cargo = FakeCargo(RAN)
        code, _ = quiet(lambda: run("cli::auth_flow::uc::", ["--locked", "-p", "astra-cli", "--lib"], cargo))
        self.assertEqual(code, 0)
        self.assertEqual(cargo.commands, [
            ["cargo", "test", "--locked", "-p", "astra-cli", "--lib", "cli::auth_flow::uc::"],
        ])

    def test_a_filter_that_matches_nothing_fails(self):
        cargo = FakeCargo(
            "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 117 filtered out\n"
        )
        code, stderr = quiet(lambda: run("renamed::module", ["-p", "astra-cli"], cargo))
        self.assertEqual(code, 1)
        self.assertIn("No test matching the filter 'renamed::module' ran", stderr)

    def test_a_filter_that_selects_only_ignored_tests_fails(self):
        code, stderr = quiet(lambda: run("windows_", ["--lib"], FakeCargo(IGNORED_ONLY)))
        self.assertEqual(code, 1)
        self.assertIn("only ignored tests", stderr)

    def test_cargo_failures_keep_their_exit_code(self):
        self.assertEqual(quiet(lambda: run("windows_", [], FakeCargo("", returncode=101)))[0], 101)


@unittest.skipUnless(shutil.which("cargo"), "requires Cargo")
class RealCargoTests(unittest.TestCase):
    """Run the helper against a dependency-free crate outside the repository,
    so the repository toolchain pin does not apply."""

    def setUp(self):
        self.crate = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.crate)
        (self.crate / "src").mkdir()
        (self.crate / "Cargo.toml").write_text(
            '[package]\nname = "filter_probe"\nversion = "0.0.0"\nedition = "2021"\n'
        )
        (self.crate / "src" / "lib.rs").write_text(
            "#[test]\n#[ignore]\nfn windows_probe() { panic!(\"must not run\") }\n\n"
            "#[test]\nfn unix_probe() {}\n"
        )
        cwd = os.getcwd()
        os.chdir(self.crate)
        self.addCleanup(os.chdir, cwd)

    def run_filter(self, filter_name):
        args = ["--quiet", "--offline", "--lib", "--target-dir", str(self.crate / "target")]
        return quiet(lambda: run(filter_name, args, stream_cargo))

    def test_an_ignored_only_filter_fails_with_real_cargo(self):
        code, stderr = self.run_filter("windows_")
        self.assertEqual(code, 1, stderr)
        self.assertIn("only ignored tests", stderr)

    def test_a_filter_that_runs_a_test_passes_with_real_cargo(self):
        code, stderr = self.run_filter("unix_")
        self.assertEqual(code, 0, stderr)


if __name__ == "__main__":
    unittest.main()
