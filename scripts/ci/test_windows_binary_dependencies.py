import unittest

from check_windows_binary_dependencies import (
    MINIMUM_STACK_RESERVE,
    checked_stack_reserve,
    forbidden_dependencies,
    parse_dependencies,
)


class WindowsBinaryDependencyTests(unittest.TestCase):
    def test_static_crt_and_system_dependencies_are_allowed(self):
        output = """
Dump of file astra.exe

Image has the following dependencies:
  KERNEL32.dll
  WS2_32.dll
  api-ms-win-crt-runtime-l1-1-0.dll
  ucrtbase.dll
"""
        dependencies = parse_dependencies(output)
        self.assertEqual(forbidden_dependencies(dependencies), [])

    def test_redistributable_runtime_and_openssl_are_rejected(self):
        dependencies = parse_dependencies("""
  VCRUNTIME140.dll
  VCRUNTIME140_1.dll
  MSVCP140.dll
  MSVCR120.dll
  concrt140.dll
  libssl-3-x64.dll
  libcrypto-3-x64.dll
""")
        self.assertEqual(forbidden_dependencies(dependencies), [
            "concrt140.dll",
            "libcrypto-3-x64.dll",
            "libssl-3-x64.dll",
            "MSVCP140.dll",
            "MSVCR120.dll",
            "VCRUNTIME140.dll",
            "VCRUNTIME140_1.dll",
        ])

    def test_duplicate_dependencies_are_deduplicated(self):
        self.assertEqual(parse_dependencies("  KERNEL32.dll\n  kernel32.dll\n"), ["KERNEL32.dll"])

    def test_stack_reserve_must_be_at_least_eight_mib(self):
        self.assertEqual(
            checked_stack_reserve("  800000 size of stack reserve\n"),
            MINIMUM_STACK_RESERVE,
        )
        with self.assertRaisesRegex(RuntimeError, "below"):
            checked_stack_reserve("  100000 size of stack reserve\n")


if __name__ == "__main__":
    unittest.main()
