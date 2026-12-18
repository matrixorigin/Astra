"""Validate meaningful failures of the current-capability editorial contract."""

from pathlib import Path
import unittest

from scripts.ci.validate_repository import (
    CORE_CAPABILITIES,
    capability_reference_errors,
    markdown_link_errors,
)

ROOT = Path(__file__).resolve().parents[2]
REFERENCE = ROOT / "docs/reference/capabilities.md"


class CapabilityReferenceTests(unittest.TestCase):
    def test_current_reference_has_complete_fields_and_valid_links(self):
        text = REFERENCE.read_text()
        self.assertEqual(capability_reference_errors(text), [])
        self.assertEqual(markdown_link_errors(REFERENCE, text), [])

    def test_mutations_fail_the_shared_validator(self):
        # Use stable test data so editing a link label cannot silently undo a mutation.
        header = (
            "| Capability | Status | Profiles | Default / flags | Dependencies | Implementation |"
            " Verification lane | Run evidence | Limits / tracking | Compatibility |\n"
            + "| --- " * 10 + "|"
        )
        rows = [
            f"| {name} | Beta | CLI | On | None | [Code](code.rs) | [Test](test.rs) | Pending | None | 1.x |"
            for name in sorted(CORE_CAPABILITIES)
        ]
        baseline = "\n".join([header, *rows])
        self.assertEqual(capability_reference_errors(baseline), [])
        cases = {
            "missing core row": "\n".join([header, *rows[1:]]),
            "duplicate row": baseline + "\n" + rows[0],
            "unsupported status": baseline.replace("| Beta |", "| Stable |", 1),
            "unsupported profile": baseline.replace("| CLI |", "| Ambient host |", 1),
            "empty field": baseline.replace("| None |", "|  |", 1),
            "missing local source": baseline.replace("[Code](code.rs)", "unverified", 1),
            "missing defect issue": baseline.replace("| Beta |", "| Known-broken |", 1),
            "invalid table header": baseline.replace("Run evidence", "Results", 1),
        }
        for reason, mutated in cases.items():
            with self.subTest(reason=reason):
                self.assertIn(reason, "\n".join(capability_reference_errors(mutated)))
        self.assertTrue(markdown_link_errors(REFERENCE, "[Broken](missing-implementation.rs)"))


if __name__ == "__main__":
    unittest.main()
