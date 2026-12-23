import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from threshold_sweep import sweep


class ThresholdSweepTest(unittest.TestCase):
    @staticmethod
    def evidence(expected, scores=(5699, 5700, 5701)):
        return {
            "cases": [{"id": "boundary"}],
            "rows": [{
                "case": "boundary", "arm": "jev", "expected": expected,
                "selection": {"method": "model", "candidates": [
                    {"index": i, "probability_bps": score}
                    for i, score in enumerate(scores)
                ]},
            }],
        }

    def check_counts(self, threshold, expected, scores=(5699, 5700, 5701)):
        result, = sweep(self.evidence(expected, scores), [threshold])["results"]
        self.assertEqual((result["selection_exact"], result["tp"], result["fp"], result["fn"]),
                         (1, len(expected), 0, 0))

    def test_equal_score_does_not_clear_decimal_threshold(self):
        self.check_counts(0.57, [2])

    def test_fractional_basis_point_threshold_is_not_rounded(self):
        self.check_counts(0.56995, [1, 2])
        self.check_counts(0.57005, [2])

    def test_probability_extremes_keep_strict_comparison(self):
        self.check_counts(0.0, [1, 2], (0, 1, 10000))
        self.check_counts(1.0, [], (9998, 9999, 10000))

    def test_cli_reports_exact_boundary_and_adjacent_thresholds(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence_path = Path(directory) / "evidence.json"
            evidence_path.write_text(json.dumps(self.evidence([2])))
            completed = subprocess.run(
                [sys.executable, str(Path(__file__).with_name("threshold_sweep.py")),
                 str(evidence_path), "--thresholds", "0.56995", "0.57", "0.57005"],
                capture_output=True, text=True, check=True, timeout=10,
            )
        results = json.loads(completed.stdout)["results"]
        self.assertEqual(
            [(r["selection_exact"], r["tp"], r["fp"], r["fn"]) for r in results],
            [(0, 1, 1, 0), (1, 1, 0, 0), (1, 1, 0, 0)],
        )


if __name__ == "__main__":
    unittest.main()
