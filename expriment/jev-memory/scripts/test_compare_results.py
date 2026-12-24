import unittest
from compare_results import compare


class ComparisonTest(unittest.TestCase):
    def test_rejects_different_fixtures_before_comparing_scores(self):
        with self.assertRaisesRegex(ValueError, "cases_sha256"):
            compare({"provenance": {"cases_sha256": "one"}}, {"provenance": {"cases_sha256": "two"}})

    def test_rejects_different_prices(self):
        with self.assertRaisesRegex(ValueError, "same rates"):
            compare({"provenance": {}, "prices_per_token": {"input": 1}},
                    {"provenance": {}, "prices_per_token": {"input": 2}})


    @staticmethod
    def summary(arms, rows=3):
        cost = {"tokens": {"reported_input": 24}, "calls": 3,
                "list_price_estimate_usd": 0.015, "estimate_complete": True}
        entry = dict.fromkeys(("selection_exact", "answer_pass", "precision",
                              "recall", "fp", "fn", "selection_reason",
                              "selector_latency_all", "total_latency"), 0)
        entry.update(rows=rows, selector_cost=cost, answer_cost=cost)
        return {"provenance": {"cases_sha256": "same", "repeat": 3},
                "prices_per_token": {}, "groups": {"core": {a: entry for a in arms}}}

    def test_rejects_after_only_arm(self):
        with self.assertRaisesRegex(ValueError, "evaluation arms"):
            compare(self.summary(["jev"]), self.summary(["jev", "no_jev"]))

    def test_rejects_before_only_arm(self):
        with self.assertRaisesRegex(ValueError, "evaluation arms"):
            compare(self.summary(["jev", "no_jev"]), self.summary(["jev"]))

    def test_rejects_different_rows(self):
        with self.assertRaisesRegex(ValueError, "row count"):
            compare(self.summary(["jev"]), self.summary(["jev"], rows=2))

    def test_rejects_zero_rows(self):
        with self.assertRaisesRegex(ValueError, "row count"):
            compare(self.summary(["jev"], rows=0), self.summary(["jev"], rows=0))

    def test_rejects_missing_group(self):
        with self.assertRaisesRegex(ValueError, "group missing"):
            compare(self.summary(["jev"]), self.summary(["jev"]), "stress")

    def test_matching_arms_keep_per_row_estimates(self):
        result = compare(self.summary(["jev", "no_jev"]), self.summary(["no_jev", "jev"]))
        self.assertEqual(set(result), {"jev", "no_jev"})
        self.assertEqual(result["jev"]["before"]["judge_usd_per_1000"], 5)
        self.assertEqual(result["jev"]["after"]["total_usd_per_1000"], 10)


if __name__ == "__main__":
    unittest.main()
