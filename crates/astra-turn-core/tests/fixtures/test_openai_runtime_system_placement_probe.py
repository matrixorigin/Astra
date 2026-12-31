"""Offline checks for the live placement probe. No credentials or network."""

import contextlib
import io
import json
from os.path import commonprefix
import unittest
from unittest.mock import Mock, patch

import openai_runtime_system_placement_probe as probe


class PlacementProbeTests(unittest.TestCase):
    def test_shared_cache_cannot_hide_the_old_layouts_cold_second_round(self):
        history = []

        def respond(body):
            if "tools" not in body:
                return {"choices": [{"message": {"content": "你好"}}]}, 0

            wire = json.dumps(body["messages"])
            cached = max(
                (len(commonprefix([prior, wire])) for prior in history), default=0
            )
            history.append(wire)
            call = {
                "id": str(len(history)),
                "type": "function",
                "function": {"name": "cache_probe", "arguments": '{"value":"warm"}'},
            }
            return {
                "choices": [{"message": {"role": "assistant", "tool_calls": [call]}}],
                "usage": {
                    "prompt_tokens": len(wire),
                    "prompt_cache_hit_tokens": cached,
                },
            }, 0

        with (
            patch.multiple(
                probe,
                BASE_URL="offline",
                API_KEY="offline",
                MODEL="offline",
                RUNS=2,
                CACHE_TOLERANCE_PP=5,
                request=respond,
                time=Mock(),
            ),
            contextlib.redirect_stdout(io.StringIO()) as output,
        ):
            self.assertEqual(probe.main(), 0)

        report = json.loads(output.getvalue()[output.getvalue().index("{") :])
        self.assertEqual(report["tail_cache_pass_by_round"], {"2": False, "3": True})
        self.assertTrue(report["after_user_cache_pass"])
        systems = [json.loads(wire)[0]["content"].splitlines()[0] for wire in history]
        self.assertEqual(len(set(systems)), 8)
        for i in range(0, len(systems), 3):
            self.assertEqual(systems[i : i + 3], [systems[i]] * 3)

    def test_cache_gate_needs_both_rounds_and_a_measured_reference(self):
        def ratios(second, third):
            return {"median_cache_ratio_by_round": {"2": second, "3": third}}

        baseline = ratios(0.95, 0.94)
        with patch.object(probe, "CACHE_TOLERANCE_PP", 5):
            self.assertFalse(probe.cache_gate(baseline, ratios(0, 0.94))[1])
            self.assertFalse(probe.cache_gate(ratios(0.93, 0.72), baseline)[1])
            self.assertTrue(probe.cache_gate(ratios(0.93, 0.91), baseline)[1])
