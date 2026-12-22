import asyncio
import os
import tempfile
import unittest
from unittest.mock import patch

_TMP = tempfile.TemporaryDirectory()
os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "paper.db")
os.environ["BOUNTY_STATE_DIR"] = os.path.join(_TMP.name, "bounty")

import main
from main import paper_trade_consensus


def assessment(side="NO", confidence=0.8, probability=0.05, ok=True):
    return {"analysis_ok": ok, "recommendation": side, "confidence": confidence, "probability_yes": probability}


class PaperConsensusTests(unittest.TestCase):
    def test_one_confident_opinion_cannot_create_trade(self):
        results = {"fundamentals": assessment(), "rules": assessment("PASS", 0.2), "quant": assessment("PASS", 0.3), "contrarian": assessment("PASS", 0.2)}
        result = paper_trade_consensus(results, 0.87, 0.14)
        self.assertIsNone(result["side"])
        self.assertEqual(result["required"], 3)

    def test_three_of_four_matching_votes_pass(self):
        results = {"fundamentals": assessment(), "rules": assessment(), "quant": assessment(), "contrarian": assessment("PASS", 0.2)}
        result = paper_trade_consensus(results, 0.87, 0.14)
        self.assertEqual(result["side"], "no")
        self.assertEqual(result["agreement"], 3)
        self.assertEqual(len(result["eligible_roles"]), 3)

    def test_failed_analysis_fails_closed(self):
        results = {"fundamentals": assessment(), "rules": assessment(ok=False), "quant": assessment(), "contrarian": assessment()}
        result = paper_trade_consensus(results, 0.87, 0.14)
        self.assertIsNone(result["side"])
        self.assertEqual(result["eligible_roles"], [])

    def test_two_analysts_need_both_to_agree(self):
        results = {"fundamentals": assessment(), "rules": assessment()}
        result = paper_trade_consensus(results, 0.87, 0.14)
        self.assertEqual(result["side"], "no")
        self.assertEqual(result["required"], 2)

    def test_no_trade_when_edge_is_below_threshold(self):
        results = {"fundamentals": assessment("YES", 0.9, 0.5), "rules": assessment("YES", 0.9, 0.5), "quant": assessment("YES", 0.9, 0.5), "contrarian": assessment("YES", 0.9, 0.5)}
        result = paper_trade_consensus(results, 0.49, 0.51)
        self.assertIsNone(result["side"])


class OpenAICostGuardTests(unittest.TestCase):
    def test_metered_api_is_disabled_without_explicit_opt_in(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": "dummy-test-key"}, clear=True):
            self.assertFalse(main.openai_api_enabled())
            result = asyncio.run(main.run_research_director())
            self.assertFalse(result["ran"])
            self.assertIn("disabled", result["reason"])

    def test_metered_api_can_only_be_enabled_explicitly(self):
        with patch.dict(os.environ, {"OPENAI_API_ENABLED": "true"}, clear=True):
            self.assertTrue(main.openai_api_enabled())


if __name__ == "__main__":
    unittest.main()
