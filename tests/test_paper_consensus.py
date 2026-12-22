import os
import tempfile
import unittest

_TMP = tempfile.TemporaryDirectory()
os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "paper.db")
os.environ["BOUNTY_STATE_DIR"] = os.path.join(_TMP.name, "bounty")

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


if __name__ == "__main__":
    unittest.main()
