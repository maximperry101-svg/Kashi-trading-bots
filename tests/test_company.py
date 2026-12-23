import asyncio
import importlib
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

KEY_NAMES = ("OPENAI_API_KEY", "OPENAI_API_ENABLED", "COMPANY_METERED_AI", "OPENROUTER_API_KEY", "Open_key_free",
             "GEMINI_API_KEY", "Gemini_api_key", "COLLABORATION_SECRET", "STAGING_BASE_URL", "COMPANY_DRAFTS_PER_CYCLE")

BOUNTY_STATUS = {
    "agent": {"state": "online"},
    "bid_history": [
        {"bounty_id": "bid-small", "title": "Small bid", "payout_cents": 500, "status": "active"},
        {"bounty_id": "bid-big", "title": "Big bid", "payout_cents": 3000, "status": "active"},
        {"bounty_id": "bid-lost", "title": "Lost bid", "payout_cents": 9000, "status": "rejected"},
    ],
    "bounties": [
        {"bounty_id": "open-low", "title": "Low", "status": "open", "budget_or_payout_usd": 10, "recommendation": "low priority"},
        {"bounty_id": "open-high", "title": "High", "status": "open", "budget_or_payout_usd": 80, "recommendation": "priority review"},
        {"bounty_id": "open-excluded", "title": "Excluded", "status": "open", "budget_or_payout_usd": 500, "recommendation": "exclude"},
    ],
    "work_queue": {"assignments": [
        {"bounty_id": "claimed-1", "title": "Claimed work", "status": "claimed", "payout_usd": 15, "work_packet": {"internal_draft": None}},
    ]},
}


class CompanyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.saved = {k: os.environ.get(k) for k in KEY_NAMES}
        for k in KEY_NAMES:
            os.environ.pop(k, None)
        os.environ["DATABASE_PATH"] = os.path.join(self.tmp.name, "company.db")
        sys.modules.pop("main", None)
        self.main = importlib.import_module("main")

    def tearDown(self):
        for k, v in self.saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        self.tmp.cleanup()

    def test_mixed_case_railway_keys_are_accepted(self):
        os.environ["Gemini_api_key"] = "gem-mixed"
        os.environ["Open_key_free"] = "or-mixed"
        self.assertEqual(self.main.gemini_key(), "gem-mixed")
        self.assertEqual(self.main.openrouter_key(), "or-mixed")
        self.assertEqual(self.main.provider_keys(), {"openrouter": True, "gemini": True, "openai": False})

    def test_uppercase_keys_preferred_and_wrapped_values_cleaned(self):
        os.environ["GEMINI_API_KEY"] = '"gem-upper"'
        os.environ["Gemini_api_key"] = "gem-mixed"
        os.environ["OPENROUTER_API_KEY"] = "OPENROUTER_API_KEY=or-upper"
        self.assertEqual(self.main.gemini_key(), "gem-upper")
        self.assertEqual(self.main.openrouter_key(), "or-upper")

    def test_openai_only_when_enabled(self):
        os.environ["OPENAI_API_KEY"] = "sk-test"
        self.assertEqual(self.main.openai_key(), "")
        os.environ["OPENAI_API_ENABLED"] = "true"
        self.assertEqual(self.main.openai_key(), "sk-test")

    def test_select_targets_prefers_assignments_then_highest_value_bids(self):
        chosen = self.main.select_targets(BOUNTY_STATUS, {}, set(), limit=3)
        self.assertEqual([(t["bounty_id"], t["kind"]) for t in chosen],
                         [("claimed-1", "deliverable_draft"), ("bid-big", "delivery_plan"), ("bid-small", "delivery_plan")])
        chosen = self.main.select_targets(BOUNTY_STATUS, {}, {"claimed-1:deliverable_draft", "bid-big:delivery_plan", "bid-small:delivery_plan"}, limit=5)
        self.assertEqual([(t["bounty_id"], t["kind"]) for t in chosen], [("open-high", "proposal"), ("open-low", "proposal")])

    def test_collaboration_generates_stores_and_posts_drafts(self):
        os.environ["Open_key_free"] = "or-mixed"
        os.environ["COLLABORATION_SECRET"] = "shared"
        posted = []

        async def fake_generate(prompt):
            return "openrouter:openrouter/free", "Tailored draft content for this bounty with concrete steps and acceptance checks.", []

        class FakeResponse:
            status_code = 200
            text = "ok"

        class FakeClient:
            def __init__(self, *a, **k): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *a): return False
            async def post(self, url, json=None, headers=None):
                posted.append((url, json, headers))
                return FakeResponse()

        with patch.object(self.main, "generate_text", fake_generate), patch.object(self.main.httpx, "AsyncClient", FakeClient):
            result = asyncio.run(self.main.collaborate(BOUNTY_STATUS, {}))
            second = asyncio.run(self.main.collaborate(BOUNTY_STATUS, {}))
        self.assertEqual(result["generated"], 3)
        self.assertEqual(result["posted"], 3)
        self.assertEqual(second["generated"], 2)  # the two remaining open bounties that still lack drafts
        self.assertTrue(posted[0][0].endswith("/api/bounty/collaborate"))
        self.assertEqual(posted[0][2]["X-Collaboration-Token"], "shared")
        self.assertTrue(all(d["source"] == "autonomous-company" for d in posted[0][1]["drafts"]))
        drafts = self.main.list_drafts()
        self.assertEqual(len(drafts), 5)
        self.assertTrue(all(d["posted"] == 1 for d in drafts))

    def test_failed_post_keeps_draft_pending_for_retry(self):
        os.environ["GEMINI_API_KEY"] = "g"
        self.main.save_draft({"bounty_id": "b", "kind": "proposal", "title": "t"}, "gemini:x", "A proposal draft long enough to store.")

        class FakeResponse:
            status_code = 401
            text = "Collaboration token required."

        class FakeClient:
            def __init__(self, *a, **k): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *a): return False
            async def post(self, url, json=None, headers=None): return FakeResponse()

        with patch.object(self.main.httpx, "AsyncClient", FakeClient):
            result = asyncio.run(self.main.post_pending_drafts())
        self.assertEqual(result["posted"], 0)
        self.assertIn("401", result["result"])
        self.assertEqual(self.main.list_drafts()[0]["posted"], 0)

    def test_generate_text_falls_back_from_openrouter_to_gemini(self):
        os.environ["OPENROUTER_API_KEY"] = "or"
        os.environ["GEMINI_API_KEY"] = "gem"
        calls = []

        class BrokenOpenAI:
            def __init__(self, *a, **k): pass
            async def __aenter__(self):
                calls.append("openrouter"); raise RuntimeError("429")
            async def __aexit__(self, *a): return False

        class FakeResp:
            status_code = 200
            def raise_for_status(self): pass
            def json(self): return {"candidates": [{"content": {"parts": [{"text": "Gemini draft text"}]}}]}

        class FakeClient:
            def __init__(self, *a, **k): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *a): return False
            async def post(self, *a, **k):
                calls.append("gemini"); return FakeResp()

        with patch.object(self.main, "AsyncOpenAI", BrokenOpenAI), patch.object(self.main.httpx, "AsyncClient", FakeClient):
            provider, text, attempts = asyncio.run(self.main.generate_text("prompt"))
        self.assertEqual(calls, ["openrouter", "gemini"])
        self.assertTrue(provider.startswith("gemini"))
        self.assertEqual(text, "Gemini draft text")

    def test_endpoints(self):
        from fastapi.testclient import TestClient
        self.main.save_draft({"bounty_id": "b", "kind": "proposal", "title": "t"}, "gemini:x", "A proposal draft long enough to store.")
        c = TestClient(self.main.app)
        self.assertEqual(c.get("/health").status_code, 200)
        d = c.get("/api/drafts").json()
        self.assertEqual(d["count"], 1)
        s = c.get("/api/status").json()
        self.assertEqual(s["collaboration"]["draft_count"], 1)
        self.assertIn("providers", s)


if __name__ == "__main__":
    unittest.main()
