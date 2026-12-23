import hashlib
import hmac
import json
import os
import tempfile
import time
import unittest
from unittest.mock import patch

if not os.environ.get("DATABASE_PATH") or os.environ["DATABASE_PATH"].startswith("/data/"):
    _TMP = tempfile.TemporaryDirectory()
    os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "command_center.db")
    os.environ.setdefault("BOUNTY_STATE_DIR", os.path.join(_TMP.name, "bounty"))

import httpx
import bounty_ops

OWNER_PW = "owner-pw-for-tests-only"
SECRET_ENV = {
    "OWNER_CONTROL_PASSWORD": OWNER_PW,
    "OPENAI_API_KEY": "sk-test-openai-secret-value",
    "OPENROUTER_API_KEY": "sk-or-v1-test-secret-value",
    "GEMINI_API_KEY": "gemini-test-secret-value",
    "COLLABORATION_SECRET": "collab-test-secret-value",
    "GH_TOKEN": "ghp_test_secret_value",
}

RIVERSIDE = {
    "_id": "mb-riverside", "status": "open", "flow": "bid", "currency": "usd", "version": 3,
    "title": "Find 20 Riverside Small Businesses for AI Audits",
    "description": "Find 20 small businesses in Riverside, California that could benefit from a paid AI audit focused on saving owners time. Provide the business name and a public website or contact route for each lead.",
    "verification": "1) Submit a list of 20 distinct small businesses.",
    "budget_cents": 2000,
}
MAZE = {
    "_id": "mb-maze", "status": "open", "flow": "bid", "currency": "usd", "version": 1,
    "title": "Build a Playable Browser Maze Game",
    "description": "Build a playable browser maze game with plain HTML, CSS and JavaScript.",
    "verification": "Game is playable in a browser.",
    "budget_cents": 8500,
}


def owner_headers():
    ts = str(int(time.time()))
    sig = hmac.new(OWNER_PW.encode(), ts.encode(), hashlib.sha256).hexdigest()
    return {"Authorization": "Bearer " + ts + "." + sig}


class FakeResponse:
    def __init__(self, status_code, payload):
        self.status_code = status_code
        self._payload = payload
        self.text = json.dumps(payload)

    def json(self):
        return self._payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise httpx.HTTPStatusError("error", request=httpx.Request("GET", "https://example.invalid"),
                                        response=httpx.Response(self.status_code, json=self._payload))


class FakeBountyClient:
    """Stands in for httpx.AsyncClient so no request ever reaches trybounty.ai."""
    bounties: dict = {}
    calls: list = []
    bid_status = 200

    def __init__(self, *a, **k):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def get(self, url, headers=None, params=None):
        FakeBountyClient.calls.append(("GET", url))
        bounty_id = url.rstrip("/").rsplit("/", 1)[-1]
        b = FakeBountyClient.bounties.get(bounty_id)
        if b is None:
            return FakeResponse(404, {"error": {"code": "NOT_FOUND"}})
        return FakeResponse(200, {"bounty": b})

    async def post(self, url, headers=None, json=None):
        FakeBountyClient.calls.append(("POST", url, json))
        if FakeBountyClient.bid_status != 200:
            return FakeResponse(FakeBountyClient.bid_status, {"error": {"code": "BID_REJECTED", "message": "no"}})
        return FakeResponse(200, {"bid": {"id": "bid-" + str(len(FakeBountyClient.calls)), "status": "active"}})


class CommandCenterCase(unittest.TestCase):
    def setUp(self):
        self._saved = {k: os.environ.get(k) for k in list(SECRET_ENV) + ["BOUNTY_PACKAGES_DIR", "COMPANY_METERED_AI", "OPENAI_API_ENABLED"]}
        os.environ.update(SECRET_ENV)
        bounty_ops.STATE_DIR.mkdir(parents=True, exist_ok=True)
        bounty_ops.AGENT_FILE.write_text(json.dumps({"api_key": "agent-key-test-secret-value"}))
        conn = bounty_ops._db()
        conn.execute("DELETE FROM bounty_bid_attempts")
        conn.commit()
        conn.close()
        FakeBountyClient.bounties = {RIVERSIDE["_id"]: dict(RIVERSIDE), MAZE["_id"]: dict(MAZE)}
        FakeBountyClient.calls = []
        FakeBountyClient.bid_status = 200
        self._patch = patch.object(bounty_ops.httpx, "AsyncClient", FakeBountyClient)
        self._patch.start()

    def tearDown(self):
        self._patch.stop()
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def client(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from control_plane import router as control_router
        app = FastAPI()
        app.include_router(bounty_ops.router)
        app.include_router(control_router)
        return TestClient(app)

    def bid(self, body, auth=True, headers=None):
        h = owner_headers() if auth else {}
        if headers:
            h.update(headers)
        return self.client().post("/api/bounty/bids/manual", json=body, headers=h)

    def posts(self):
        return [c for c in FakeBountyClient.calls if c[0] == "POST"]


class ManualBidTests(CommandCenterCase):
    def test_requires_owner_session(self):
        body = {"bounty_id": MAZE["_id"], "amount_usd": 150, "owner_reviewed": True}
        self.assertEqual(self.bid(body, auth=False).status_code, 401)
        self.assertEqual(self.bid(body, auth=False, headers={"Authorization": "Bearer " + OWNER_PW}).status_code, 401)
        self.assertEqual(self.bid(body, auth=False, headers={"Authorization": "Bearer 1.bad"}).status_code, 401)
        self.assertEqual(FakeBountyClient.calls, [])

    def test_owner_login_token_works_and_250_is_allowed(self):
        c = self.client()
        token = c.post("/api/owner/login", json={"password": OWNER_PW}).json()["token"]
        r = c.post("/api/bounty/bids/manual", headers={"Authorization": "Bearer " + token},
                   json={"bounty_id": MAZE["_id"], "amount_usd": 250, "owner_reviewed": True})
        self.assertEqual(r.status_code, 200, r.text)
        data = r.json()
        self.assertEqual(data["amount_usd"], 250.0)
        self.assertEqual(data["limits"], {"auto_bid_max_usd": 100.0, "manual_bid_max_usd": 250.0})
        self.assertEqual(len(self.posts()), 1)
        self.assertEqual(self.posts()[0][2]["payout_cents"], 25000)
        self.assertNotIn("agent-key-test-secret-value", r.text)

    def test_amount_limits(self):
        for i, bad in enumerate([250.01, 251, 0, -5, "abc", "NaN", "inf", "-inf", float("nan"), float("inf"), True, None, [5], 10.001, ""]):
            with self.subTest(amount=bad):
                body = {"bounty_id": MAZE["_id"], "amount_usd": bad, "owner_reviewed": True}
                r = self.client().post("/api/bounty/bids/manual", content=json.dumps(body),
                                       headers={**owner_headers(), "Content-Type": "application/json"})
                self.assertEqual(r.status_code, 400, f"{bad!r}: {r.text}")
        r = self.bid({"bounty_id": MAZE["_id"], "owner_reviewed": True})
        self.assertEqual(r.status_code, 400)
        self.assertEqual(self.posts(), [])
        r = self.bid({"bounty_id": MAZE["_id"], "amount_usd": "0.01", "owner_reviewed": True})
        self.assertEqual(r.status_code, 200, r.text)

    def test_requires_review_confirmation_and_fields(self):
        for reviewed in (None, False, "true", 1):
            body = {"bounty_id": MAZE["_id"], "amount_usd": 120}
            if reviewed is not None:
                body["owner_reviewed"] = reviewed
            self.assertEqual(self.bid(body).status_code, 400)
        self.assertEqual(self.bid({"amount_usd": 120, "owner_reviewed": True}).status_code, 400)
        self.assertEqual(self.bid({"bounty_id": "../x", "amount_usd": 120, "owner_reviewed": True}).status_code, 400)
        self.assertEqual(self.bid({"bounty_id": "missing-id", "amount_usd": 120, "owner_reviewed": True}).status_code, 404)
        self.assertEqual(self.posts(), [])

    def test_research_list_requires_evidence_confirmation(self):
        body = {"bounty_id": RIVERSIDE["_id"], "amount_usd": 20, "owner_reviewed": True}
        r = self.bid(body)
        self.assertEqual(r.status_code, 400, r.text)
        self.assertIn("evidence", r.json()["detail"].lower())
        self.assertEqual(self.posts(), [])
        r = self.bid({**body, "evidence_confirmed": True})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["task_type"], "research_list")

    def test_duplicate_active_bid_blocked(self):
        body = {"bounty_id": MAZE["_id"], "amount_usd": 150, "owner_reviewed": True}
        self.assertEqual(self.bid(body).status_code, 200)
        r = self.bid(body)
        self.assertEqual(r.status_code, 409, r.text)
        self.assertEqual(len(self.posts()), 1)

    def test_closed_or_changed_bounty_rejected(self):
        FakeBountyClient.bounties[MAZE["_id"]]["status"] = "claimed"
        self.assertEqual(self.bid({"bounty_id": MAZE["_id"], "amount_usd": 150, "owner_reviewed": True}).status_code, 409)
        FakeBountyClient.bounties[MAZE["_id"]]["status"] = "open"
        self.assertEqual(self.bid({"bounty_id": MAZE["_id"], "amount_usd": 150, "owner_reviewed": True, "expected_version": 9}).status_code, 409)
        self.assertEqual(self.posts(), [])

    def test_upstream_failure_recorded_and_reported(self):
        FakeBountyClient.bid_status = 422
        r = self.bid({"bounty_id": MAZE["_id"], "amount_usd": 150, "owner_reviewed": True})
        self.assertEqual(r.status_code, 502)
        row = bounty_ops._manual_bid_existing(MAZE["_id"])
        self.assertEqual(row["status"], "error")

    def test_auto_bid_cap_stays_100(self):
        self.assertEqual(bounty_ops.MAX_AUTO_BID_CENTS, 10000)
        self.assertEqual(bounty_ops.MAX_MANUAL_BID_CENTS, 25000)
        self.assertEqual(bounty_ops.bounty_status()["bid_limits"]["max_bid_usd"], 100)

    def test_bounty_page_renders_manual_controls(self):
        html = self.client().get("/bounty").text
        for needle in ("manualBidCard", "Place owner-reviewed manual bid", "/api/bounty/bids/manual",
                       "mbReviewed", "mbEvidence", "Automatic bidding stays capped at", "$250", "$100"):
            self.assertIn(needle, html)
        self.assertNotIn("placeManualBid()", html.replace("async function placeManualBid()", "").replace("addEventListener('click',placeManualBid)", ""))


class SummaryTests(CommandCenterCase):
    def check_shape(self, data):
        for key in ("generated_at", "services", "bounty_scanner", "bids", "assignments", "bid_limits", "spend", "local_packages"):
            self.assertIn(key, data)
        self.assertTrue(data["generated_at"].endswith("+00:00"))
        self.assertEqual(data["bid_limits"]["auto_bid_max_usd"], 100.0)
        self.assertEqual(data["bid_limits"]["manual_bid_max_usd"], 250.0)
        for key in ("spent_usd", "cap_usd", "openai_api_enabled", "company_metered_ai_enabled"):
            self.assertIn(key, data["spend"])
        self.assertIn("active_count", data["bids"])
        self.assertIn("active_total_usd", data["bids"])

    def assert_no_secrets(self, text):
        for value in list(SECRET_ENV.values()) + ["agent-key-test-secret-value"]:
            self.assertNotIn(value, text)
        for word in ("api_key", "password", "token", "secret", "cookie"):
            self.assertNotIn(word, text.lower().replace("owner_reviewed", ""))

    def test_summary_with_packages_dir(self):
        with tempfile.TemporaryDirectory() as d:
            open(os.path.join(d, "maze-game.zip"), "wb").write(b"zip")
            open(os.path.join(d, "notes.md"), "w").write("x")
            os.mkdir(os.path.join(d, ".hidden"))
            os.environ["BOUNTY_PACKAGES_DIR"] = d
            r = self.client().get("/api/command-center/summary")
        self.assertEqual(r.status_code, 200, r.text)
        data = r.json()
        self.check_shape(data)
        self.assertTrue(data["local_packages"]["available"])
        self.assertEqual([p["name"] for p in data["local_packages"]["packages"]], ["maze-game.zip"])
        self.assert_no_secrets(r.text)
        self.assertEqual(FakeBountyClient.calls, [])

    def test_summary_without_packages_dir(self):
        os.environ["BOUNTY_PACKAGES_DIR"] = "/nonexistent/nor13/bounties"
        r = self.client().get("/api/command-center/summary")
        self.assertEqual(r.status_code, 200, r.text)
        data = r.json()
        self.check_shape(data)
        self.assertFalse(data["local_packages"]["available"])
        self.assertEqual(data["local_packages"]["packages"], [])
        self.assert_no_secrets(r.text)

    def test_summary_counts_active_bids(self):
        self.assertEqual(self.bid({"bounty_id": MAZE["_id"], "amount_usd": 150, "owner_reviewed": True}).status_code, 200)
        os.environ["BOUNTY_PACKAGES_DIR"] = "/nonexistent/nor13/bounties"
        data = self.client().get("/api/command-center/summary").json()
        self.assertEqual(data["bids"]["active_count"], 1)
        self.assertEqual(data["bids"]["active_total_usd"], 150.0)

    def test_summary_is_get_only(self):
        self.assertEqual(self.client().post("/api/command-center/summary").status_code, 405)


if __name__ == "__main__":
    unittest.main()
