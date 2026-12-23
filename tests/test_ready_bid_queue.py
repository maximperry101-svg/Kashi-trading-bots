"""Offline tests for the Ready-to-Bid queue and the 4-agent rule-based QA. No network calls."""
import asyncio
import hashlib
import hmac
import json
import os
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

if not os.environ.get("DATABASE_PATH") or os.environ["DATABASE_PATH"].startswith("/data/"):
    _TMP = tempfile.TemporaryDirectory()
    os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "ready_queue.db")
    os.environ.setdefault("BOUNTY_STATE_DIR", os.path.join(_TMP.name, "bounty"))

import httpx
import bounty_ops
import ready_bid_qa

OWNER_PW = "owner-pw-for-tests-only"
ROOT = Path(__file__).resolve().parents[1]

FDE_NOTE = (
    "I've already built and verified this deliverable: 10 distinct employers (Palantir, OpenAI, Anthropic, "
    "Databricks, Vercel, Ramp, Cognition, ElevenLabs, Baseten, Cresta), each with a Forward Deployed Engineer "
    "posting confirmed live on its official careers board on Dec 23, 2026 (HTTP 200). Every row names a publicly "
    "sourced FDE/engineering leader with the source URL. The results are a simple table (CSV plus a short sourced "
    "report with a URL check log), ready to deliver right away."
)
DTC_NOTE = (
    "I have already compiled all 30 customer support leaders at US-based DTC brands, so I can deliver within "
    "minutes of being hired. You get one clean table with each person's name, title, and company: 30 unique people "
    "across 30 different brands. Every entry is backed by a public 2025-2026 source, and I checked that each brand "
    "is headquartered in the US."
)


def future(days=3):
    return (datetime.now(timezone.utc) + timedelta(days=days)).isoformat()


def listing(**over):
    base = {
        "_id": "rq-fde", "status": "open", "flow": "bid", "currency": "usd", "version": 1,
        "title": "Find FDE Employers And Hiring Managers",
        "description": "Find 10 employers worldwide that are currently hiring for forward deployed engineer (FDE) roles, and identify a relevant hiring manager at each employer. Deliver the results in a simple table.",
        "verification": "1) The submission includes 10 distinct employers.\n2) Each employer has a relevant current FDE job posting or careers-page URL.",
        "budget_cents": 2000, "payout_cents": None, "delivery_window_ms": 172800000, "expires_at": future(),
    }
    base.update(over)
    return base


def dtc_listing(**over):
    base = listing(_id="rq-dtc", title="Identify 30 DTC Customer Support Leaders",
                   description="Find 30 customer support leaders at direct-to-consumer (DTC) companies based in the United States. Provide one simple table with each person's name, title, and company.",
                   verification="1) Submit a table containing 30 entries.\n2) Each entry includes a person's name, title, and company.\n3) Entries are unique people.",
                   delivery_window_ms=10800000)
    base.update(over)
    return base


def entry(**over):
    base = {"bounty_id": "rq-fde", "bounty_version": 1, "payout_cents": 2000, "note": FDE_NOTE,
            "deliverable_summary": "Pre-built CSV of 10 FDE employers with sourced leaders.", "deliverable_ready": True}
    base.update(over)
    return base


class QAAgentTests(unittest.TestCase):
    def test_valid_entries_pass_all_four(self):
        for e, l in ((entry(), listing()),
                     (entry(bounty_id="rq-dtc", note=DTC_NOTE, deliverable_summary="30 DTC support leaders CSV"), dtc_listing())):
            qa = ready_bid_qa.evaluate_ready_bid(e, l)
            self.assertTrue(qa["passed"], qa["reasons"])
            for k in ("avery_fit", "blake_rules", "cameron_pricing", "devon_proof"):
                self.assertTrue(qa[k]["passed"], (k, qa[k]))
            self.assertEqual(qa["reasons"], [])

    def test_avery_fit(self):
        self.assertTrue(ready_bid_qa.avery_fit(entry(), listing())["passed"])
        for bad in ({"status": "closed"}, {"currency": "eur"}, {"flow": "claim"}, {"verification": ""},
                    {"title": ""}, {"description": " "}):
            res = ready_bid_qa.avery_fit(entry(), listing(**bad))
            self.assertFalse(res["passed"], bad)
            self.assertFalse(ready_bid_qa.evaluate_ready_bid(entry(), listing(**bad))["passed"])

    def test_blake_traps_fail_closed(self):
        traps = [
            "Please log in to our account and export the data.",
            "Share your password so we can review.",
            "You will need account access to the dashboard.",
            "First purchase a product from our store.",
            "A credit card is required.",
            "Include a 15 minute phone call with the founder.",
            "Cold calling prospects is expected.",
            "The work must be done in person in Austin.",
            "Provide medical advice to patients.",
            "We need legal advice on this contract.",
        ]
        for t in traps:
            l = listing(description=listing()["description"] + " " + t, allow_verified_override=True)
            res = ready_bid_qa.blake_rules(entry(allow_verified_override=True), l)
            self.assertFalse(res["passed"], t)
            self.assertTrue(any("prohibited" in r for r in res["reasons"]), (t, res))
        self.assertTrue(ready_bid_qa.blake_rules(entry(), listing())["passed"])

    def test_blake_window(self):
        self.assertTrue(ready_bid_qa.blake_rules(entry(), dtc_listing())["passed"])  # 3h window, 15m prep
        self.assertFalse(ready_bid_qa.blake_rules(entry(), listing(delivery_window_ms=None))["passed"])
        self.assertFalse(ready_bid_qa.blake_rules(entry(), listing(delivery_window_ms=0))["passed"])
        self.assertFalse(ready_bid_qa.blake_rules(entry(), listing(delivery_window_ms=20 * 60000))["passed"])
        self.assertFalse(ready_bid_qa.blake_rules(entry(estimated_prep_minutes=120), dtc_listing())["passed"])
        past = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        res = ready_bid_qa.blake_rules(entry(), listing(expires_at=past))
        self.assertFalse(res["passed"])
        self.assertTrue(any("expired" in r for r in res["reasons"]))
        epoch_ms = int((datetime.now(timezone.utc) + timedelta(days=1)).timestamp() * 1000)
        self.assertTrue(ready_bid_qa.blake_rules(entry(), listing(expires_at=epoch_ms))["passed"])

    def test_cameron_lowball_and_caps(self):
        js = listing(title="Create a Beginner JavaScript Course", budget_cents=36000)
        ig = listing(title="Launch Instagram Business Model Breakdown Channel", budget_cents=150000)
        for l in (js, ig):
            res = ready_bid_qa.cameron_pricing(entry(payout_cents=500), l)
            self.assertFalse(res["passed"])
            self.assertTrue(any("lowball" in r for r in res["reasons"]), res)
            self.assertFalse(ready_bid_qa.evaluate_ready_bid(entry(payout_cents=500), l)["passed"])
        res = ready_bid_qa.cameron_pricing(entry(payout_cents=15000), listing(budget_cents=20000))
        self.assertFalse(res["passed"])
        self.assertTrue(any("cap" in r for r in res["reasons"]))
        self.assertFalse(ready_bid_qa.cameron_pricing(entry(payout_cents=400), listing())["passed"])
        self.assertFalse(ready_bid_qa.cameron_pricing(entry(payout_cents=2500), listing())["passed"])  # above budget
        self.assertFalse(ready_bid_qa.cameron_pricing(entry(payout_cents=None), listing())["passed"])
        self.assertTrue(ready_bid_qa.cameron_pricing(entry(payout_cents=2000), listing())["passed"])
        self.assertTrue(ready_bid_qa.cameron_pricing(entry(payout_cents=10000), listing(budget_cents=10000))["passed"])
        self.assertTrue(ready_bid_qa.cameron_pricing(entry(payout_cents=2000), listing(budget_cents=None))["passed"])

    def test_devon_proof(self):
        self.assertTrue(ready_bid_qa.devon_proof(entry(), listing())["passed"])
        short = ready_bid_qa.devon_proof(entry(note="I can do this task quickly."), listing())
        self.assertFalse(short["passed"])
        generic = ("TaskOps Worker can deliver the narrowly scoped result for Find FDE Employers using public, "
                   "source-linked evidence. We will check each item against the posted verification criteria.")
        res = ready_bid_qa.devon_proof(entry(note=generic), listing())
        self.assertFalse(res["passed"])
        self.assertTrue(any("boilerplate" in r for r in res["reasons"]))
        no_proof = "Hello there, I have lots of experience with research work and I would love to help your team succeed with this project soon."
        self.assertFalse(ready_bid_qa.devon_proof(entry(note=no_proof), listing())["passed"])
        self.assertFalse(ready_bid_qa.devon_proof(entry(deliverable_ready=False), listing())["passed"])
        self.assertFalse(ready_bid_qa.devon_proof(entry(deliverable_ready=None), listing())["passed"])
        self.assertFalse(ready_bid_qa.devon_proof(entry(deliverable_summary="  "), listing())["passed"])
        self.assertTrue(ready_bid_qa.devon_proof(entry(deliverable_ready=1), listing())["passed"])  # SQLite stores 1

    def test_missing_listing_fails_closed_and_is_deterministic(self):
        qa = ready_bid_qa.evaluate_ready_bid(entry(), None)
        self.assertFalse(qa["passed"])
        a = ready_bid_qa.evaluate_ready_bid(entry(), listing())
        b = ready_bid_qa.evaluate_ready_bid(entry(), listing())
        a.pop("checked_at"); b.pop("checked_at")
        self.assertEqual(a, b)

    def test_agent_mapping(self):
        ids = [a["agent_id"] for a in ready_bid_qa.QA_AGENTS]
        self.assertEqual(ids, ["trader_fundamentals", "trader_rules", "trader_quant", "trader_contrarian"])


# ---------------------------------------------------------------------------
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


class FakeClient:
    bounties: dict = {}
    calls: list = []

    def __init__(self, *a, **k):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def get(self, url, headers=None, params=None):
        FakeClient.calls.append(("GET", url))
        b = FakeClient.bounties.get(url.rstrip("/").rsplit("/", 1)[-1])
        return FakeResponse(404, {"error": {"code": "NOT_FOUND"}}) if b is None else FakeResponse(200, {"bounty": b})

    async def post(self, url, headers=None, json=None):
        FakeClient.calls.append(("POST", url, json))
        return FakeResponse(200, {"bid": {"id": "bid-ready-%d" % len(FakeClient.calls), "status": "active"}})


def owner_headers():
    ts = str(int(time.time()))
    return {"Authorization": "Bearer " + ts + "." + hmac.new(OWNER_PW.encode(), ts.encode(), hashlib.sha256).hexdigest()}


class QueueCase(unittest.TestCase):
    def setUp(self):
        self._saved = os.environ.get("OWNER_CONTROL_PASSWORD")
        os.environ["OWNER_CONTROL_PASSWORD"] = OWNER_PW
        bounty_ops.STATE_DIR.mkdir(parents=True, exist_ok=True)
        conn = bounty_ops._db()
        bounty_ops._ensure_ready_queue_schema(conn)
        conn.execute("DELETE FROM bounty_bid_attempts")
        conn.execute("DELETE FROM ready_bid_queue")
        conn.execute("DELETE FROM bounty_opportunities")
        conn.commit()
        conn.close()
        FakeClient.bounties = {"rq-fde": listing(), "rq-dtc": dtc_listing()}
        FakeClient.calls = []
        self._patches = [
            patch.object(bounty_ops.httpx, "AsyncClient", FakeClient),
            patch.object(bounty_ops, "get_agent_settings", lambda _id: {"enabled": True, "auto_bid": True}),
            patch.object(bounty_ops, "AUTO_BID_ENABLED", True),
        ]
        for p in self._patches:
            p.start()

    def tearDown(self):
        for p in self._patches:
            p.stop()
        if self._saved is None:
            os.environ.pop("OWNER_CONTROL_PASSWORD", None)
        else:
            os.environ["OWNER_CONTROL_PASSWORD"] = self._saved

    def client(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        app = FastAPI()
        app.include_router(bounty_ops.router)
        return TestClient(app)

    def save_listing(self, l):
        item = bounty_ops._classify(l)
        conn = bounty_ops._db()
        conn.execute("""INSERT OR REPLACE INTO bounty_opportunities (bounty_id, version, title, status, bounty_json, last_seen_at)
                        VALUES (?,?,?,?,?,?)""", (item["bounty_id"], item["version"], item["title"], item["status"],
                                                json.dumps(l), bounty_ops.utcnow()))
        conn.commit()
        conn.close()

    def enqueue(self, bounty_id="rq-fde", auth=True, **over):
        body = {"bounty_id": bounty_id, "bounty_version": 1, "payout_cents": 2000, "note": FDE_NOTE,
                "deliverable_summary": "Pre-built CSV of 10 FDE employers.", "deliverable_ready": True}
        if bounty_id == "rq-dtc":
            body.update({"note": DTC_NOTE, "deliverable_summary": "Pre-built CSV of 30 DTC support leaders."})
        body.update(over)
        return self.client().post("/api/bounty/ready-queue", json=body, headers=owner_headers() if auth else {})

    def run_queue(self):
        return asyncio.run(bounty_ops._process_ready_bid_queue(FakeClient(), "k", []))

    def posts(self):
        return [c for c in FakeClient.calls if c[0] == "POST"]

    def qrow(self, bounty_id):
        conn = bounty_ops._ready_queue_db()
        r = conn.execute("SELECT * FROM ready_bid_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
        conn.close()
        return dict(r) if r else None

    def attempts(self):
        conn = bounty_ops._db()
        rows = [dict(r) for r in conn.execute("SELECT * FROM bounty_bid_attempts").fetchall()]
        conn.close()
        return rows

    def add_attempt(self, bounty_id, status, age_seconds=7200):
        at = (datetime.now(timezone.utc) - timedelta(seconds=age_seconds)).isoformat()
        conn = bounty_ops._db()
        conn.execute("INSERT OR REPLACE INTO bounty_bid_attempts (bounty_id,bounty_version,title,payout_cents,status,attempted_at) VALUES (?,?,?,?,?,?)",
                     (bounty_id, 1, "x", 2000, status, at))
        conn.commit()
        conn.close()


class EndpointTests(QueueCase):
    def test_mutations_require_owner(self):
        self.save_listing(listing())
        self.assertEqual(self.enqueue(auth=False).status_code, 401)
        self.assertEqual(self.client().delete("/api/bounty/ready-queue/rq-fde").status_code, 401)
        self.assertEqual(self.client().post("/api/bounty/ready-queue", json={}, headers={"Authorization": "Bearer bad.token"}).status_code, 401)
        self.assertIsNone(self.qrow("rq-fde"))

    def test_get_details_require_owner_and_enqueue_uses_saved_listing(self):
        self.save_listing(listing())
        r = self.enqueue()
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["qa"]["passed"])
        self.assertEqual(FakeClient.calls, [])  # enqueue never contacts trybounty.ai
        self.assertEqual(self.client().get("/api/bounty/ready-queue").status_code, 401)
        g = self.client().get("/api/bounty/ready-queue", headers=owner_headers())
        self.assertEqual(g.status_code, 200)
        self.assertEqual(g.json()["items"][0]["status"], "queued")
        self.assertEqual(g.json()["counts"]["queued"], 1)

    def test_enqueue_rejects_bad_pricing_generic_note_and_unready(self):
        self.save_listing(listing(budget_cents=36000))
        self.assertEqual(self.enqueue(payout_cents=500).status_code, 422)
        self.save_listing(listing(budget_cents=150000))
        self.assertEqual(self.enqueue(amount_usd="5.00").status_code, 422)
        self.save_listing(listing())
        self.assertEqual(self.enqueue(payout_cents=15000).status_code, 422)
        self.assertEqual(self.enqueue(note="I can do this.").status_code, 422)
        self.assertEqual(self.enqueue(deliverable_ready=False).status_code, 422)
        self.assertEqual(self.enqueue(deliverable_summary="").status_code, 422)
        self.assertEqual(self.enqueue(bounty_version=None).status_code, 400)
        self.assertIsNone(self.qrow("rq-fde"))

    def test_enqueue_without_snapshot_is_refused(self):
        self.assertEqual(self.enqueue().status_code, 409)

    def test_delete_rules(self):
        self.save_listing(listing())
        self.enqueue()
        c = self.client()
        self.assertEqual(c.delete("/api/bounty/ready-queue/rq-fde", headers=owner_headers()).status_code, 200)
        self.assertEqual(c.delete("/api/bounty/ready-queue/rq-fde", headers=owner_headers()).status_code, 404)
        self.enqueue()
        self.run_queue()
        self.assertEqual(self.qrow("rq-fde")["status"], "active")
        self.assertEqual(c.delete("/api/bounty/ready-queue/rq-fde", headers=owner_headers()).status_code, 409)

    def test_summary_exposes_counts_without_notes(self):
        self.save_listing(listing())
        self.enqueue()
        r = self.client().get("/api/command-center/summary")
        self.assertEqual(r.status_code, 200)
        rq = r.json()["ready_queue"]
        self.assertEqual(rq["queued"], 1)
        for k in ("blocked", "stale", "active", "error", "last_run_at", "qa_agents"):
            self.assertIn(k, rq)
        self.assertEqual(len(rq["qa_agents"]), 4)
        self.assertNotIn("already built", r.text)
        self.assertNotIn(FDE_NOTE[:40], r.text)

    def test_dashboard_card_and_mobile_select_fix(self):
        html = bounty_ops.bounty_dashboard()
        self.assertIn("Ready-to-Bid Queue", html)
        self.assertIn("#mbSelect{max-width:100%;width:100%;box-sizing:border-box}", html)


class ProcessorTests(QueueCase):
    def test_valid_fde_and_dtc_submit_once(self):
        self.save_listing(listing())
        self.save_listing(dtc_listing())
        self.assertEqual(self.enqueue("rq-fde").status_code, 200)
        self.assertEqual(self.enqueue("rq-dtc").status_code, 200)
        run = self.run_queue()
        self.assertEqual(run["placed"], 2, run)
        posts = self.posts()
        self.assertEqual(len(posts), 2)
        for p in posts:
            self.assertEqual(p[2]["payout_cents"], 2000)
            self.assertEqual(p[2]["expected_version"], 1)
        self.assertEqual({p[2]["note"] for p in posts}, {FDE_NOTE, DTC_NOTE})
        for bid in ("rq-fde", "rq-dtc"):
            row = self.qrow(bid)
            self.assertEqual(row["status"], "active")
            self.assertTrue(row["submitted_at"])
            self.assertTrue(json.loads(row["qa_json"])["passed"])
        self.assertEqual(sorted(a["status"] for a in self.attempts()), ["active", "active"])
        # Second run: nothing resubmitted.
        self.run_queue()
        self.assertEqual(len(self.posts()), 2)

    def test_stale_version_marks_stale_without_post(self):
        self.save_listing(listing())
        self.enqueue()
        FakeClient.bounties["rq-fde"] = listing(version=2)
        self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertEqual(self.qrow("rq-fde")["status"], "stale")
        self.assertEqual(self.attempts(), [])

    def test_duplicate_attempt_skipped(self):
        self.save_listing(listing())
        self.enqueue()
        self.add_attempt("rq-fde", "active")
        self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertEqual(self.qrow("rq-fde")["status"], "blocked")

    def test_enqueue_refused_when_bid_already_recorded(self):
        self.save_listing(listing())
        self.add_attempt("rq-fde", "active")
        self.assertEqual(self.enqueue().status_code, 409)

    def test_live_qa_failure_blocks(self):
        self.save_listing(listing())
        self.enqueue()
        FakeClient.bounties["rq-fde"] = listing(description="Log in to our account and compile the list.")
        self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertEqual(self.qrow("rq-fde")["status"], "blocked")
        FakeClient.bounties["rq-fde"] = listing(status="closed")
        conn = bounty_ops._ready_queue_db()
        conn.execute("UPDATE ready_bid_queue SET status='queued'")
        conn.commit(); conn.close()
        self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertEqual(self.qrow("rq-fde")["status"], "blocked")

    def test_pending_cap_halts(self):
        self.save_listing(listing())
        self.enqueue()
        for i in range(bounty_ops.MAX_PENDING_AUTO_BIDS):
            self.add_attempt(f"other-{i}", "active")
        run = self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertIn("Pending", run["halt_reason"])
        self.assertEqual(self.qrow("rq-fde")["status"], "queued")

    def test_hourly_cap_halts(self):
        self.save_listing(listing())
        self.enqueue()
        for i in range(bounty_ops.MAX_AUTO_BIDS_PER_HOUR):
            self.add_attempt(f"recent-{i}", "rejected", age_seconds=60)
        run = self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertIn("Hourly", run["halt_reason"])

    def test_auto_bid_disabled_halts(self):
        self.save_listing(listing())
        self.enqueue()
        with patch.object(bounty_ops, "get_agent_settings", lambda _id: {"enabled": True, "auto_bid": False}):
            self.run_queue()
        with patch.object(bounty_ops, "get_agent_settings", lambda _id: {"enabled": False, "auto_bid": True}):
            self.run_queue()
        with patch.object(bounty_ops, "AUTO_BID_ENABLED", False):
            self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertEqual(FakeClient.calls, [])
        self.assertEqual(self.qrow("rq-fde")["status"], "queued")

    def test_payout_above_cap_never_submitted_even_if_db_tampered(self):
        self.save_listing(listing())
        self.enqueue()
        conn = bounty_ops._ready_queue_db()
        conn.execute("UPDATE ready_bid_queue SET payout_cents=15000")
        conn.commit(); conn.close()
        FakeClient.bounties["rq-fde"] = listing(budget_cents=None)
        self.run_queue()
        self.assertEqual(self.posts(), [])
        self.assertEqual(self.qrow("rq-fde")["status"], "blocked")


class OfficeLabelTests(unittest.TestCase):
    def test_office_secondary_qa_labels(self):
        src = (ROOT / "office.py").read_text(encoding="utf-8")
        for label in ("Ready-Bid QA: Fit", "Rules & Window", "Pricing & Lowball Guard", "Proof & Deliverable QA"):
            self.assertIn(label, src)
        self.assertIn("Paper-trading simulation + Ready-Bid QA: ", src)
        for aid in ("trader_fundamentals", "trader_rules", "trader_quant", "trader_contrarian"):
            self.assertIn(aid, src)
        self.assertIn("Paper trading remains simulated only.", src)


if __name__ == "__main__":
    unittest.main()
