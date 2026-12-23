"""Regression tests for /bounty bid-status flags, expiry flags, and the unbid-only filter."""
import json
import os
import re
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

if not os.environ.get("DATABASE_PATH") or os.environ["DATABASE_PATH"].startswith("/data/"):
    _TMP = tempfile.TemporaryDirectory()
    os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "list_filter.db")
    os.environ.setdefault("BOUNTY_STATE_DIR", os.path.join(_TMP.name, "bounty"))

import bounty_ops


def iso(delta):
    return (datetime.now(timezone.utc) + delta).isoformat()


class ListFilterCase(unittest.TestCase):
    def setUp(self):
        conn = bounty_ops._db()
        conn.execute("DELETE FROM bounty_opportunities")
        conn.execute("DELETE FROM bounty_bid_attempts")
        conn.commit()
        conn.close()

    def add_bounty(self, bid, expires_at, score=50):
        conn = bounty_ops._db()
        conn.execute(
            """INSERT OR REPLACE INTO bounty_opportunities (bounty_id, version, title, description, verification,
               category, tags_json, flow, status, budget_cents, payout_cents, currency, delivery_window_ms,
               expires_at, score, blockers_json, rationale, bounty_json, last_seen_at)
               VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
            (bid, 1, "Title " + bid, "desc", "verify", "research", "[]", "bid", "open", 2000, None, "usd",
             86400000, expires_at, score, "[]", "r", "{}", bounty_ops.utcnow()))
        conn.commit()
        conn.close()

    def add_attempt(self, bid, status, minutes_ago):
        at = (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).isoformat()
        conn = bounty_ops._db()
        conn.execute("INSERT OR REPLACE INTO bounty_bid_attempts (bounty_id,bounty_version,title,payout_cents,status,attempted_at) VALUES (?,?,?,?,?,?)",
                     (bid, 1, "t", 2000, status, at))
        conn.commit()
        conn.close()


class BidDetectionTests(ListFilterCase):
    def test_all_16_active_bids_flagged_beyond_history_limit(self):
        future = iso(timedelta(days=3))
        for i in range(16):
            self.add_bounty(f"bid-{i:02d}", future)
            self.add_attempt(f"bid-{i:02d}", "active", minutes_ago=100 - i)  # bid-00..05 are the oldest
        for i in range(6):
            self.add_bounty(f"unbid-{i}", future)
        st = bounty_ops.bounty_status()
        by_id = {b["bounty_id"]: b for b in st["bounties"]}
        self.assertEqual(len(st["bid_history"]), 10)  # backward compatible cap
        for i in range(16):
            b = by_id[f"bid-{i:02d}"]
            self.assertTrue(b["has_bid"], b)
            self.assertEqual(b["bid_status"], "active")
            self.assertFalse(b["is_biddable"])
        for i in range(6):
            b = by_id[f"unbid-{i}"]
            self.assertFalse(b["has_bid"])
            self.assertIsNone(b["bid_status"])
            self.assertTrue(b["is_biddable"])
        self.assertEqual(st["list_counts"]["already_bid"], 16)
        self.assertEqual(st["list_counts"]["unbid_active"], 6)

    def test_blocking_statuses_and_non_blocking(self):
        future = iso(timedelta(days=1))
        cases = {"active": True, "pending": True, "manual_pending": True, "stale": True, "blocked": True,
                 "error": False, "rejected": False, "withdrawn": False}
        for status in cases:
            self.add_bounty("s-" + status, future)
            self.add_attempt("s-" + status, status, 5)
        by_id = {b["bounty_id"]: b for b in bounty_ops.bounty_status()["bounties"]}
        for status, expected in cases.items():
            self.assertEqual(by_id["s-" + status]["has_bid"], expected, status)
            self.assertEqual(by_id["s-" + status]["bid_status"], status)


class ExpiryTests(ListFilterCase):
    def test_expiry_parsing(self):
        now = datetime.now(timezone.utc)
        self.assertTrue(bounty_ops._bounty_is_expired((now - timedelta(minutes=1)).isoformat(), now))
        self.assertTrue(bounty_ops._bounty_is_expired(now.isoformat(), now))
        self.assertTrue(bounty_ops._bounty_is_expired((now - timedelta(days=1)).isoformat().replace("+00:00", "Z"), now))
        self.assertTrue(bounty_ops._bounty_is_expired((now - timedelta(hours=1)).replace(tzinfo=None).isoformat(), now))
        self.assertTrue(bounty_ops._bounty_is_expired(int((now - timedelta(hours=1)).timestamp() * 1000), now))
        self.assertFalse(bounty_ops._bounty_is_expired((now + timedelta(minutes=1)).isoformat(), now))
        for empty in (None, "", "not-a-date"):
            self.assertFalse(bounty_ops._bounty_is_expired(empty, now))

    def test_counts_add_up_with_overlap(self):
        future, past = iso(timedelta(days=2)), iso(timedelta(days=-1))
        self.add_bounty("open-unbid", future)
        self.add_bounty("open-unbid-noexpiry", None)
        self.add_bounty("open-bid", future)
        self.add_attempt("open-bid", "active", 3)
        self.add_bounty("expired-unbid", past)
        self.add_bounty("expired-bid", past)
        self.add_attempt("expired-bid", "active", 4)
        self.add_bounty("open-error-attempt", future)
        self.add_attempt("open-error-attempt", "error", 5)
        st = bounty_ops.bounty_status()
        by_id = {b["bounty_id"]: b for b in st["bounties"]}
        self.assertTrue(by_id["expired-unbid"]["is_expired"])
        self.assertFalse(by_id["expired-unbid"]["is_biddable"])
        self.assertTrue(by_id["expired-bid"]["has_bid"])
        self.assertTrue(by_id["expired-bid"]["is_expired"])
        self.assertTrue(by_id["open-error-attempt"]["is_biddable"])
        self.assertFalse(by_id["open-unbid-noexpiry"]["is_expired"])
        lc = st["list_counts"]
        self.assertEqual(lc["open_saved"], 6)
        self.assertEqual(lc["unbid_active"], 3)
        self.assertEqual(lc["already_bid"], 1)
        self.assertEqual(lc["expired"], 2)
        self.assertEqual(lc["already_bid_total"], 2)
        self.assertEqual(lc["unbid_active"] + lc["already_bid"] + lc["expired"], lc["listed"])

    def test_status_endpoint_exposes_flags(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        self.add_bounty("api-1", iso(timedelta(days=1)))
        app = FastAPI()
        app.include_router(bounty_ops.router)
        r = TestClient(app).get("/api/bounty/status")
        self.assertEqual(r.status_code, 200)
        data = r.json()
        self.assertIn("list_counts", data)
        item = data["bounties"][0]
        for k in ("bid_status", "has_bid", "is_expired", "is_biddable"):
            self.assertIn(k, item)


class DashboardFilterHtmlTests(unittest.TestCase):
    def test_toggle_counts_badges_and_css(self):
        html = bounty_ops.bounty_dashboard()
        self.assertIn('id="showAllBounties"', html)
        self.assertIn("Show already-bid &amp; expired", html)
        self.assertLess(html.index('id="showAllBounties"'), html.index('id="mbSelect"'))
        self.assertIn('id="bountyListCounts"', html)
        self.assertIn("Unbid &amp; open:", html)
        self.assertIn("#mbSelect{max-width:100%;width:100%;box-sizing:border-box}", html)
        self.assertIn("mbO.disabled=true", html)
        self.assertIn("const badge=el('span',' '+bountyBadgeText(b))", html)
        self.assertIn("'Already bid'", html)
        self.assertIn("'Expired'", html)
        script = re.search(r"<script>(.*)</script>", html, re.S).group(1)
        self.assertNotIn(".innerHTML", script.split("function renderBountyLists")[1].split("let mbBounties")[0])


if __name__ == "__main__":
    unittest.main()
