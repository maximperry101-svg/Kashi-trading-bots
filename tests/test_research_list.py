import asyncio
import json
import os
import tempfile
import unittest

if not os.environ.get("DATABASE_PATH") or os.environ["DATABASE_PATH"].startswith("/data/"):
    _TMP = tempfile.TemporaryDirectory()
    os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "research_list.db")
    os.environ.setdefault("BOUNTY_STATE_DIR", os.path.join(_TMP.name, "bounty"))

import bounty_ops

RIVERSIDE = {
    "_id": "rl-riverside",
    "status": "claimed",
    "title": "Find 20 Riverside Small Businesses for AI Audits",
    "description": "Find 20 small businesses in Riverside, California that could benefit from a paid AI audit focused on saving owners time. Provide the business name and a public website or contact route for each lead.",
    "verification": "1) Submit a list of 20 distinct small businesses.\n2) Each business is based in Riverside, California and includes its name plus a public website or contact route.",
}
JEWELRY = {
    "_id": "rl-jewelry",
    "status": "claimed",
    "title": "Find California Made-To-Order Jewelry Brands",
    "description": "Find 10 made-to-order jewelry brands based in California. Provide the brand name and website for each.",
    "verification": "1) Submit a list of 10 distinct brands.\n2) Each entry includes the brand name and website.\n3) Each brand is based in California and offers made-to-order jewelry.",
}
PEN = {
    "_id": "rl-pen",
    "status": "claimed",
    "title": "Create A Premium Pen Sales Package",
    "description": ("Create a sales package: a 30\u201345-second pitch, a 2\u20133-minute sales conversation script, "
                    "three distinct one-line value propositions, a suggested pricing strategy, a closing line, "
                    "and responses to three objections."),
    "verification": "Includes pitch, script, value propositions, pricing strategy, and closing line.",
}


def rows(n, prefix="Sample Business"):
    # Test fixtures only: example domains are rejected by validation, so use reserved-looking test hosts
    # that are syntactically valid public URLs.
    return [{"name": f"{prefix} {i}", "website": f"https://{prefix.lower().replace(' ', '')}{i}.testsite-fixture.com/",
             "source_url": f"https://{prefix.lower().replace(' ', '')}{i}.testsite-fixture.com/about"} for i in range(1, n + 1)]


def insert(bounty):
    packet = bounty_ops._build_work_packet(bounty)
    conn = bounty_ops._db()
    bounty_ops._ensure_work_queue_schema(conn)
    conn.execute("DELETE FROM bounty_work_queue WHERE bounty_id=?", (bounty["_id"],))
    conn.execute(
        """INSERT INTO bounty_work_queue(bounty_id,title,status,payout_cents,currency,verification,description,
        delivery_window_ms,updated_at,work_json,last_seen_at,work_packet_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
        (bounty["_id"], bounty["title"], bounty["status"], 2000, "usd", bounty["verification"], bounty["description"],
         None, bounty_ops.utcnow(), json.dumps(bounty), bounty_ops.utcnow(), json.dumps(packet)),
    )
    conn.commit()
    conn.close()
    return packet


def load(bounty_id):
    conn = bounty_ops._db()
    row = conn.execute("SELECT work_packet_json FROM bounty_work_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
    conn.close()
    return json.loads(row["work_packet_json"])


class ResearchListCase(unittest.TestCase):
    def setUp(self):
        self.saved = {k: os.environ.get(k) for k in ("OWNER_CONTROL_PASSWORD", "COLLABORATION_SECRET")}
        os.environ["OWNER_CONTROL_PASSWORD"] = "owner-pw"
        os.environ["COLLABORATION_SECRET"] = "shared-secret"

    def tearDown(self):
        for k, v in self.saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v

    def client(self):
        from fastapi.testclient import TestClient
        import main
        return TestClient(main.app)

    def owner_headers(self, c):
        r = c.post("/api/owner/login", json={"password": "owner-pw"})
        self.assertEqual(r.status_code, 200, r.text)
        return {"Authorization": "Bearer " + r.json()["token"]}


class ClassificationTests(ResearchListCase):
    def test_riverside_and_jewelry_classified_as_research_list_with_scaffold(self):
        for spec, count in ((RIVERSIDE, 20), (JEWELRY, 10)):
            packet = bounty_ops._build_work_packet(spec)
            self.assertEqual(packet["task_type"], "research_list")
            self.assertEqual(packet["status"], "ready_for_research")
            self.assertEqual(packet["research_list_expected_count"], count)
            draft = packet["internal_draft"]
            self.assertTrue(draft["scaffold"])
            self.assertEqual(draft["text"].count("[NEEDS SOURCE]"), count)
            self.assertNotIn("http", draft["text"])  # no URLs invented
            self.assertFalse(packet["submission_enabled"])
            self.assertTrue(packet["owner_approval_required"])
            self.assertIsNone(bounty_ops._build_approved_submission_payload(spec["_id"], packet))

    def test_unclaimed_research_list_has_no_packet(self):
        self.assertIsNone(bounty_ops._build_work_packet({**RIVERSIDE, "status": "open"}))

    def test_template_tasks_keep_their_drafts(self):
        packet = bounty_ops._build_work_packet(PEN)
        self.assertEqual(packet["task_type"], "premium_pen_sales_package")
        self.assertEqual(packet["status"], "draft_ready_for_owner_review")
        payload = bounty_ops._build_approved_submission_payload("rl-pen", packet)
        self.assertIsNotNone(payload)
        self.assertEqual(payload["deliverables"][0]["type"], "file")


class SubmissionGateTests(ResearchListCase):
    def populated(self, reviewed=True, n=20, spec=RIVERSIDE):
        packet = bounty_ops._build_work_packet(spec)
        packet, problems = bounty_ops._apply_research_list_evidence(packet, {"items": rows(n)}, "owner", reviewed)
        self.assertEqual(problems, [])
        return packet

    def test_scaffold_and_placeholder_drafts_rejected(self):
        packet = bounty_ops._build_work_packet(RIVERSIDE)
        self.assertIsNone(bounty_ops._build_approved_submission_payload("x", packet))
        bad = rows(20)
        bad[3]["name"] = "[TBD]"
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"items": bad}, "owner", True)
        self.assertTrue(any("placeholder" in p for p in problems))
        todo = rows(20)
        todo[0]["website"] = "TODO"
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"items": todo}, "owner", True)
        self.assertTrue(problems)
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"items": []}, "owner", True)
        self.assertTrue(problems)
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"content": packet["internal_draft"]["text"]}, "owner", True)
        self.assertTrue(problems)

    def test_too_few_duplicate_or_unsourced_entries_rejected(self):
        packet = bounty_ops._build_work_packet(RIVERSIDE)
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"items": rows(19)}, "owner", True)
        self.assertTrue(any("20 required" in p for p in problems))
        dup = rows(20)
        dup[5]["name"] = dup[4]["name"]
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"items": dup}, "owner", True)
        self.assertTrue(any("duplicate" in p for p in problems))
        nourl = rows(20)
        nourl[2]["website"] = ""
        nourl[2]["source_url"] = ""
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"items": nourl}, "owner", True)
        self.assertTrue(any("source URL" in p for p in problems))
        fake = rows(20)
        fake[1]["website"] = "https://example.com/x"
        fake[1]["source_url"] = ""
        _, problems = bounty_ops._apply_research_list_evidence(dict(packet), {"items": fake}, "owner", True)
        self.assertTrue(problems)

    def test_populated_but_unreviewed_is_rejected(self):
        packet = self.populated(reviewed=False)
        self.assertEqual(packet["status"], "research_list_pending_owner_review")
        self.assertIsNone(bounty_ops._build_approved_submission_payload("x", packet))

    def test_populated_and_reviewed_is_allowed_as_text(self):
        packet = self.populated(reviewed=True)
        payload = bounty_ops._build_approved_submission_payload("rl-riverside", packet)
        self.assertIsNotNone(payload)
        self.assertEqual(payload["deliverables"][0]["type"], "text")
        self.assertIn("Sample Business 20", payload["deliverables"][0]["data"]["text"])
        jewelry = self.populated(reviewed=True, n=10, spec=JEWELRY)
        self.assertIsNotNone(bounty_ops._build_approved_submission_payload("rl-jewelry", jewelry))

    def test_ai_generated_research_list_never_submittable(self):
        packet = self.populated(reviewed=True)
        packet["internal_draft"]["ai_generated"] = True
        self.assertIsNone(bounty_ops._build_approved_submission_payload("x", packet))
        legacy = {"status": "draft_ready_for_owner_review", "task_type": "public_name_website_list",
                  "internal_draft": {"ai_generated": True, "text": "list " * 50, "qa": ["x"]}}
        self.assertIsNone(bounty_ops._build_approved_submission_payload("x", legacy))

    def test_csv_and_text_evidence_parse(self):
        csv_text = "Business Name,Website,Source URL\n" + "\n".join(
            f"{r['name']},{r['website']},{r['source_url']}" for r in rows(20))
        items, problems = bounty_ops.parse_research_list_evidence({"content": csv_text})
        self.assertEqual(problems, [])
        self.assertEqual(len(items), 20)
        text = "\n".join(f"{i}. {r['name']} | {r['website']} | {r['source_url']}" for i, r in enumerate(rows(20), 1))
        items, _ = bounty_ops.parse_research_list_evidence({"content": text})
        self.assertEqual(len(items), 20)
        self.assertEqual(items[0]["name"], "Sample Business 1")

    def test_resync_preserves_supplied_evidence(self):
        packet = self.populated(reviewed=True)
        fresh = bounty_ops._build_work_packet(RIVERSIDE)
        kept = bounty_ops._preserve_existing_draft(json.dumps(packet), fresh)
        self.assertIsNotNone(bounty_ops._build_approved_submission_payload("x", kept))

    def test_ai_drafter_skips_legacy_research_lists_without_draft(self):
        legacy = bounty_ops._build_work_packet(JEWELRY)
        legacy["task_type"] = "public_name_website_list"
        legacy["internal_draft"] = None
        conn = bounty_ops._db()
        bounty_ops._ensure_work_queue_schema(conn)
        conn.execute("DELETE FROM bounty_work_queue WHERE bounty_id='rl-legacy'")
        conn.execute(
            """INSERT INTO bounty_work_queue(bounty_id,title,status,payout_cents,currency,verification,description,
            delivery_window_ms,updated_at,work_json,last_seen_at,work_packet_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
            ("rl-legacy", JEWELRY["title"], "claimed", 500, "usd", JEWELRY["verification"], JEWELRY["description"],
             None, bounty_ops.utcnow(), json.dumps(JEWELRY), bounty_ops.utcnow(), json.dumps(legacy)))
        conn.commit()
        conn.close()
        os.environ["OPENROUTER_API_KEY"] = "or-test"
        try:
            bounty_ops._ai_draft_attempts.clear()
            asyncio.run(bounty_ops.generate_ai_drafts_for_claimed_work(limit=10))
        finally:
            os.environ.pop("OPENROUTER_API_KEY", None)
        self.assertIsNone(load("rl-legacy").get("internal_draft"))


class EndpointTests(ResearchListCase):
    def test_owner_upload_review_and_submit_gate(self):
        insert(RIVERSIDE)
        c = self.client()
        owner = self.owner_headers(c)
        url = "/api/bounty/work/rl-riverside/draft"
        # unauthenticated and collaboration-secret callers cannot write the packet
        self.assertEqual(c.put(url, json={"items": rows(20), "owner_reviewed": True}).status_code, 401)
        # placeholder evidence rejected
        bad = rows(20)
        bad[0]["name"] = "TODO"
        self.assertEqual(c.put(url, json={"items": bad, "owner_reviewed": True}, headers=owner).status_code, 422)
        # populated but not reviewed
        r = c.put(url, json={"items": rows(20)}, headers=owner)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertFalse(r.json()["owner_reviewed"])
        self.assertIsNone(bounty_ops._build_approved_submission_payload("rl-riverside", load("rl-riverside")))
        # submit without owner auth is rejected
        self.assertEqual(c.post("/api/bounty/work/rl-riverside/submit", json={"approved": True}).status_code, 401)
        # owner marks reviewed
        r = c.put(url, json={"owner_reviewed": True}, headers=owner)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(r.json()["submission_blockers"], [])
        packet = load("rl-riverside")
        self.assertIsNotNone(bounty_ops._build_approved_submission_payload("rl-riverside", packet))
        # submit still requires explicit approved=true (fails before any network call)
        r = c.post("/api/bounty/work/rl-riverside/submit", json={"approved": False}, headers=owner)
        self.assertEqual(r.status_code, 400)
        queue = bounty_ops.bounty_work_queue()
        item = next(a for a in queue["assignments"] if a["bounty_id"] == "rl-riverside")
        self.assertEqual(item["review_flags"], ["Research list ready: owner may submit after approval"])

    def test_collaborator_evidence_attaches_unreviewed(self):
        insert(JEWELRY)
        c = self.client()
        content = json.dumps({"items": rows(10, "Sample Brand")})
        r = c.post("/api/bounty/collaborate",
                   json={"bounty_id": "rl-jewelry", "kind": "deliverable_draft", "content": content, "source": "grok"},
                   headers={"X-Collaboration-Token": "shared-secret"})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["research_list_evidence"][0]["attached"])
        packet = load("rl-jewelry")
        self.assertEqual(packet["status"], "research_list_pending_owner_review")
        self.assertIsNone(bounty_ops._build_approved_submission_payload("rl-jewelry", packet))
        owner = self.owner_headers(c)
        r = c.put("/api/bounty/work/rl-jewelry/draft", json={"owner_reviewed": True}, headers=owner)
        self.assertEqual(r.status_code, 200, r.text)
        self.assertIsNotNone(bounty_ops._build_approved_submission_payload("rl-jewelry", load("rl-jewelry")))

    def test_dashboard_shows_research_list_controls(self):
        html = self.client().get("/bounty").text
        self.assertIn("researchListReady", html)
        self.assertIn("/draft", html)
        self.assertIn("'premium_pen_sales_package'].includes(packet.task_type)||researchListReady", html)


if __name__ == "__main__":
    unittest.main()
