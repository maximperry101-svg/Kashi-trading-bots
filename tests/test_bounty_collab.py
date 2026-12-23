import asyncio
import json
import os
import tempfile
import unittest
from unittest.mock import patch

if not os.environ.get("DATABASE_PATH") or os.environ["DATABASE_PATH"].startswith("/data/"):
    _TMP = tempfile.TemporaryDirectory()
    os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "collab.db")
    os.environ.setdefault("BOUNTY_STATE_DIR", os.path.join(_TMP.name, "bounty"))

import bounty_ops

KEYS = ("OPENROUTER_API_KEY", "GEMINI_API_KEY", "OPENAI_API_KEY", "OPENAI_API_ENABLED",
        "COLLABORATION_SECRET", "OWNER_CONTROL_PASSWORD", "BOUNTY_AI_DRAFTS_ENABLED")

CLAIMED = {
    "_id": "claimed-custom-1",
    "status": "claimed",
    "title": "Write a short product FAQ for a scheduling app",
    "description": "Write a concise FAQ of five questions and answers for a scheduling app landing page.",
    "verification": "1) Five questions and answers.\n2) Clear, friendly tone.",
}

DRAFT_JSON = json.dumps({
    "deliverable_text": "FAQ\n\n" + "\n\n".join(
        f"Q{i}: Question {i} about scheduling?\nA{i}: A clear, friendly answer explaining how scheduling works for customers."
        for i in range(1, 6)),
    "qa_checklist": ["Five questions and answers included.", "Friendly tone used."],
    "limitations": ["Owner should confirm product specifics."],
})


def insert_claimed(bounty_id):
    packet = bounty_ops._build_work_packet({**CLAIMED, "_id": bounty_id})
    conn = bounty_ops._db()
    bounty_ops._ensure_work_queue_schema(conn)
    conn.execute("DELETE FROM bounty_work_queue WHERE bounty_id=?", (bounty_id,))
    conn.execute(
        """INSERT INTO bounty_work_queue(bounty_id,title,status,payout_cents,currency,verification,description,
        delivery_window_ms,updated_at,work_json,last_seen_at,work_packet_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
        (bounty_id, CLAIMED["title"], "claimed", 1500, "usd", CLAIMED["verification"], CLAIMED["description"],
         None, bounty_ops.utcnow(), json.dumps(CLAIMED), bounty_ops.utcnow(), json.dumps(packet)),
    )
    conn.commit()
    conn.close()
    return packet


def load_packet(bounty_id):
    conn = bounty_ops._db()
    row = conn.execute("SELECT work_packet_json FROM bounty_work_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
    conn.close()
    return json.loads(row["work_packet_json"])


class BountyCase(unittest.TestCase):
    def setUp(self):
        self._saved = {k: os.environ.get(k) for k in KEYS}
        for k in KEYS:
            os.environ.pop(k, None)
        bounty_ops._ai_draft_attempts.clear()

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


class AiDraftTests(BountyCase):
    def test_claimed_assignment_without_template_gets_ai_draft(self):
        packet = insert_claimed("ai-draft-1")
        self.assertIsNone(packet.get("internal_draft"))
        os.environ["OPENROUTER_API_KEY"] = "or-test"
        calls = []

        async def fake(prompt, order=("openrouter", "gemini", "openai")):
            calls.append(order)
            return "openrouter", DRAFT_JSON, []
        with patch.object(bounty_ops, "_draft_text_with_fallback", fake):
            result = asyncio.run(bounty_ops.generate_ai_drafts_for_claimed_work())
        self.assertGreaterEqual(result["drafted"], 1)
        updated = load_packet("ai-draft-1")
        self.assertEqual(updated["status"], "draft_ready_for_owner_review")
        self.assertTrue(updated["internal_draft"]["ai_generated"])
        self.assertEqual(updated["internal_draft"]["generated_by"], "openrouter")
        self.assertTrue(updated["owner_approval_required"])
        self.assertFalse(updated["submission_enabled"])

    def test_ai_draft_survives_resync_and_requires_owner_approval_to_submit(self):
        insert_claimed("ai-draft-2")
        os.environ["GEMINI_API_KEY"] = "gem-test"

        async def fake(prompt, order=("openrouter", "gemini", "openai")):
            return "gemini", DRAFT_JSON, []
        with patch.object(bounty_ops, "_draft_text_with_fallback", fake):
            asyncio.run(bounty_ops.generate_ai_drafts_for_claimed_work())
        fresh = bounty_ops._build_work_packet({**CLAIMED, "_id": "ai-draft-2"})
        self.assertIsNone(fresh.get("internal_draft"))
        conn = bounty_ops._db()
        existing = conn.execute("SELECT work_packet_json FROM bounty_work_queue WHERE bounty_id='ai-draft-2'").fetchone()
        conn.close()
        preserved = bounty_ops._preserve_existing_draft(existing["work_packet_json"], fresh)
        self.assertTrue(preserved["internal_draft"]["ai_generated"])
        payload = bounty_ops._build_approved_submission_payload("ai-draft-2", preserved)
        self.assertIsNotNone(payload)
        self.assertEqual(payload["deliverables"][0]["type"], "text")

    def test_unverified_ai_draft_cannot_be_submitted(self):
        packet = {"status": "draft_ready_for_owner_review", "task_type": "manual_scope_review",
                  "internal_draft": {"ai_generated": True, "text": "Research list\n" + "[NEEDS SOURCE] item " * 20, "qa": ["x"]}}
        self.assertIsNone(bounty_ops._build_approved_submission_payload("x", packet))

    def test_research_list_tasks_remain_blocked_from_submission(self):
        packet = {"status": "draft_ready_for_owner_review", "task_type": "public_name_website_list",
                  "internal_draft": {"ai_generated": True, "text": "list " * 50, "qa": ["x"]}}
        self.assertIsNone(bounty_ops._build_approved_submission_payload("x", packet))

    def test_no_provider_means_no_draft(self):
        insert_claimed("ai-draft-3")
        result = asyncio.run(bounty_ops.generate_ai_drafts_for_claimed_work())
        self.assertEqual(result["drafted"], 0)
        self.assertIsNone(load_packet("ai-draft-3").get("internal_draft"))

    def test_provider_order_is_openrouter_gemini_openai(self):
        os.environ["OPENROUTER_API_KEY"] = "or"
        os.environ["GEMINI_API_KEY"] = "g"
        os.environ["OPENAI_API_KEY"] = "sk"
        os.environ["OPENAI_API_ENABLED"] = "true"
        self.assertEqual(bounty_ops.bounty_ai_providers(), {"openrouter": True, "gemini": True, "openai": True})

    def test_parse_ai_draft_accepts_fenced_json(self):
        fence = chr(96) * 3
        parsed = bounty_ops._parse_ai_draft(fence + "json\n" + DRAFT_JSON + "\n" + fence)
        self.assertIn("FAQ", parsed["text"])
        self.assertTrue(parsed["qa"])


class CollaborationEndpointTests(BountyCase):
    def client(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        app = FastAPI()
        app.include_router(bounty_ops.router)
        return TestClient(app)

    def test_intake_requires_configuration_and_token(self):
        c = self.client()
        body = {"bounty_id": "b1", "kind": "proposal", "content": "A tailored proposal draft for this bounty."}
        self.assertEqual(c.post("/api/bounty/collaborate", json=body).status_code, 503)
        os.environ["COLLABORATION_SECRET"] = "shared-secret"
        self.assertEqual(c.post("/api/bounty/collaborate", json=body).status_code, 401)
        self.assertEqual(c.post("/api/bounty/collaborate", json=body, headers={"X-Collaboration-Token": "wrong"}).status_code, 401)

    def test_intake_stores_drafts_with_shared_secret_or_owner_password(self):
        c = self.client()
        os.environ["COLLABORATION_SECRET"] = "shared-secret"
        body = {"drafts": [
            {"bounty_id": "collab-b1", "kind": "proposal", "title": "Pen package", "content": "Proposal angle: emphasize the complete timed pitch and objection handling.", "provider": "openrouter"},
            {"bounty_id": "collab-b1", "kind": "delivery_plan", "content": "Delivery plan: outline, draft, QA against acceptance criteria, owner review."},
        ]}
        r = c.post("/api/bounty/collaborate", json=body, headers={"X-Collaboration-Token": "shared-secret"})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertEqual(len(r.json()["stored"]), 2)
        self.assertEqual(r.json()["status"], "pending_owner_review")
        os.environ["OWNER_CONTROL_PASSWORD"] = "owner-pw"
        r = c.post("/api/bounty/collaborate", json={"bounty_id": "collab-b2", "kind": "proposal", "content": "Another tailored proposal draft from the company agent."},
                   headers={"Authorization": "Bearer owner-pw"})
        self.assertEqual(r.status_code, 200, r.text)
        drafts = c.get("/api/bounty/collaborate/drafts", params={"bounty_id": "collab-b1"}).json()["drafts"]
        self.assertEqual({d["kind"] for d in drafts}, {"proposal", "delivery_plan"})
        feed = c.get("/api/bounty/collaborate").json()
        self.assertIn("open_opportunities", feed)
        self.assertIn("recent_bids", feed)
        self.assertGreaterEqual(len(feed["drafts"]), 3)

    def test_intake_validates_payload(self):
        c = self.client()
        os.environ["COLLABORATION_SECRET"] = "shared-secret"
        h = {"X-Collaboration-Token": "shared-secret"}
        self.assertEqual(c.post("/api/bounty/collaborate", json={"kind": "proposal", "content": "x" * 30}, headers=h).status_code, 400)
        self.assertEqual(c.post("/api/bounty/collaborate", json={"bounty_id": "b", "kind": "submit_now", "content": "x" * 30}, headers=h).status_code, 400)

    def test_submit_endpoint_still_requires_owner(self):
        c = self.client()
        os.environ["OWNER_CONTROL_PASSWORD"] = "owner-pw"
        os.environ["COLLABORATION_SECRET"] = "shared-secret"
        r = c.post("/api/bounty/work/ai-draft-1/submit", json={"approved": True}, headers={"X-Collaboration-Token": "shared-secret"})
        self.assertEqual(r.status_code, 401)


if __name__ == "__main__":
    unittest.main()
