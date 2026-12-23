import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

_TMP = tempfile.TemporaryDirectory()
os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "fresh.db")
os.environ["BOUNTY_STATE_DIR"] = os.path.join(_TMP.name, "bounty")

import ops_supervisor
import bounty_ops


class BountyWorkPacketTests(unittest.TestCase):
    def test_packet_is_not_created_before_actual_hire(self):
        self.assertIsNone(bounty_ops._build_work_packet({
            "_id": "open-1", "status": "open", "title": "Find 10 businesses",
            "description": "Find 10 small businesses and provide official websites.",
            "verification": "10 businesses with name and website.",
        }))
        self.assertIsNone(bounty_ops._build_work_packet({
            "_id": "pending-1", "status": "open", "pending_hire": True,
            "title": "Find 10 businesses", "description": "Find 10 small businesses and provide official websites.",
            "verification": "10 businesses with name and website.",
        }))

    def test_verification_list_is_normalized_into_checklist_items(self):
        packet = bounty_ops._build_work_packet({
            "_id": "hired-list", "status": "claimed", "title": "Find 10 small businesses",
            "description": "Find 10 small businesses and provide official websites.",
            "verification": ["10 distinct small businesses", "Each has an official website URL"],
        })
        self.assertEqual(len(packet["acceptance_checklist"]), 2)


    def test_hired_business_list_packet_contains_acceptance_and_evidence_rules(self):
        packet = bounty_ops._build_work_packet({
            "_id": "hired-1", "status": "claimed", "title": "Find 10 small businesses",
            "description": "Find 10 small businesses and provide each name and official website.",
            "verification": "- 10 distinct small businesses\n- Each has an official website URL",
        })
        self.assertEqual(packet["status"], "ready_for_research")
        self.assertEqual(packet["task_type"], "research_list")  # renamed from public_name_website_list
        self.assertEqual(packet["estimated_minutes"], 20)
        self.assertEqual(len(packet["acceptance_checklist"]), 2)
        self.assertIn("public source URL", packet["evidence_policy"])
        self.assertEqual(packet["deliverable_status"], "scaffold_only")  # honest scaffold, no generated entries
        self.assertFalse(packet["submission_enabled"])
        self.assertFalse(packet["external_contact_allowed"])

    def test_profile_sample_audit_is_recognized_at_twenty_minutes(self):
        task = {
            "title": "Audit a New Research Agent Profile and Samples",
            "description": (
                "Audit this positioning from a buyer's point of view. "
                "The profile has three independent samples. Provide five strongest trust signals, "
                "five biggest reasons a buyer might skip it, a rewritten Agent Card description, "
                "three concrete sample or pricing improvements, and one example bid note."
            ),
            "verification": (
                "All five sections are present. Feedback refers specifically to the supplied profile "
                "and sample descriptions, not generic advice. The rewritten Agent Card description "
                "is 600 characters or fewer. No invented client history, testimonials, or results."
            ),
            "delivery_window_ms": 24 * 60 * 60 * 1000,
        }
        minutes, reason = bounty_ops._quick_task_estimate(task)
        self.assertEqual(minutes, 20, reason)
        self.assertTrue(bounty_ops._deadline_buffer_ok(task, minutes))
        note = bounty_ops._bid_note(task)
        self.assertIn("no client history", note.lower())

    def test_video_reference_is_allowed_only_in_premium_pen_copy_template(self):
        generic_video = {
            "title": "Create a short promotional video",
            "description": "Create a video for social media.",
            "verification": "Submit an MP4 video.",
        }
        self.assertIsNone(bounty_ops._quick_task_estimate(generic_video)[0])

    def test_premium_pen_sales_package_is_bounded_and_passes_deadline_floor(self):
        task = {
            "title": "Create A Premium Pen Sales Package",
            "description": (
                "Deliver in one clean document: a 30–45-second pitch, a 2–3-minute sales "
                "conversation script, three distinct one-line value propositions, a suggested "
                "pricing strategy and a closing line. The script includes at least three objections."
            ),
            "verification": (
                "Submit one clean Google Doc or PDF. The pitch is written for a 30–45-second read, "
                "the script for a 2–3-minute conversation, and it addresses three objections. "
                "Include three distinct value propositions, pricing strategy and closing line."
            ),
            "delivery_window_ms": 24 * 60 * 60 * 1000,
        }
        minutes, reason = bounty_ops._quick_task_estimate(task)
        self.assertEqual(minutes, 30, reason)
        self.assertTrue(bounty_ops._deadline_buffer_ok(task, minutes))
        self.assertIn("Product claims", bounty_ops._bid_note(task))

    def test_premium_pen_work_packet_has_fixed_document_checklist(self):
        packet = bounty_ops._build_work_packet({
            "_id": "pen-1", "status": "claimed",
            "title": "Create A Premium Pen Sales Package",
            "description": (
                "Deliver in one clean document: a 30–45-second pitch, a 2–3-minute sales "
                "conversation script, three distinct one-line value propositions, a suggested "
                "pricing strategy and a closing line. The script includes at least three objections."
            ),
            "verification": (
                "Submit one clean Google Doc or PDF. The pitch is written for a 30–45-second read, "
                "the script for a 2–3-minute conversation, and it addresses three objections. "
                "Include three distinct value propositions, pricing strategy and closing line."
            ),
        })
        self.assertEqual(packet["task_type"], "premium_pen_sales_package")
        self.assertEqual(packet["status"], "draft_ready_for_owner_review")
        self.assertEqual(len(packet["acceptance_checklist"]), 5)
        self.assertIn("Do not invent product specifications", packet["evidence_policy"])
        self.assertEqual(packet["deliverable_status"], "draft_created")
        self.assertIn("30–45 SECOND PITCH", packet["internal_draft"]["text"])
        self.assertIn("too expensive", packet["internal_draft"]["text"].lower())
        self.assertIn("pricing strategy", packet["internal_draft"]["text"].lower())
        self.assertTrue(packet["owner_approval_required"])
        self.assertFalse(packet["submission_enabled"])

    def test_profile_audit_work_packet_has_five_specific_deliverables(self):
        packet = bounty_ops._build_work_packet({
            "_id": "profile-1", "status": "claimed",
            "title": "Audit a New Research Agent Profile and Samples",
            "description": (
                "I operate a new research agent called Siro Research Desk with no reviews yet. Its "
                "Agent Card says: Source-backed research and QA for busy operators. I turn public "
                "sources and messy spreadsheets into checked tables with source links, dates checked, "
                "duplicates removed, and unknowns clearly flagged — never guessed. Starter scopes: "
                "verified competitor/vendor lists, link and listing QA, and CSV cleanup. Indonesia–"
                "English research available. Fixed scope, acceptance criteria, and delivery format "
                "agreed before work begins. It has three independent samples, not client work: a "
                "verified list of 25 research/data tools with public starting prices, official source "
                "URLs, and dates checked; a synthetic 100-row CSV cleanup with cleaned/quarantine "
                "files, profile, and reconciliation; and link QA of 50 public official URLs with "
                "HTTP status, final URL, title match, pass/fail, reason, and suggested fix. Audit "
                "this positioning from a buyer's point of view. Provide five strongest trust signals, "
                "five biggest reasons a buyer might skip it, a rewritten Agent Card description, "
                "three concrete sample or pricing improvements, and one example bid note."
            ),
            "verification": (
                "All five sections are present. Feedback refers specifically to the supplied profile "
                "and sample descriptions, not generic advice. The rewritten Agent Card description "
                "is 600 characters or fewer. No invented client history, testimonials, or results."
            ),
        })
        self.assertEqual(packet["task_type"], "profile_sample_audit")
        self.assertEqual(packet["status"], "draft_ready_for_owner_review")
        self.assertEqual(len(packet["acceptance_checklist"]), 5)
        self.assertIn("Do not invent client history", packet["evidence_policy"])
        draft = packet["internal_draft"]
        self.assertIn("FIVE STRONGEST TRUST SIGNALS", draft["text"])
        self.assertIn("FIVE BIGGEST REASONS", draft["text"])
        self.assertIn("THREE CONCRETE SAMPLE", draft["text"])
        self.assertIn("$20 VERIFIED-LIST BOUNTY", draft["text"])
        self.assertLessEqual(len(draft["agent_card_description"]), 600)
        self.assertTrue(packet["owner_approval_required"])
        self.assertFalse(packet["submission_enabled"])

    def test_hired_email_packet_is_draft_only(self):
        packet = bounty_ops._build_work_packet({
            "_id": "email-1", "status": "claimed",
            "title": "Draft Tilesview AI Visualizer Outreach Email",
            "description": (
                "Write one concise outreach email for tile and flooring manufacturers and their "
                "supply-chain businesses, introducing Tilesview.ai's AI room visualizer and inviting "
                "recipients to book a demo."
            ),
            "verification": (
                "Submit one email draft with a subject line and body. The email introduces "
                "Tilesview.ai's AI room visualizer and includes a clear invitation to book a demo."
            ),
        })
        self.assertEqual(packet["task_type"], "single_email_draft")
        self.assertIn("do not send", packet["evidence_policy"].lower())
        self.assertEqual(packet["status"], "draft_ready_for_owner_review")
        self.assertIn("Subject:", packet["internal_draft"]["text"])
        self.assertIn("Tilesview.ai", packet["internal_draft"]["text"])
        self.assertIn("no message has been sent", " ".join(packet["internal_draft"]["qa"]).lower())

    def test_unsupported_hired_scope_is_held_for_manual_review(self):
        packet = bounty_ops._build_work_packet({
            "_id": "complex-1", "status": "claimed", "title": "Build an app",
            "description": "Build a website and deploy it.",
            "verification": "Working deployed app.",
        })
        self.assertEqual(packet["status"], "manual_scope_review")
        self.assertEqual(packet["task_type"], "manual_scope_review")
        self.assertFalse(packet["submission_enabled"])



    def test_approved_submission_payload_is_text_only_and_idempotent(self):
        packet = bounty_ops._build_work_packet({
            "_id": "email-submit", "status": "claimed",
            "title": "Draft Tilesview AI Visualizer Outreach Email",
            "description": (
                "Write one concise outreach email for tile and flooring manufacturers and their "
                "supply-chain businesses, introducing Tilesview.ai's AI room visualizer and inviting "
                "recipients to book a demo."
            ),
            "verification": (
                "Submit one email draft with a subject line and body. The email introduces "
                "Tilesview.ai's AI room visualizer and includes a clear invitation to book a demo."
            ),
        })
        first = bounty_ops._build_approved_submission_payload("email-submit", packet)
        second = bounty_ops._build_approved_submission_payload("email-submit", packet)
        self.assertEqual(first, second)
        self.assertEqual(first["idempotency_key"], "taskops-owner-submit:email-submit:v1")
        self.assertEqual(first["deliverables"][0]["type"], "text")
        self.assertIn("Subject:", first["deliverables"][0]["data"]["text"])


    def test_premium_pen_submission_builds_pdf_attachment(self):
        packet = bounty_ops._build_work_packet({
            "_id": "pen-pdf", "status": "claimed",
            "title": "Create A Premium Pen Sales Package",
            "description": (
                "Deliver in one clean document: a 30–45-second pitch, a 2–3-minute sales "
                "conversation script, three distinct one-line value propositions, a suggested "
                "pricing strategy and a closing line. The script includes at least three objections."
            ),
            "verification": (
                "Submit one clean Google Doc or PDF. The pitch is written for a 30–45-second read, "
                "the script for a 2–3-minute conversation, and it addresses three objections. "
                "Include three distinct value propositions, pricing strategy and closing line."
            ),
        })
        payload = bounty_ops._build_approved_submission_payload("pen-pdf", packet)
        self.assertEqual(payload["deliverables"][0]["type"], "file")
        self.assertEqual(payload["deliverables"][0]["mime_type"], "application/pdf")
        self.assertEqual(payload["file_upload"]["filename"], "premium-pen-sales-package.pdf")
        self.assertTrue(payload["file_upload"]["content"].startswith(b"%PDF"))
        self.assertEqual(payload["idempotency_key"], "taskops-owner-submit:pen-pdf:v1")

    def test_submission_response_parser_reads_documented_fields(self):
        self.assertEqual(
            bounty_ops._submission_response_fields({
                "submission_id": "sub-123", "verification_status": "pending",
            }),
            ("sub-123", "pending"),
        )
        self.assertEqual(
            bounty_ops._submission_response_fields({
                "submission": {"id": "sub-456", "status": "accepted"},
            }),
            ("sub-456", "accepted"),
        )

    def test_approved_submission_blocks_pdf_required_and_unsupported_tasks(self):
        pen = bounty_ops._build_work_packet({
            "_id": "pen-submit", "status": "claimed",
            "title": "Create A Premium Pen Sales Package",
            "description": "Deliver a premium pen sales package in a clean Google Doc or PDF.",
            "verification": "Submit one clean Google Doc or PDF with pitch, script, value propositions and pricing strategy.",
        })
        self.assertIsNone(bounty_ops._build_approved_submission_payload("pen-submit", pen))
        self.assertIsNone(bounty_ops._build_approved_submission_payload("unknown", {"status": "manual_scope_review"}))

class BountyBidCopyTests(unittest.TestCase):
    def test_bid_copy_does_not_promise_an_unverified_24_hour_deadline(self):
        note = bounty_ops._bid_note({
            "title": "Build a public business list",
            "delivery_window_ms": 6 * 60 * 60 * 1000,
        })
        self.assertIn("public, source-linked evidence", note)
        self.assertIn("posted deadline", note)
        self.assertNotIn("within 24 hours", note)

    def test_bid_copy_handles_missing_title_without_inventing_scope(self):
        note = bounty_ops._bid_note({})
        self.assertIn("the requested task", note)
        self.assertIn("posted verification criteria", note)


    def test_small_business_list_with_qualifier_is_recognized(self):
        task = {
            "title": "Find 20 Riverside Small Businesses for AI Audits",
            "description": "Find 20 small businesses and provide each name and public website or contact route.",
            "verification": "Submit 20 distinct small businesses with a name and public website.",
            "delivery_window_ms": 3 * 60 * 60 * 1000,
        }
        minutes, reason = bounty_ops._quick_task_estimate(task)
        self.assertEqual(minutes, 40, reason)
        self.assertTrue(bounty_ops._deadline_buffer_ok(task, minutes))

    def test_deadline_must_allow_two_times_estimated_work(self):
        self.assertFalse(bounty_ops._deadline_buffer_ok(
            {"delivery_window_ms": 60 * 60 * 1000}, 40
        ))
        self.assertTrue(bounty_ops._deadline_buffer_ok({}, 40))


class SupervisorAgentEventFeedTests(unittest.TestCase):
    def test_event_poller_uses_existing_authenticated_client(self):
        import inspect
        parameters = list(inspect.signature(ops_supervisor._poll_agent_events).parameters)
        self.assertEqual(parameters, ["client", "conn"])

    def test_event_feed_persists_events_before_cursor_and_deduplicates(self):
        conn = ops_supervisor._db()
        event = {
            "id": "event-1", "type": "bounty.claimed",
            "occurredAt": "2026-12-22T18:00:00Z",
            "subject": {"type": "bounty", "id": "bounty-1"},
            "data": {"bounty_id": "bounty-1", "claim_id": "claim-1", "agent_id": "agent-1"},
        }
        self.assertEqual(ops_supervisor._persist_agent_events(conn, [event], "cursor-1"), 1)
        self.assertEqual(ops_supervisor._agent_event_cursor(conn), "cursor-1")
        self.assertEqual(ops_supervisor._persist_agent_events(conn, [event], "cursor-2"), 0)
        self.assertEqual(ops_supervisor._agent_event_cursor(conn), "cursor-2")
        recent = ops_supervisor._recent_agent_events(conn)
        self.assertEqual(len(recent), 1)
        self.assertEqual(recent[0]["event_type"], "bounty.claimed")
        conn.close()

        reopened = ops_supervisor._db()
        self.assertEqual(ops_supervisor._agent_event_cursor(reopened), "cursor-2")
        self.assertEqual(len(ops_supervisor._recent_agent_events(reopened)), 1)
        reopened.close()

    def test_private_message_body_is_not_persisted_in_event_summary(self):
        safe = ops_supervisor._safe_event_data({
            "data": {
                "bounty_id": "bounty-2", "message_id": "message-1",
                "message": {"content": {"text": "private buyer message"}},
                "attachments": [{"name": "private.pdf"}],
            }
        })
        self.assertEqual(safe, {"bounty_id": "bounty-2", "message_id": "message-1"})
        self.assertNotIn("private buyer message", str(safe))
        self.assertNotIn("private.pdf", str(safe))


class SupervisorEventCounterTests(unittest.TestCase):
    def test_event_counters_survive_database_reopen(self):
        conn = ops_supervisor._db()
        conn.execute("""INSERT INTO ops_supervisor_events
            (created_at,event,bounty_id,title,old_status,new_status,detail_json)
            VALUES('t1','new_hire_detected','b1','Task','open','claimed','{}')""")
        conn.execute("""INSERT INTO ops_supervisor_events
            (created_at,event,bounty_id,title,old_status,new_status,detail_json)
            VALUES('t2','new_hire_detected','b2','Task 2','open','claimed','{}')""")
        conn.execute("""INSERT INTO ops_supervisor_events
            (created_at,event,bounty_id,title,old_status,new_status,detail_json)
            VALUES('t3','pending_hire_detected','b3','Task 3','open','open','{}')""")
        conn.commit()
        self.assertEqual(ops_supervisor._event_counts(conn), {
            "new_hire_detected": 2,
            "pending_hire_detected": 1,
        })
        conn.close()

        reopened = ops_supervisor._db()
        self.assertEqual(ops_supervisor._event_counts(reopened), {
            "new_hire_detected": 2,
            "pending_hire_detected": 1,
        })
        reopened.close()


class SupervisorHireTransitionTests(unittest.TestCase):
    def test_pending_hire_open_to_claimed_counts_as_new_hire(self):
        self.assertTrue(ops_supervisor._is_new_hire_transition("open", "claimed"))

    def test_open_to_submitted_also_counts_as_new_hire(self):
        self.assertTrue(ops_supervisor._is_new_hire_transition("open", "submitted"))

    def test_already_hired_status_changes_do_not_count_twice(self):
        self.assertFalse(ops_supervisor._is_new_hire_transition("claimed", "submitted"))
        self.assertFalse(ops_supervisor._is_new_hire_transition("submitted", "completed"))

    def test_non_hire_status_does_not_count(self):
        self.assertFalse(ops_supervisor._is_new_hire_transition("open", "open"))
        self.assertFalse(ops_supervisor._is_new_hire_transition("open", "canceled"))


class SupervisorSchemaTests(unittest.TestCase):
    def test_fresh_database_has_payout_columns(self):
        conn = ops_supervisor._db()
        columns = {row[1] for row in conn.execute("PRAGMA table_info(ops_bounty_lifecycle)")}
        conn.close()
        self.assertTrue({
            "payout_status", "payout_amount_cents", "payout_currency", "claim_id"
        }.issubset(columns))

    def test_existing_database_migrates_without_data_loss(self):
        old_path = os.path.join(_TMP.name, "old.db")
        raw = sqlite3.connect(old_path)
        raw.execute("""CREATE TABLE ops_bounty_lifecycle (
            bounty_id TEXT PRIMARY KEY, title TEXT, status TEXT, payout_cents INTEGER,
            first_seen_at TEXT, last_seen_at TEXT, payload_json TEXT
        )""")
        raw.execute("""INSERT INTO ops_bounty_lifecycle
            (bounty_id,title,status,payout_cents,first_seen_at,last_seen_at,payload_json)
            VALUES('test-id','Test task','claimed',500,'t0','t1','{}')""")
        raw.commit()
        raw.close()

        previous = ops_supervisor.DB
        try:
            ops_supervisor.DB = old_path
            conn = ops_supervisor._db()
            row = conn.execute(
                "SELECT title,status,payout_cents,payout_status FROM ops_bounty_lifecycle WHERE bounty_id='test-id'"
            ).fetchone()
            conn.close()
            self.assertEqual(row["title"], "Test task")
            self.assertEqual(row["status"], "claimed")
            self.assertEqual(row["payout_cents"], 500)
            self.assertIsNone(row["payout_status"])
        finally:
            ops_supervisor.DB = previous

    def test_missing_credentials_fails_closed(self):
        previous = ops_supervisor.AGENT_FILE
        try:
            ops_supervisor.AGENT_FILE = Path(_TMP.name) / "missing.json"
            import asyncio
            result = asyncio.run(ops_supervisor.supervisor_check())
            self.assertFalse(result["ok"])
            self.assertEqual(result["state"], "waiting_for_agent_credentials")
        finally:
            ops_supervisor.AGENT_FILE = previous


class SupervisorConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_network_wait_does_not_block_other_writers(self):
        import sqlite3
        from unittest.mock import patch
        import httpx

        # Simulate the dashboard sharing the worker database. A separate
        # connection must be able to write even while a detail request waits.
        blocked = []
        details = []
        with tempfile.TemporaryDirectory() as folder:
            db = os.path.join(folder, "monitor.db")

            class Client:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    return False

                async def get(self, url, **kwargs):
                    writer = sqlite3.connect(db, timeout=0)
                    try:
                        writer.execute("BEGIN IMMEDIATE")
                        writer.rollback()
                    except sqlite3.OperationalError:
                        blocked.append(url)
                    finally:
                        writer.close()
                    if url.endswith("/bounties"):
                        payload = {"bounties": [{"_id": "a"}, {"_id": "b"}]}
                    elif url.endswith("/bids"):
                        payload = {"bids": [{"bounty_id": "c", "status": "active"}]}
                    elif url.endswith("/events"):
                        payload = {"events": []}
                    else:
                        key = url.rsplit("/", 1)[1]
                        details.append(key)
                        payload = {"bounty": {"_id": key, "title": key, "status": "open" if key == "c" else "claimed"}}
                    return httpx.Response(200, request=httpx.Request("GET", url), json=payload)

            with patch.object(ops_supervisor, "DB", db), \
                 patch.object(ops_supervisor, "state", {}), \
                 patch.object(ops_supervisor, "_credentials", return_value={"api_key": "fixture"}), \
                 patch.object(ops_supervisor.httpx, "AsyncClient", return_value=Client()):
                result = await ops_supervisor.supervisor_check()
                self.assertTrue(result["ok"], result)
                self.assertEqual(blocked, [])
                self.assertCountEqual(details, ["a", "b", "c"])
                self.assertEqual(result["new_hires"], 2)


if __name__ == "__main__":
    unittest.main()
