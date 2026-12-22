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


if __name__ == "__main__":
    unittest.main()
