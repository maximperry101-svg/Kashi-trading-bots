import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

import ops_supervisor


class SupervisorSchemaTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        previous = ops_supervisor.DB
        self.addCleanup(setattr, ops_supervisor, "DB", previous)
        ops_supervisor.DB = os.path.join(self.tmp.name, "fresh.db")

    def test_fresh_database_has_payout_columns(self):
        conn = ops_supervisor._db()
        columns = {row[1] for row in conn.execute("PRAGMA table_info(ops_bounty_lifecycle)")}
        conn.close()
        self.assertTrue({
            "payout_status", "payout_amount_cents", "payout_currency", "claim_id"
        }.issubset(columns))

    def test_existing_database_migrates_without_data_loss(self):
        old_path = os.path.join(self.tmp.name, "old.db")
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
            ops_supervisor.AGENT_FILE = Path(self.tmp.name) / "missing.json"
            import asyncio
            result = asyncio.run(ops_supervisor.supervisor_check())
            self.assertFalse(result["ok"])
            self.assertEqual(result["state"], "waiting_for_agent_credentials")
        finally:
            ops_supervisor.AGENT_FILE = previous


if __name__ == "__main__":
    unittest.main()
