import json
import os
import tempfile
import unittest
from datetime import datetime, timezone, timedelta

_TMP = tempfile.TemporaryDirectory()
os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "retry.db")
os.environ["BOUNTY_STATE_DIR"] = os.path.join(_TMP.name, "bounty")

from main import retry_cooldown_minutes, api_cooldown_active, db


class RetryWindowTests(unittest.TestCase):
    def test_minutes_and_fractional_seconds(self):
        self.assertEqual(retry_cooldown_minutes("Please try again in 13m25.805s."), 14)

    def test_hours_minutes_and_seconds(self):
        self.assertEqual(retry_cooldown_minutes("retry in 1h2m3s"), 63)

    def test_seconds_round_up_to_one_minute(self):
        self.assertEqual(retry_cooldown_minutes("try again in 12s"), 1)

    def test_missing_provider_retry_returns_none(self):
        self.assertIsNone(retry_cooldown_minutes("daily request limit exceeded"))

    def test_retry_honors_provider_windows_up_to_seven_days(self):
        self.assertEqual(retry_cooldown_minutes("retry in 48h"), 2880)
        self.assertEqual(retry_cooldown_minutes("retry in 240h"), 10080)

    def test_persisted_pause_is_shortened_to_explicit_provider_window(self):
        conn = db()
        event_time = datetime.now(timezone.utc) - timedelta(minutes=1)
        long_pause = (datetime.now(timezone.utc) + timedelta(hours=23)).isoformat()
        conn.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('api_rate_limit_until',?)", (long_pause,))
        conn.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",
                     (event_time.isoformat(), "system", "api_cooldown_set", json.dumps({"reason": "analyst_daily_limit"})))
        conn.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",
                     (event_time.isoformat(), "research_director", "daily_review_failed", json.dumps({"error": "Please try again in 13m25.805s"})))
        conn.commit()
        conn.close()

        self.assertTrue(api_cooldown_active())
        conn = db()
        stored = conn.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone()["value"]
        conn.close()
        expected = event_time + timedelta(minutes=14)
        actual = datetime.fromisoformat(stored)
        self.assertLess(abs((actual - expected).total_seconds()), 2)


if __name__ == "__main__":
    unittest.main()
