import asyncio
import os
import tempfile
import unittest
from unittest.mock import patch

_TMP = tempfile.TemporaryDirectory()
os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "watchdog.db")
os.environ["BOUNTY_STATE_DIR"] = os.path.join(_TMP.name, "bounty")

import watchdog


class WatchdogTests(unittest.TestCase):
    def test_supervisor_restarts_a_worker_that_exits(self):
        calls = {"count": 0}
        async def exits():
            calls["count"] += 1
        async def run():
            task = asyncio.create_task(watchdog.worker_supervisor({"test_worker": exits}, poll_seconds=0.02, backoff_base_seconds=0.01))
            await asyncio.sleep(0.12)
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        asyncio.run(run())
        self.assertGreaterEqual(calls["count"], 2)

    def test_snapshot_has_expected_shape(self):
        result = watchdog.watchdog_snapshot()
        self.assertIn("state", result)
        self.assertIn("workers", result)
        self.assertIn("restart_counts", result)
        self.assertIn("authority", result)

    def test_policy_pause_is_not_reported_as_crash(self):
        with patch("main.running", {"state": "paused", "last_cycle": None, "current_task": "rate-limit cooldown", "last_error": None, "local_screen": {}}):
            result = watchdog.watchdog_snapshot()
            market = next(x for x in result["workers"] if x["worker"] == "market_scanner")
            self.assertEqual(market["health"], "paused_by_policy")


if __name__ == "__main__":
    unittest.main()
