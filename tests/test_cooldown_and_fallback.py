import asyncio
import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

if not os.environ.get("DATABASE_PATH") or os.environ["DATABASE_PATH"].startswith("/data/"):
    _TMP = tempfile.TemporaryDirectory()
    os.environ["DATABASE_PATH"] = os.path.join(_TMP.name, "cooldown.db")
    os.environ.setdefault("BOUNTY_STATE_DIR", os.path.join(_TMP.name, "bounty"))

import main

PROVIDER_KEYS = ("OPENAI_API_KEY", "OPENAI_API_ENABLED", "OPENROUTER_API_KEY", "GEMINI_API_KEY",
                 "API_COOLDOWN_MAX_MINUTES", "OWNER_CONTROL_PASSWORD")


def team_json(roles):
    return json.dumps({r: {"probability_yes": 0.6, "confidence": 0.7, "recommendation": "YES",
                           "reason": "test", "missing_evidence": [], "evidence_for": [], "evidence_against": []}
                       for r in roles})


def active_roles():
    return [r for r in main.TEAM if all(main.get_agent_settings(r).get(k) for k in ("enabled", "research", "analysis"))]


class EnvCase(unittest.TestCase):
    def setUp(self):
        self._saved = {k: os.environ.get(k) for k in PROVIDER_KEYS}
        for k in PROVIDER_KEYS:
            os.environ.pop(k, None)
        main.clear_api_cooldown("test_setup")
        main.client = None

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        main.clear_api_cooldown("test_teardown")
        main.client = None

    def stored_until(self):
        c = main.db()
        row = c.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone()
        c.close()
        return datetime.fromisoformat(row["value"]) if row else None


class CooldownCapTests(EnvCase):
    def test_default_cap_is_sixty_minutes(self):
        self.assertEqual(main.api_cooldown_max_minutes(), 60)

    def test_setting_cooldown_is_capped(self):
        main.set_api_cooldown(1890, "provider_retry_window")
        until = self.stored_until()
        self.assertLessEqual(until, datetime.now(timezone.utc) + timedelta(minutes=60, seconds=5))
        self.assertTrue(main.api_cooldown_active())

    def test_cap_is_configurable(self):
        os.environ["API_COOLDOWN_MAX_MINUTES"] = "15"
        main.set_api_cooldown(600, "x")
        self.assertLessEqual(self.stored_until(), datetime.now(timezone.utc) + timedelta(minutes=15, seconds=5))

    def test_short_cooldown_is_not_extended(self):
        main.set_api_cooldown(10, "x")
        self.assertLessEqual(self.stored_until(), datetime.now(timezone.utc) + timedelta(minutes=10, seconds=5))

    def test_persisted_stale_pause_self_heals_on_read(self):
        stale = (datetime.now(timezone.utc) + timedelta(hours=24)).isoformat()
        c = main.db()
        c.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('api_rate_limit_until',?)", (stale,))
        c.commit(); c.close()
        self.assertTrue(main.api_cooldown_active())
        self.assertLessEqual(self.stored_until(), datetime.now(timezone.utc) + timedelta(minutes=60, seconds=5))

    def test_clear_removes_persisted_cooldown(self):
        main.set_api_cooldown(30, "x")
        self.assertTrue(main.api_cooldown_active())
        previous = main.clear_api_cooldown("test")
        self.assertIsNotNone(previous)
        self.assertIsNone(self.stored_until())
        self.assertFalse(main.api_cooldown_active())


class CooldownEndpointTests(EnvCase):
    def _client(self):
        from fastapi.testclient import TestClient
        return TestClient(main.app)

    def test_clear_endpoint_requires_owner(self):
        os.environ["OWNER_CONTROL_PASSWORD"] = "owner-secret"
        main.set_api_cooldown(30, "x")
        with patch.object(main, "lifespan", main.lifespan):
            c = main.db(); c.close()
        from fastapi.testclient import TestClient
        client = TestClient(main.app)
        self.assertEqual(client.post("/api/office/cooldown/clear").status_code, 401)
        self.assertTrue(main.api_cooldown_active())

    def test_clear_endpoint_with_owner_session(self):
        os.environ["OWNER_CONTROL_PASSWORD"] = "owner-secret"
        main.set_api_cooldown(30, "x")
        from fastapi.testclient import TestClient
        client = TestClient(main.app)
        token = client.post("/api/owner/login", json={"password": "owner-secret"}).json()["token"]
        r = client.post("/api/office/cooldown/clear", headers={"Authorization": "Bearer " + token})
        self.assertEqual(r.status_code, 200, r.text)
        self.assertTrue(r.json()["cleared"])
        self.assertFalse(main.api_cooldown_active())
        self.assertIsNone(self.stored_until())


class FallbackTests(EnvCase):
    def setUp(self):
        super().setUp()
        os.environ["OPENAI_API_ENABLED"] = "true"
        os.environ["OPENAI_API_KEY"] = "sk-test-openai"
        os.environ["OPENROUTER_API_KEY"] = "or-test"
        os.environ["GEMINI_API_KEY"] = "gem-test"
        self.roles = active_roles()
        self.calls = []

    def _fake(self, failing):
        async def openai(*a, **k):
            self.calls.append("openai")
            if "openai" in failing:
                raise RuntimeError(failing["openai"])
            return team_json(self.roles), json.loads(team_json(self.roles)), "resp-openai"

        async def openrouter(*a, **k):
            self.calls.append("openrouter")
            if "openrouter" in failing:
                raise RuntimeError(failing["openrouter"])
            return team_json(self.roles), json.loads(team_json(self.roles)), "resp-or"

        async def gemini(*a, **k):
            self.calls.append("gemini")
            if "gemini" in failing:
                raise RuntimeError(failing["gemini"])
            return team_json(self.roles), json.loads(team_json(self.roles)), "resp-gem"
        return patch.multiple(main, _call_openai_json=openai, _call_openrouter_json=openrouter, _call_gemini_json=gemini)

    def analyze(self):
        return asyncio.run(main.analyst_team({"ticker": "TEST", "title": "Test market"}))

    def test_openai_429_falls_back_to_openrouter(self):
        if not self.roles:
            self.skipTest("no active roles")
        with self._fake({"openai": "Error code: 429 - rate_limit_exceeded. Please try again in 31h30m."}):
            results = self.analyze()
        self.assertEqual(self.calls, ["openai", "openrouter"])
        self.assertTrue(all(v["analysis_ok"] for v in results.values()))
        self.assertEqual({v["provider"] for v in results.values()}, {"openrouter"})
        # The OpenAI 429 still records an OpenAI-only cooldown, capped at 60 minutes.
        self.assertTrue(main.api_cooldown_active())
        self.assertLessEqual(self.stored_until(), datetime.now(timezone.utc) + timedelta(minutes=60, seconds=5))
        # ...but analysis remains available through the fallback provider.
        self.assertTrue(main.analysis_ai_available())

    def test_openai_cooldown_skips_openai_and_uses_openrouter(self):
        if not self.roles:
            self.skipTest("no active roles")
        main.set_api_cooldown(50, "test")
        with self._fake({}):
            results = self.analyze()
        self.assertEqual(self.calls, ["openrouter"])
        self.assertTrue(all(v["analysis_ok"] for v in results.values()))

    def test_gemini_used_when_openrouter_fails(self):
        if not self.roles:
            self.skipTest("no active roles")
        os.environ["OPENAI_API_ENABLED"] = "false"
        with self._fake({"openrouter": "429 free limit"}):
            results = self.analyze()
        self.assertEqual(self.calls, ["openrouter", "gemini"])
        self.assertEqual({v["provider"] for v in results.values()}, {"gemini"})

    def test_openai_disabled_with_fallback_still_analyzes(self):
        if not self.roles:
            self.skipTest("no active roles")
        os.environ["OPENAI_API_ENABLED"] = "false"
        with self._fake({}):
            results = self.analyze()
        self.assertEqual(self.calls, ["openrouter"])
        self.assertTrue(results)

    def test_all_providers_failing_returns_failed_assessments(self):
        if not self.roles:
            self.skipTest("no active roles")
        with self._fake({"openai": "500", "openrouter": "500", "gemini": "500"}):
            results = self.analyze()
        self.assertEqual(self.calls, ["openai", "openrouter", "gemini"])
        self.assertFalse(any(v["analysis_ok"] for v in results.values()))

    def test_invalid_fallback_json_moves_to_next_provider(self):
        if not self.roles:
            self.skipTest("no active roles")
        main.set_api_cooldown(50, "test")

        async def bad_openrouter(*a, **k):
            self.calls.append("openrouter")
            bad = {"unexpected": True}
            return json.dumps(bad), bad, "x"

        async def gemini(*a, **k):
            self.calls.append("gemini")
            return team_json(self.roles), json.loads(team_json(self.roles)), "g"
        with patch.multiple(main, _call_openrouter_json=bad_openrouter, _call_gemini_json=gemini):
            results = self.analyze()
        self.assertEqual(self.calls, ["openrouter", "gemini"])
        self.assertTrue(all(v["analysis_ok"] for v in results.values()))

    def test_research_director_falls_back_when_openai_disabled(self):
        os.environ["OPENAI_API_ENABLED"] = "false"
        c = main.db(); c.execute("DELETE FROM research_reports"); c.commit(); c.close()
        report = {"executive_summary": "s", "system_health": "ok", "observations": [], "opportunities": [],
                  "recommended_next_experiment": "n", "self_improvement_proposals": [], "approval_required": [], "limitations": []}

        async def openrouter(*a, **k):
            self.calls.append("openrouter")
            return json.dumps(report), report, "r"
        with patch.object(main, "_call_openrouter_json", openrouter):
            result = asyncio.run(main.run_research_director())
        self.assertTrue(result["ran"], result)
        self.assertEqual(result["provider"], "openrouter")
        c = main.db(); c.execute("DELETE FROM research_reports"); c.commit(); c.close()


if __name__ == "__main__":
    unittest.main()
