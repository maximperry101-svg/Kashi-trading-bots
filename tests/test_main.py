import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import main


def test_num_fails_closed_on_invalid_values():
    assert main.num("0.4200") == 0.42
    assert main.num(None, 0.0) == 0.0
    assert main.num("not-a-number", 0.0) == 0.0


def test_get_price_prefers_dollar_fields():
    market = {"yes_ask_dollars": "0.5700", "yes_ask": 57}
    assert main.get_price(market, "yes_ask_dollars", "yes_ask") == 0.57


def test_four_independent_trader_roles_exist():
    assert set(main.TEAM) == {"trader_fundamentals", "trader_rules", "trader_quant", "trader_contrarian"}
    assert len(set(main.TEAM.values())) == 4


def test_market_fetch_follows_cursor_and_deduplicates(monkeypatch):
    class FakeResponse:
        def __init__(self, payload):
            self.payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self.payload

    class FakeClient:
        def __init__(self, *args, **kwargs):
            self.calls = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def get(self, url, params):
            self.calls += 1
            if self.calls == 1:
                assert params["limit"] == 1000
                return FakeResponse({"markets": [{"ticker": "A"}, {"ticker": "B"}], "cursor": "next"})
            assert params["cursor"] == "next"
            return FakeResponse({"markets": [{"ticker": "B"}, {"ticker": "C"}], "cursor": ""})

    monkeypatch.setattr(main.httpx, "AsyncClient", FakeClient)
    markets = asyncio.run(main.fetch_markets())
    assert [m["ticker"] for m in markets] == ["A", "B", "C"]


def test_application_has_no_live_order_submission_code():
    source = Path(main.__file__).read_text()
    forbidden = ("create_order(", "place_order(", "/portfolio/orders")
    assert not any(token in source for token in forbidden)


@pytest.mark.parametrize("rates", [None, (0, 1), (-1, 1), (float("nan"), 1), (1, float("inf")), ("1", 2)])
def test_invalid_model_pricing_is_rejected(monkeypatch, rates):
    monkeypatch.setitem(main.MODEL_PRICING, "invalid", rates)
    with pytest.raises(ValueError):
        main.model_pricing("invalid")
    with pytest.raises(ValueError):
        main.model_pricing("unknown")


def test_unknown_model_prevents_both_paid_calls(monkeypatch, tmp_path):
    class NoCalls:
        async def create(self, **kwargs):
            pytest.fail("A paid call was made for an unknown model")

    monkeypatch.setattr(main, "DB", str(tmp_path / "test.db"))
    monkeypatch.setattr(main, "MODEL", "unknown")
    monkeypatch.setattr(main, "client", SimpleNamespace(responses=NoCalls()))
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    monkeypatch.setattr(main, "AsyncOpenAI", lambda **kwargs: pytest.fail("Client should not be created"))

    results = asyncio.run(main.analyst_team({}))
    assert all(not result["analysis_ok"] for result in results.values())
    director = asyncio.run(main.run_research_director())
    assert not director["ran"]
    assert "No valid API pricing" in director["reason"]


@pytest.mark.parametrize(("model", "rates", "expected"), [
    ("gpt-5-mini", (0.25, 2.00), 2.5),
    ("other-model", (0.75, 2.00), 3.5),
])
def test_both_call_paths_record_model_pricing_and_guard_budget(monkeypatch, tmp_path, model, rates, expected):
    class FakeResponses:
        def __init__(self):
            self.calls = []

        async def create(self, **kwargs):
            self.calls.append(kwargs["model"])
            if len(self.calls) == 1:
                body = {role: {"probability_yes": 0.5, "confidence": 0.5, "recommendation": "PASS"} for role in main.TEAM}
            else:
                body = {"opportunities": []}
            return SimpleNamespace(
                output_text=json.dumps(body),
                usage=SimpleNamespace(input_tokens=2000000, output_tokens=1000000),
            )

    responses = FakeResponses()
    fake_client = SimpleNamespace(responses=responses)
    monkeypatch.setattr(main, "DB", str(tmp_path / "test.db"))
    monkeypatch.setattr(main, "MODEL", model)
    if model != "gpt-5-mini":
        monkeypatch.setitem(main.MODEL_PRICING, model, rates)
    monkeypatch.setattr(main, "client", fake_client)
    monkeypatch.setenv("OPENAI_API_KEY", "test")
    monkeypatch.setattr(main, "AsyncOpenAI", lambda **kwargs: fake_client)

    assert all(result["analysis_ok"] for result in asyncio.run(main.analyst_team({})).values())
    director = asyncio.run(main.run_research_director())
    assert director["ran"]
    assert director["estimated_cost_usd"] == pytest.approx(expected)
    conn = main.db()
    rows = conn.execute("SELECT model,cost_usd FROM api_usage ORDER BY id").fetchall()
    report = conn.execute("SELECT estimated_cost_usd FROM research_reports").fetchone()
    conn.execute("DELETE FROM research_reports")
    conn.commit()
    conn.close()
    assert [(row["model"], row["cost_usd"]) for row in rows] == [(model, expected)] * 2
    assert report["estimated_cost_usd"] == pytest.approx(expected)
    assert asyncio.run(main.run_research_director())["reason"] == "API safety reserve reached"
    assert responses.calls == [model, model]
