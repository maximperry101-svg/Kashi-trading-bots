import asyncio
from pathlib import Path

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


def test_openai_api_is_disabled_by_default(monkeypatch):
    monkeypatch.setenv("OPENAI_API_KEY", "present-but-not-used")
    monkeypatch.delenv("OPENAI_API_ENABLED", raising=False)
    assert main.openai_api_enabled() is False


def test_openai_api_requires_explicit_opt_in(monkeypatch):
    monkeypatch.setenv("OPENAI_API_ENABLED", "true")
    assert main.openai_api_enabled() is True
    monkeypatch.setenv("OPENAI_API_ENABLED", "false")
    assert main.openai_api_enabled() is False


def test_public_event_details_hide_exception_text():
    detail = main.public_event_detail(
        '{"error":"Traceback with private provider response","status":"failed"}'
    )
    assert detail == {"error": "Error details withheld", "status": "failed"}
