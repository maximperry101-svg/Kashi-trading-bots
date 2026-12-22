import ast
from pathlib import Path

import main


def test_fixed_point_market_prices_are_parsed_as_dollars():
    market = {"yes_ask_dollars": "0.6350", "no_ask_dollars": "0.3750"}
    assert main.get_price(market, "yes_ask_dollars", "yes_ask") == 0.635
    assert main.get_price(market, "no_ask_dollars", "no_ask") == 0.375


def test_missing_or_invalid_numeric_fields_fail_closed():
    assert main.num(None, 0.0) == 0.0
    assert main.num("not-a-number", 0.0) == 0.0
    assert main.get_price({}, "yes_ask_dollars") == 0.0


def test_four_independent_trader_roles_exist():
    assert set(main.TEAM) == {"trader_fundamentals", "trader_rules", "trader_quant", "trader_contrarian"}
    assert len(set(main.TEAM.values())) == 4


def test_source_contains_no_kalshi_order_submission():
    source = Path(main.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr.lower() in {"post", "put", "delete"}:
                receiver = ast.unparse(node.func.value).lower()
                assert "kalshi" not in receiver, "Kalshi write request found; paper-only invariant violated"

def test_market_scan_uses_cursor_pagination_and_accepts_active_status():
    source = Path(main.__file__).read_text(encoding="utf-8")
    assert 'params["cursor"]=cursor' in source
    assert '("open","active")' in source
    assert 'range(5)' in source
