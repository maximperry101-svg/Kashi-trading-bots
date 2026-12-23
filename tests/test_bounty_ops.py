import asyncio
import sqlite3
from datetime import datetime, timedelta, timezone

import httpx
import pytest

import bounty_ops


@pytest.fixture
def bid_db(tmp_path, monkeypatch):
    monkeypatch.setattr(bounty_ops, "DB", str(tmp_path / "bounties.db"))
    monkeypatch.setattr(bounty_ops, "AUTO_BID_ENABLED", True)


def candidate(number):
    return {
        "_id": str(number), "version": 1, "title": "Draft one email",
        "description": "Draft one email for a product.", "verification": "One concise email.",
        "status": "open", "flow": "bid", "currency": "usd", "budget_cents": 1000,
    }


def attempts():
    conn = bounty_ops._db()
    try:
        return [dict(row) for row in conn.execute("SELECT * FROM bounty_bid_attempts ORDER BY id")]
    finally:
        conn.close()


def test_failed_posts_count_toward_scan_and_hourly_limits(bid_db):
    posts = []

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json={"bounty": candidate(request.url.path.split("/")[-1])})
        posts.append(request.url.path)
        return httpx.Response(500, json={"error": {"message": "failed"}})

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            for start in range(0, 9, 3):
                await bounty_ops._place_screened_bids(client, "test", [candidate(i) for i in range(start, start + 3)])
                assert bounty_ops.state["bid_scan"]["attempted"] == 2
            await bounty_ops._place_screened_bids(client, "test", [candidate(99)])
            assert bounty_ops.state["bid_scan"]["attempted"] == 0
            assert bounty_ops.state["bid_scan"]["halt_reason"] == "Hourly bid safety limit reached."

    asyncio.run(run())
    assert len(posts) == 6
    assert [row["status"] for row in attempts()] == ["error"] * 6


def test_retries_preserve_previous_attempt_and_respect_cooldown(bid_db):
    old_time = (datetime.now(timezone.utc) - timedelta(minutes=11)).isoformat()
    conn = bounty_ops._db()
    conn.execute(
        "INSERT INTO bounty_bid_attempts (bounty_id,status,attempted_at) VALUES (?,?,?)",
        ("1", "error", old_time),
    )
    conn.commit()
    conn.close()

    def handler(request):
        if request.method == "GET":
            return httpx.Response(200, json={"bounty": candidate(1)})
        return httpx.Response(500, json={"error": {"message": "failed"}})

    async def run():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await bounty_ops._place_screened_bids(client, "test", [candidate(1)])
            await bounty_ops._place_screened_bids(client, "test", [candidate(1)])
            assert bounty_ops.state["bid_scan"]["attempted"] == 0

    asyncio.run(run())
    rows = attempts()
    assert len(rows) == 2
    assert rows[0]["attempted_at"] == old_time
    assert rows[1]["status"] == "error"


@pytest.mark.parametrize(("hourly_limit", "second_id"), [(1, 2), (6, 1)])
def test_concurrent_scans_reserve_bounty_and_hourly_quota(bid_db, monkeypatch, hourly_limit, second_id):
    monkeypatch.setattr(bounty_ops, "MAX_AUTO_BIDS_PER_HOUR", hourly_limit)

    async def run():
        started = asyncio.Event()
        release = asyncio.Event()
        posts = []

        async def handler(request):
            if request.method == "GET":
                return httpx.Response(200, json={"bounty": candidate(request.url.path.split("/")[-1])})
            posts.append(request.url.path)
            started.set()
            await release.wait()
            return httpx.Response(200, json={"bid": {"id": "bid-1", "status": "active"}})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            first = asyncio.create_task(bounty_ops._place_screened_bids(client, "test", [candidate(1)]))
            await started.wait()
            assert attempts()[0]["status"] == "pending"
            await bounty_ops._place_screened_bids(client, "test", [candidate(second_id)])
            release.set()
            await first
        assert len(posts) == 1

    asyncio.run(run())
    assert len(attempts()) == 1
    assert attempts()[0]["status"] == "active"


def test_detail_failure_does_not_consume_bid_quota(bid_db):
    async def run():
        def handler(request):
            return httpx.Response(500, json={"error": {"message": "failed"}})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            await bounty_ops._place_screened_bids(client, "test", [candidate(1)])
            assert bounty_ops.state["bid_scan"]["attempted"] == 0

    asyncio.run(run())
    assert attempts() == []


def test_legacy_attempts_are_migrated(bid_db):
    conn = sqlite3.connect(bounty_ops.DB)
    conn.execute("""CREATE TABLE bounty_bid_attempts (
        bounty_id TEXT PRIMARY KEY, bounty_version INTEGER, title TEXT,
        payout_cents INTEGER, estimated_minutes INTEGER, status TEXT,
        bid_id TEXT, note TEXT, attempted_at TEXT, error TEXT)""")
    conn.execute("INSERT INTO bounty_bid_attempts (bounty_id,status,attempted_at) VALUES ('1','active','old')")
    conn.commit()
    conn.close()
    rows = attempts()
    assert len(rows) == 1
    assert rows[0]["bounty_id"] == "1"
    assert rows[0]["status"] == "active"
