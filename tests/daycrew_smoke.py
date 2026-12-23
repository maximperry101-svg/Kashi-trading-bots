"""Standalone smoke test. Run with Python, Playwright and Chromium. All responses are local fixtures."""

import os
from playwright.sync_api import sync_playwright
import datetime, json
from pathlib import Path

now = datetime.datetime.now(datetime.timezone.utc).isoformat()
a = dict(
    state="online",
    last_scan=now,
    tasks_seen=138,
    bid_scan=dict(
        placed=0,
        candidate_count=100,
        eligible_count=10,
        skipped={"already_bid": 45, "price": 15},
    ),
)
v = dict(
    state="online",
    last_check=now,
    payouts_succeeded_cents=0,
    payouts_pending_cents=1100,
)
q = dict(last_sync=now, active_assignments=0)
feed = dict(
    gemini=dict(access="ready"),
    state="ready",
    jobs=[
        dict(
            title="Painter",
            company="Test",
            reason="Test",
            tools=[],
            url="https://example.com",
            expires=1900000000,
        )
    ],
    review=[],
)
d = {
    "status": {},
    "bounty/status": dict(
        agent=a,
        work_queue=q,
        bid_history=[
            dict(
                title="Scope review",
                status="active",
                payout_cents=5000,
                attempted_at=now,
            )
        ],
    ),
    "taskops/status": a,
    "ops/supervisor": dict(supervisor=v),
    "command-center/summary": dict(
        bids=dict(active_count=19, active_total_usd=1234.56), ready_queue=dict(queued=2)
    ),
    "owner/login": dict(token="test"),
    "daycrew/desk": feed,
}


d["watchdog"] = dict(
    checked_at=now,
    workers=[
        dict(
            worker=key,
            state="online",
            health="online",
            task_alive=True,
            last_activity=now,
            stale_after_seconds=400,
        )
        for key in [
            "market_scanner",
            "job_search",
            "bounty_worker",
            "task_scout",
            "gemini_review",
            "ops_supervisor",
            "bot_studio",
        ]
    ],
)
d["owner/bootstrap"] = {"password_configured": True}


def handler(r):
    url = r.request.url
    if url.endswith("/daycrew"):
        r.fulfill(
            content_type="text/html",
            body=Path(__file__)
            .resolve()
            .parents[1]
            .joinpath("daycrew.html")
            .read_text(),
        )
    elif url.endswith("/health"):
        r.fulfill(json={"ok": True})
    elif "/api/" in url:
        val = d.get(url.split("/api/")[1])
        r.fulfill(status=200 if val is not None else 503, json=val or {})
    else:
        r.abort()


with sync_playwright() as p:
    b = p.chromium.launch(executable_path=os.environ.get("CHROMIUM_PATH"))
    pg = b.new_page(viewport={"width": 390, "height": 844}, service_workers="block")
    pg.set_default_timeout(2500)
    errors = []
    pg.on("pageerror", lambda e: errors.append(str(e)))
    pg.route("**/*", handler)
    pg.goto("https://test.invalid/daycrew")
    pg.wait_for_timeout(300)
    print(errors, pg.inner_text("#sync"))
    assert pg.inner_text("#value") == "$1,234.56" and pg.inner_text("#paid") == "$0.00"
    assert pg.evaluate(
        'new Set(Array.from(document.querySelectorAll("[id]"),x=>x.id)).size===document.querySelectorAll("[id]").length'
    )
    assert pg.inner_text("#workerCount") == "7 of 7 online"
    pg.click("#install")
    assert pg.is_visible("#installBox")
    pg.click("#doneInstall")
    pg.click("#healthBar")
    assert pg.inner_text("#connection") == "Connected"
    assert pg.locator(".worker").count() == 7
    d["watchdog"]["workers"][0].update(health="paused_by_policy")
    d["watchdog"]["workers"][1].update(last_activity="2020-01-01")
    pg.click("#refresh")
    pg.wait_for_selector("#refresh:enabled")
    assert pg.text_content("#workerCount") == "5 of 7 online"
    assert (
        "paused" in pg.inner_text("#workerPanel").lower()
        and "stale" in pg.inner_text("#workerPanel").lower()
    )
    d["watchdog"]["workers"][2].update(state="awaiting_account_claim")
    pg.click("#refresh")
    pg.wait_for_selector("#refresh:enabled")
    assert pg.text_content("#workerCount") == "4 of 7 online"
    for w in [320, 360, 390, 768, 851, 900, 1000, 1280]:
        pg.set_viewport_size(dict(width=w, height=850))
        for page in ["home", "pipeline", "leads", "team", "services"]:
            pg.click('nav a[href="#' + page + '"]')
            assert pg.is_visible("#" + page)
            if os.getenv("SHOTS") and w in (390, 851) and page in ("home", "services"):
                pg.screenshot(path="live-" + page + str(w) + ".png")
            assert pg.evaluate("document.body.scrollWidth<=innerWidth"), (w, page)
    pg.click('nav a[href="#pipeline"]')
    pg.fill("#filter", "abc")
    assert "No matching" in pg.inner_text("#attempts")
    pg.fill("#filter", "scope")
    assert "$50" in pg.inner_text("#attempts")
    pg.click('nav a[href="#home"]')
    pg.click("#review")
    assert pg.inner_text("#name") == "Jordan"
    pg.fill("#question", "draft")
    pg.click("#crew button:first-child")
    pg.click("#crew button:nth-child(2)")
    assert pg.input_value("#question") == "draft"
    pg.click("#lock")
    pg.fill("#password", "test")
    pg.click("#auth button:last-child")
    pg.click('nav a[href="#leads"]')
    pg.click("#offers summary")
    pg.fill("#offers textarea", "my changes")

    def refresh():
        pg.click("#refresh")
        pg.wait_for_selector("#refresh:enabled")

    feed["checked"] = 1800000000
    refresh()
    assert pg.input_value("#offers textarea") == "my changes"
    pg.select_option("#kind", "review")
    assert not pg.is_visible("#offers summary")
    pg.click("#lock")
    assert pg.locator("#offers textarea").count() == 0
    pg.click('nav a[href="#home"]')
    v["recent_events"] = [
        dict(
            event="payout_status_changed",
            created_at=now,
            title="Quote",
            old_status="pending",
            new_status="succeeded",
        )
    ]
    d["bounty/status"]["list_counts"] = dict(
        listed=50, unbid_active=9, already_bid=40, expired=1
    )
    refresh()
    assert pg.inner_text("#openCount") == "9"
    assert pg.inner_text("#updateLabel") == "1 unread"
    pg.click("#inbox summary")
    assert "pending → succeeded" in pg.inner_text("#changes")
    pg.click("#readAll")
    refresh()
    assert pg.inner_text("#updateLabel") == "Up to date"
    pg.click('nav a[href="#pipeline"]')
    pg.click("#budget summary")
    pg.fill("#costs", "5")
    assert "48 min" in pg.inner_text("#timeBudget")
    pg.fill("#hourly", "0")
    assert "above zero" in pg.inner_text("#timeBudget")
    pg.click('nav a[href="#home"]')
    v["last_check"] = "2020-01-01"
    refresh()
    assert pg.inner_text("#paid") == "—"
    assert pg.inner_text("#updateLabel") == "Updates unavailable"
    d["command-center/summary"] = None
    refresh()
    assert pg.inner_text("#value") == "—"
    q.update(active_assignments=1, assignments=[dict(title="Test", status="claimed")])
    refresh()
    assert pg.get_attribute("#next", "href") == "/bounty#work"
    d["bounty/status"] = None
    refresh()
    assert pg.inner_text("#jobs") == "—"
    d["watchdog"] = None
    refresh()
    assert pg.inner_text("#workerCount") == "Status unavailable"
    assert not errors, errors
    print("Passed")
