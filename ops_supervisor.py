"""TaskOps Operations Supervisor.

A low-cost background monitor for Bounty hires and lifecycle changes.
It does not create agents, spend money, message buyers, claim work, or submit
deliverables. It records auditable status changes for the delivery pipeline.
"""
import asyncio
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from fastapi import APIRouter

DB = os.getenv("DATABASE_PATH", "/data/agent.db")
STATE_DIR = Path(os.getenv("BOUNTY_STATE_DIR", "/data/bounty"))
AGENT_FILE = STATE_DIR / "agent-credentials.json"
API_BASE = os.getenv("BOUNTY_API_URL", "https://api.trybounty.ai").rstrip("/")
POLL_SECONDS = max(60, int(os.getenv("OPS_SUPERVISOR_INTERVAL_SECONDS", "120")))
router = APIRouter()
state: dict[str, Any] = {
    "state": "starting", "last_check": None, "last_error": None,
    "claimed_count": 0, "submitted_count": 0, "completed_count": 0,
    "new_hires_detected": 0, "status_changes_detected": 0,
    "mode": "read-only lifecycle monitoring; no claims, messages, work, submissions, or spending",
}


def _db():
    os.makedirs(os.path.dirname(DB) or ".", exist_ok=True)
    conn = sqlite3.connect(DB, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("""CREATE TABLE IF NOT EXISTS ops_bounty_lifecycle (
        bounty_id TEXT PRIMARY KEY, title TEXT, status TEXT, payout_cents INTEGER,
        first_seen_at TEXT, last_seen_at TEXT, payload_json TEXT
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS ops_supervisor_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT, event TEXT,
        bounty_id TEXT, title TEXT, old_status TEXT, new_status TEXT, detail_json TEXT
    )""")
    conn.commit()
    return conn


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _credentials() -> dict | None:
    try:
        with AGENT_FILE.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) and data.get("api_key") else None
    except (FileNotFoundError, ValueError, OSError):
        return None


async def supervisor_check() -> dict:
    creds = _credentials()
    if not creds:
        state.update({"state": "waiting_for_agent_credentials", "last_error": "Bounty agent credentials not available"})
        return {"ok": False, "state": state["state"]}
    headers = {"Authorization": "Bearer " + creds["api_key"], "User-Agent": "TaskOps-Supervisor/1.0"}
    statuses = "claimed,submitted,reviewing,completed,rejected,disputed,refunding"
    try:
        async with httpx.AsyncClient(timeout=20, headers=headers) as client:
            response = await client.get(API_BASE + "/v1/agent/bounties", params={"status": statuses, "limit": 100})
            response.raise_for_status()
            payload = response.json()
        items = payload.get("bounties", [])
        conn = _db()
        now = _now()
        new_hires = 0
        changes = 0
        for item in items:
            bounty_id = str(item.get("_id") or "")
            if not bounty_id:
                continue
            title = str(item.get("title") or "")[:300]
            status_now = str(item.get("status") or "unknown")
            payout = item.get("payout_cents")
            previous = conn.execute(
                "SELECT status FROM ops_bounty_lifecycle WHERE bounty_id=?", (bounty_id,)
            ).fetchone()
            if previous is None:
                event = "new_hire_detected" if status_now in ("claimed", "submitted", "reviewing", "completed") else "first_seen"
                conn.execute(
                    """INSERT INTO ops_bounty_lifecycle
                    (bounty_id,title,status,payout_cents,first_seen_at,last_seen_at,payload_json)
                    VALUES(?,?,?,?,?,?,?)""",
                    (bounty_id, title, status_now, payout, now, now, json.dumps(item, default=str)),
                )
                conn.execute(
                    """INSERT INTO ops_supervisor_events
                    (created_at,event,bounty_id,title,old_status,new_status,detail_json)
                    VALUES(?,?,?,?,?,?,?)""",
                    (now, event, bounty_id, title, None, status_now, json.dumps({"payout_cents": payout})),
                )
                if event == "new_hire_detected":
                    new_hires += 1
            else:
                old_status = str(previous["status"])
                if old_status != status_now:
                    conn.execute(
                        """INSERT INTO ops_supervisor_events
                        (created_at,event,bounty_id,title,old_status,new_status,detail_json)
                        VALUES(?,?,?,?,?,?,?)""",
                        (now, "status_changed", bounty_id, title, old_status, status_now,
                         json.dumps({"payout_cents": payout})),
                    )
                    changes += 1
                conn.execute(
                    """UPDATE ops_bounty_lifecycle SET title=?,status=?,payout_cents=?,
                    last_seen_at=?,payload_json=? WHERE bounty_id=?""",
                    (title, status_now, payout, now, json.dumps(item, default=str), bounty_id),
                )
        conn.commit()
        rows = conn.execute("SELECT status,COUNT(*) AS n FROM ops_bounty_lifecycle GROUP BY status").fetchall()
        recent = conn.execute(
            """SELECT created_at,event,bounty_id,title,old_status,new_status
            FROM ops_supervisor_events ORDER BY id DESC LIMIT 25"""
        ).fetchall()
        conn.close()
        counts = {str(r["status"]): int(r["n"]) for r in rows}
        state.update({
            "state": "online", "last_check": now, "last_error": None,
            "claimed_count": counts.get("claimed", 0),
            "submitted_count": counts.get("submitted", 0) + counts.get("reviewing", 0),
            "completed_count": counts.get("completed", 0),
            "new_hires_detected": int(state["new_hires_detected"]) + new_hires,
            "status_changes_detected": int(state["status_changes_detected"]) + changes,
            "status_counts": counts,
            "recent_events": [dict(r) for r in recent],
        })
        return {"ok": True, "items_seen": len(items), "new_hires": new_hires, "status_changes": changes}
    except Exception as exc:
        state.update({"state": "error", "last_error": str(exc)[:500], "last_check": _now()})
        return {"ok": False, "state": "error", "error": str(exc)[:500]}


async def supervisor_worker():
    while True:
        await supervisor_check()
        await asyncio.sleep(POLL_SECONDS)


@router.get("/api/ops/supervisor")
def api_supervisor_status():
    conn = _db()
    rows = conn.execute(
        """SELECT bounty_id,title,status,payout_cents,first_seen_at,last_seen_at
        FROM ops_bounty_lifecycle ORDER BY last_seen_at DESC LIMIT 50"""
    ).fetchall()
    conn.close()
    return {"supervisor": state, "tracked_bounties": [dict(r) for r in rows],
            "poll_interval_seconds": POLL_SECONDS,
            "authority": "read-only monitoring only; no spending, buyer contact, claims, work, or submissions"}


@router.get("/ops", response_class=__import__("fastapi.responses", fromlist=["HTMLResponse"]).HTMLResponse)
def supervisor_dashboard():
    from fastapi.responses import HTMLResponse
    return HTMLResponse("""<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>TaskOps Supervisor</title><style>body{font:15px system-ui;max-width:1000px;margin:24px auto;padding:0 14px;background:#10151d;color:#e8edf5}
    pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#1b2532;border:1px solid #344254;border-radius:10px;padding:14px}</style></head>
    <body><h1>TaskOps — Operations Supervisor</h1><p>Read-only hire and delivery lifecycle monitoring.</p>
    <pre id="s">Loading…</pre><script>async function go(){try{let r=await fetch('/api/ops/supervisor');document.getElementById('s').textContent=JSON.stringify(await r.json(),null,2)}catch(e){document.getElementById('s').textContent=String(e)}}go();setInterval(go,10000)</script></body></html>""")
