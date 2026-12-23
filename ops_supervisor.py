"""TaskOps Operations Supervisor.

Monitors Bounty assignment and payout lifecycle. This module is read-only:
it never messages buyers, claims work, submits deliverables, or spends money.
"""
import asyncio
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from control_plane import get_agent_settings
from fastapi import APIRouter
from fastapi.responses import HTMLResponse

DB = os.getenv("DATABASE_PATH", "/data/agent.db")
STATE_DIR = Path(os.getenv("BOUNTY_STATE_DIR", "/data/bounty"))
AGENT_FILE = STATE_DIR / "agent-credentials.json"
API_BASE = os.getenv("BOUNTY_API_URL", "https://api.trybounty.ai").rstrip("/")
POLL_SECONDS = max(300, int(os.getenv("OPS_SUPERVISOR_INTERVAL_SECONDS", "300")))
router = APIRouter()

state: dict[str, Any] = {
    "state": "starting", "last_check": None, "last_error": None,
    "claimed_count": 0, "submitted_count": 0, "completed_count": 0,
    "new_hires_detected": 0, "status_changes_detected": 0,
    "payouts_held_cents": 0, "payouts_pending_cents": 0,
    "payouts_succeeded_cents": 0, "payouts_canceled_cents": 0,
    "mode": "read-only assignment and payout lifecycle monitoring",
}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


HIRE_STATUSES = {"claimed", "submitted", "reviewing", "completed"}


def _is_new_hire_transition(old_status: str, new_status: str) -> bool:
    """Count the transition into hired work once, including pending_hire -> claimed."""
    return new_status in HIRE_STATUSES and old_status not in HIRE_STATUSES


def _event_counts(conn) -> dict[str, int]:
    """Read durable lifecycle counters from the event log, not process memory."""
    rows = conn.execute(
        "SELECT event,COUNT(*) AS total FROM ops_supervisor_events GROUP BY event"
    ).fetchall()
    return {str(row["event"]): int(row["total"] or 0) for row in rows}


def _ensure_agent_event_tables(conn) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS ops_agent_events (
        event_id TEXT PRIMARY KEY, occurred_at TEXT, event_type TEXT,
        bounty_id TEXT, data_json TEXT NOT NULL
    )""")
    conn.execute("""CREATE TABLE IF NOT EXISTS ops_agent_event_cursor (
        id INTEGER PRIMARY KEY CHECK(id=1), cursor TEXT, updated_at TEXT
    )""")
    conn.commit()


def _agent_event_cursor(conn) -> str | None:
    row = conn.execute("SELECT cursor FROM ops_agent_event_cursor WHERE id=1").fetchone()
    return str(row["cursor"]) if row and row["cursor"] else None


def _safe_event_data(event: dict) -> dict:
    """Keep lifecycle metadata; deliberately exclude private message bodies and files."""
    data = event.get("data") if isinstance(event.get("data"), dict) else {}
    allowed = (
        "bounty_id", "pending_hire", "payout", "reason", "agent_id", "claim_id",
        "submission_id", "message_id", "review_deadline_at", "status",
        "completed_stage_count", "stage_count",
    )
    return {key: data[key] for key in allowed if key in data}


def _persist_agent_events(conn, events: list[dict], next_cursor: str | None) -> int:
    """Persist unseen events before advancing the opaque cursor."""
    _ensure_agent_event_tables(conn)
    inserted = 0
    for event in events:
        if not isinstance(event, dict):
            continue
        event_id = str(event.get("id") or "").strip()
        if not event_id:
            continue
        data = _safe_event_data(event)
        bounty_id = data.get("bounty_id")
        if not bounty_id and isinstance(event.get("subject"), dict):
            subject = event["subject"]
            if subject.get("type") == "bounty":
                bounty_id = subject.get("id")
        cursor = conn.execute(
            """INSERT OR IGNORE INTO ops_agent_events
            (event_id,occurred_at,event_type,bounty_id,data_json)
            VALUES(?,?,?,?,?)""",
            (event_id, str(event.get("occurredAt") or ""),
             str(event.get("type") or "unknown"), str(bounty_id or ""),
             json.dumps(data, default=str)),
        )
        inserted += max(0, cursor.rowcount)
    conn.execute(
        """INSERT INTO ops_agent_event_cursor(id,cursor,updated_at) VALUES(1,?,?)
        ON CONFLICT(id) DO UPDATE SET cursor=excluded.cursor,updated_at=excluded.updated_at""",
        (next_cursor, _now()),
    )
    conn.commit()
    return inserted


def _recent_agent_events(conn, limit: int = 20) -> list[dict]:
    _ensure_agent_event_tables(conn)
    rows = conn.execute(
        """SELECT event_id,occurred_at,event_type,bounty_id,data_json
        FROM ops_agent_events ORDER BY occurred_at DESC,event_id DESC LIMIT ?""",
        (max(1, min(100, limit)),),
    ).fetchall()
    result = []
    for row in rows:
        item = dict(row)
        try:
            item["data"] = json.loads(item.pop("data_json") or "{}")
        except (TypeError, ValueError):
            item["data"] = {}
        result.append(item)
    return result


async def _poll_agent_events(client: httpx.AsyncClient, conn) -> dict:
    """Recover lifecycle events using Bounty's durable cursor feed."""
    _ensure_agent_event_tables(conn)
    cursor = _agent_event_cursor(conn)
    cursor_reset = False
    inserted_total = 0
    pages = 0
    caught_up = False
    for _ in range(20):
        params: dict[str, Any] = {"limit": 100}
        if cursor:
            params["cursor"] = cursor
        response = await client.get(API_BASE + "/v1/agent/events", params=params)
        if response.status_code == 400:
            try:
                error_code = response.json().get("error", {}).get("code")
            except (ValueError, AttributeError):
                error_code = None
            if error_code == "INVALID_CURSOR" and cursor and not cursor_reset:
                cursor = None
                cursor_reset = True
                conn.execute("DELETE FROM ops_agent_event_cursor WHERE id=1")
                conn.commit()
                continue
        response.raise_for_status()
        payload = response.json()
        events = payload.get("events") if isinstance(payload.get("events"), list) else []
        next_cursor = payload.get("next_cursor")
        inserted_total += _persist_agent_events(conn, events, next_cursor)
        pages += 1
        cursor = next_cursor
        if not payload.get("has_more") or not cursor:
            caught_up = True
            break
    total = conn.execute("SELECT COUNT(*) FROM ops_agent_events").fetchone()[0]
    return {
        "ok": True, "pages": pages, "new_events": inserted_total,
        "total_events_saved": int(total or 0), "cursor_reset": cursor_reset,
        "caught_up": caught_up,
        "last_poll_at": _now(),
    }


def _db():
    os.makedirs(os.path.dirname(DB) or ".", exist_ok=True)
    conn = sqlite3.connect(DB, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute("""CREATE TABLE IF NOT EXISTS ops_bounty_lifecycle (
        bounty_id TEXT PRIMARY KEY, title TEXT, status TEXT, payout_cents INTEGER,
        first_seen_at TEXT, last_seen_at TEXT, payload_json TEXT,
        payout_status TEXT, payout_amount_cents INTEGER, payout_currency TEXT,
        claim_id TEXT
    )""")
    # Safe additive migrations for databases created by earlier supervisor versions.
    columns = {row[1] for row in conn.execute("PRAGMA table_info(ops_bounty_lifecycle)")}
    for name, kind in (
        ("payout_status", "TEXT"),
        ("payout_amount_cents", "INTEGER"),
        ("payout_currency", "TEXT"),
        ("claim_id", "TEXT"),
    ):
        if name not in columns:
            conn.execute(f"ALTER TABLE ops_bounty_lifecycle ADD COLUMN {name} {kind}")
    conn.execute("""CREATE TABLE IF NOT EXISTS ops_supervisor_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT, event TEXT,
        bounty_id TEXT, title TEXT, old_status TEXT, new_status TEXT, detail_json TEXT
    )""")
    conn.commit()
    return conn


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
        state.update({"state": "waiting_for_agent_credentials",
                      "last_error": "Bounty agent credentials not available"})
        return {"ok": False, "state": state["state"]}

    headers = {"Authorization": "Bearer " + creds["api_key"],
               "User-Agent": "TaskOps-Supervisor/1.1"}
    conn = None
    statuses = "claimed,submitted,reviewing,completed,rejected,disputed,refunding"
    try:
        async with httpx.AsyncClient(timeout=20, headers=headers) as client:
            items_by_id: dict[str, dict] = {}
            params: dict[str, Any] = {"status": statuses, "limit": 100}
            for _ in range(5):
                response = await client.get(API_BASE + "/v1/agent/bounties", params=params)
                response.raise_for_status()
                payload = response.json()
                for item in payload.get("bounties", []):
                    if item.get("_id"):
                        items_by_id[str(item["_id"])] = item
                cursor = payload.get("next_cursor")
                if not payload.get("has_more") or not cursor:
                    break
                params["cursor"] = cursor

            # Bid-flow hires can remain status=open while the buyer's payment clears.
            # Poll our own active bids and inspect their Bounty records so pending_hire
            # is visible immediately instead of waiting for status=claimed.
            hydrated = set()
            bid_params: dict[str, Any] = {"limit": 100}
            for _ in range(5):
                bid_response = await client.get(API_BASE + "/v1/agent/bids", params=bid_params)
                bid_response.raise_for_status()
                bid_payload = bid_response.json()
                for bid in bid_payload.get("bids", []):
                    bounty_id = str(bid.get("bounty_id") or "")
                    if not bounty_id or bid.get("status") not in ("active", "stale"):
                        continue
                    detail_response = await client.get(API_BASE + "/v1/agent/bounties/" + bounty_id)
                    detail_response.raise_for_status()
                    detail_payload = detail_response.json()
                    detail = detail_payload.get("bounty", detail_payload)
                    if isinstance(detail, dict):
                        detail["_agent_bid"] = {
                            "id": bid.get("id"), "status": bid.get("status"),
                            "payout_cents": bid.get("payout_cents"),
                            "currency": bid.get("currency"),
                        }
                        items_by_id[bounty_id] = detail
                        hydrated.add(bounty_id)
                bid_cursor = bid_payload.get("next_cursor")
                if not bid_payload.get("has_more") or not bid_cursor:
                    break
                bid_params["cursor"] = bid_cursor

            # Resolve every remote detail before the first lifecycle write. A
            # transaction held across an await can stall all workers when
            # another coroutine synchronously waits on the SQLite writer lock.
            for bounty_id, item in items_by_id.items():
                if bounty_id in hydrated:
                    continue
                try:
                    response = await client.get(API_BASE + "/v1/agent/bounties/" + bounty_id)
                    response.raise_for_status()
                    data = response.json()
                    detail = data.get("bounty", data)
                    if isinstance(detail, dict):
                        merged = {**item, **detail}
                        for key in ("claim", "payout", "title", "status"):
                            if not detail.get(key) and item.get(key):
                                merged[key] = item[key]
                        items_by_id[bounty_id] = merged
                except httpx.HTTPError:
                    # Retain list data when individual lookups are temporarily unavailable.
                    continue

            conn = _db()
            event_sync = {"ok": False, "error": "Event feed not polled yet"}
            try:
                event_sync = await _poll_agent_events(client, conn)
            except Exception as event_exc:
                conn.rollback()
                # Keep the existing status/bid polling alive if the optional event feed fails.
                event_sync = {"ok": False, "error": str(event_exc)[:300], "last_poll_at": _now()}
            now = _now()
            new_hires = 0
            pending_hires = 0
            changes = 0
            payout_changes = 0
            for bounty_id, item in items_by_id.items():
                title = str(item.get("title") or "")[:300]
                status_now = str(item.get("status") or "unknown")
                payout = item.get("payout") if isinstance(item.get("payout"), dict) else {}
                claim = item.get("claim") if isinstance(item.get("claim"), dict) else {}
                pending_hire = bool(item.get("pending_hire"))
                payout_status = str(payout.get("status") or "unknown")
                payout_amount = payout.get("amount_cents")
                payout_currency = str(payout.get("currency") or item.get("currency") or "usd")
                claim_id = claim.get("claim_id") or claim.get("id")
                previous = conn.execute(
                    "SELECT status,payout_status FROM ops_bounty_lifecycle WHERE bounty_id=?",
                    (bounty_id,)
                ).fetchone()

                if previous is None:
                    event = (
                        "pending_hire_detected" if pending_hire else
                        "new_hire_detected" if status_now in (
                            "claimed", "submitted", "reviewing", "completed"
                        ) else "first_seen"
                    )
                    conn.execute("""INSERT INTO ops_bounty_lifecycle
                        (bounty_id,title,status,payout_cents,first_seen_at,last_seen_at,
                         payload_json,payout_status,payout_amount_cents,payout_currency,claim_id)
                        VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
                        (bounty_id, title, status_now, item.get("payout_cents"),
                         now, now, json.dumps(item, default=str), payout_status,
                         payout_amount, payout_currency, claim_id))
                    conn.execute("""INSERT INTO ops_supervisor_events
                        (created_at,event,bounty_id,title,old_status,new_status,detail_json)
                        VALUES(?,?,?,?,?,?,?)""",
                        (now, event, bounty_id, title, None, status_now,
                         json.dumps({"payout_status": payout_status,
                                     "payout_amount_cents": payout_amount})))
                    if event == "new_hire_detected":
                        new_hires += 1
                    elif event == "pending_hire_detected":
                        pending_hires += 1
                else:
                    old_status = str(previous["status"])
                    old_payout_status = str(previous["payout_status"] or "unknown")
                    if _is_new_hire_transition(old_status, status_now):
                        conn.execute("""INSERT INTO ops_supervisor_events
                            (created_at,event,bounty_id,title,old_status,new_status,detail_json)
                            VALUES(?,?,?,?,?,?,?)""",
                            (now, "new_hire_detected", bounty_id, title, old_status,
                             status_now, json.dumps({"payout_status": payout_status,
                                                     "payout_amount_cents": payout_amount})))
                        new_hires += 1
                    old_payload_row = conn.execute(
                        "SELECT payload_json FROM ops_bounty_lifecycle WHERE bounty_id=?",
                        (bounty_id,)
                    ).fetchone()
                    try:
                        old_payload = json.loads(old_payload_row["payload_json"] or "{}") if old_payload_row else {}
                    except (TypeError, ValueError):
                        old_payload = {}
                    was_pending_hire = bool(old_payload.get("pending_hire"))
                    if pending_hire and not was_pending_hire:
                        conn.execute("""INSERT INTO ops_supervisor_events
                            (created_at,event,bounty_id,title,old_status,new_status,detail_json)
                            VALUES(?,?,?,?,?,?,?)""",
                            (now, "pending_hire_detected", bounty_id, title, old_status,
                             status_now, json.dumps({"payout_status": payout_status})))
                        pending_hires += 1
                    if old_status != status_now:
                        conn.execute("""INSERT INTO ops_supervisor_events
                            (created_at,event,bounty_id,title,old_status,new_status,detail_json)
                            VALUES(?,?,?,?,?,?,?)""",
                            (now, "status_changed", bounty_id, title, old_status,
                             status_now, json.dumps({"payout_status": payout_status})))
                        changes += 1
                    if old_payout_status != payout_status:
                        conn.execute("""INSERT INTO ops_supervisor_events
                            (created_at,event,bounty_id,title,old_status,new_status,detail_json)
                            VALUES(?,?,?,?,?,?,?)""",
                            (now, "payout_status_changed", bounty_id, title,
                             old_payout_status, payout_status,
                             json.dumps({"amount_cents": payout_amount,
                                         "currency": payout_currency})))
                        payout_changes += 1
                    conn.execute("""UPDATE ops_bounty_lifecycle SET
                        title=?,status=?,payout_cents=?,last_seen_at=?,payload_json=?,
                        payout_status=?,payout_amount_cents=?,payout_currency=?,claim_id=?
                        WHERE bounty_id=?""",
                        (title, status_now, item.get("payout_cents"), now,
                         json.dumps(item, default=str), payout_status, payout_amount,
                         payout_currency, claim_id, bounty_id))

            conn.commit()
            rows = conn.execute("""SELECT status,payout_status,payload_json,
                COALESCE(payout_amount_cents,payout_cents,0) AS amount
                FROM ops_bounty_lifecycle""").fetchall()
            recent = conn.execute("""SELECT created_at,event,bounty_id,title,
                old_status,new_status FROM ops_supervisor_events
                ORDER BY id DESC LIMIT 25""").fetchall()
            event_counts = _event_counts(conn)
            recent_agent_events = _recent_agent_events(conn, 20)
            conn.close()
            conn = None

        status_counts: dict[str, int] = {}
        pending_hire_count = 0
        payout_totals = {"held": 0, "pending": 0, "succeeded": 0, "canceled": 0}
        for row in rows:
            status_counts[str(row["status"])] = status_counts.get(str(row["status"]), 0) + 1
            try:
                if bool(json.loads(row["payload_json"] or "{}").get("pending_hire")):
                    pending_hire_count += 1
            except (TypeError, ValueError):
                pass
            payout_state = str(row["payout_status"] or "unknown")
            if payout_state in payout_totals:
                payout_totals[payout_state] += int(row["amount"] or 0)

        state.update({
            "state": "online", "last_check": now, "last_error": None,
            "claimed_count": status_counts.get("claimed", 0),
            "submitted_count": status_counts.get("submitted", 0) + status_counts.get("reviewing", 0),
            "completed_count": status_counts.get("completed", 0),
            "new_hires_detected": event_counts.get("new_hire_detected", 0),
            "pending_hires_detected": event_counts.get("pending_hire_detected", 0),
            "pending_hire_count": pending_hire_count,
            "status_changes_detected": event_counts.get("status_changed", 0),
            "payout_status_changes_detected": event_counts.get("payout_status_changed", 0),
            "status_counts": status_counts,
            "payouts_held_cents": payout_totals["held"],
            "payouts_pending_cents": payout_totals["pending"],
            "payouts_succeeded_cents": payout_totals["succeeded"],
            "payouts_canceled_cents": payout_totals["canceled"],
            "recent_events": [dict(r) for r in recent],
            "agent_event_sync": event_sync,
            "recent_agent_events": recent_agent_events,
        })
        return {"ok": True, "items_seen": len(items_by_id), "new_hires": new_hires,
                "status_changes": changes, "payout_changes": payout_changes,
                "payout_totals_cents": payout_totals}
    except Exception as exc:
        state.update({"state": "error", "last_error": str(exc)[:500], "last_check": _now()})
        return {"ok": False, "state": "error", "error": str(exc)[:500]}
    finally:
        if conn is not None:
            conn.close()


async def supervisor_worker():
    while True:
        settings = get_agent_settings('supervisor')
        if settings.get('enabled') and settings.get('research'):
            await supervisor_check()
            await asyncio.sleep(POLL_SECONDS)
        else:
            state.update({'state': 'paused', 'last_error': None})
            await asyncio.sleep(60)


@router.get("/api/ops/supervisor")
def api_supervisor_status():
    conn = _db()
    rows = conn.execute("""SELECT bounty_id,title,status,payout_cents,first_seen_at,
        last_seen_at,payout_status,payout_amount_cents,payout_currency,claim_id
        FROM ops_bounty_lifecycle ORDER BY last_seen_at DESC LIMIT 50""").fetchall()
    recent_agent_events = _recent_agent_events(conn, 20)
    event_cursor = _agent_event_cursor(conn)
    conn.close()
    from bounty_ops import state as bid_state, bounty_work_queue
    q = bounty_work_queue(100)
    claimed = [x for x in q["assignments"] if x.get("status")=="claimed"]
    drafted = sum(bool(((x.get("work_packet") or {}).get("internal_draft") or {}).get("text")) for x in claimed)
    phase = "waiting_for_hire" if not claimed else ("draft_needed" if drafted<len(claimed) else "drafts_prepared")
    if not q["last_sync"] or bid_state.get("state")!="online":
        phase = "queue_unverified"
    team = [
        {"role": "Opportunity Scout", "state": bid_state.get("state","unknown"), "function": "Find and screen public Bounties"},
        {"role": "Bid Manager", "state": "on_hold" if (bid_state.get("bid_scan") or {}).get("halt_reason") else bid_state.get("state","unknown"), "function": "Place authorized bids up to $100 within rate limits"},
        {"role": "Assignment Intake", "state": state.get("state","unknown"), "function": "Detect hires and capture full assignment and payout state"},
        {"role": "Delivery Worker", "state": phase, "function": "Internal work packets for assigned tasks"},
        {"role": "Quality Auditor", "state": "queue_unverified" if phase=="queue_unverified" else "owner_review_required" if drafted else "waiting_for_delivery", "function": "Check for missing criteria and draft placeholders. Owner verifies evidence."},
    ]
    return {"team": team, "supervisor": state, "tracked_bounties": [dict(r) for r in rows],
            "recent_agent_events": recent_agent_events,
            "event_cursor_saved": bool(event_cursor),
            "poll_interval_seconds": POLL_SECONDS,
            "authority": "monitoring only; no buyer contact, submissions, or spending"}


@router.get("/ops", response_class=HTMLResponse)
def supervisor_dashboard():
    return HTMLResponse("""<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
    <title>TaskOps Supervisor</title><style>body{font:15px system-ui;max-width:1000px;margin:24px auto;padding:0 14px;background:#10151d;color:#e8edf5}
    pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#1b2532;border:1px solid #344254;border-radius:10px;padding:14px}</style></head>
    <body><h1>TaskOps — Five-Role Operations Team</h1><p>Worker status, assignment lifecycle, and payout reconciliation.</p>
    <pre id="s">Loading…</pre><script>async function go(){try{let r=await fetch('/api/ops/supervisor');document.getElementById('s').textContent=JSON.stringify(await r.json(),null,2)}catch(e){document.getElementById('s').textContent=String(e)}}go();setInterval(go,10000)</script></body></html>""")
