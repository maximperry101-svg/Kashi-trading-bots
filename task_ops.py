"""Read-only Taskmarket opportunity scout.

This module discovers public, escrow-funded tasks and ranks them for a future
agent worker. It deliberately does not create wallets, claim tasks, submit work,
or move funds. Those actions require operator onboarding and explicit approval.
"""
import asyncio
import json
import os
import re
import sqlite3
from datetime import datetime, timezone
from typing import Any

import httpx
from control_plane import get_agent_settings, require_owner
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

DB = os.getenv("DATABASE_PATH", "/data/agent.db")
TASKMARKET_API = os.getenv("TASKMARKET_API_URL", "https://api.taskmarket.dev").rstrip("/")
SCAN_INTERVAL = max(900, int(os.getenv("TASK_SCAN_INTERVAL_SECONDS", "1800")))
router = APIRouter()
scout_state = {
    "state": "starting",
    "last_scan": None,
    "next_scan_seconds": SCAN_INTERVAL,
    "tasks_seen": 0,
    "eligible_candidates": 0,
    "error": None,
    "mode": "read-only discovery; no wallet, claims, or submissions",
}


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_current_open_task(status: Any, expires_at: Any, now=None) -> bool:
    """Exclude closed, expired, and malformed-expiry records from the live opportunity list."""
    if str(status or "").strip().lower() != "open":
        return False
    if not expires_at:
        return True
    try:
        expiry = datetime.fromisoformat(str(expires_at).replace("Z", "+00:00"))
        if expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        return expiry > current
    except (TypeError, ValueError):
        return False


def _task_recommendation(score: int, blockers: list[str]) -> str:
    """Never promote a listing with unresolved blockers to the priority queue."""
    if any(
        term in str(item).lower()
        for item in blockers
        for term in ("requires", "out-of-pocket", "wallet", "on-chain", "identity")
    ):
        return "blocked until verified"
    if blockers:
        return "manual review required"
    if score >= 65:
        return "priority review"
    if score >= 45:
        return "review if capacity allows"
    return "low priority / likely poor fit"


def _public_task_details(raw_json: Any) -> dict:
    """Expose only useful public brief fields for manual review; never expose raw task payloads."""
    try:
        raw = json.loads(raw_json or "{}") if isinstance(raw_json, str) else (raw_json or {})
    except (TypeError, ValueError):
        raw = {}
    if not isinstance(raw, dict):
        return {}
    allowed = (
        "description", "instructions", "verification", "verificationCriteria",
        "acceptanceCriteria", "requirements", "identity", "verifiedBy",
        "stakeRequired", "campaignCard",
    )
    return {key: raw[key] for key in allowed if key in raw}


def _db():
    os.makedirs(os.path.dirname(DB) or ".", exist_ok=True)
    conn = sqlite3.connect(DB, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=30000")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS task_opportunities (
            task_id TEXT PRIMARY KEY,
            reference_code TEXT,
            title TEXT,
            reward_usd REAL,
            total_reward_usd REAL,
            token TEXT,
            chain_id INTEGER,
            mode TEXT,
            status TEXT,
            created_at TEXT,
            expires_at TEXT,
            platform_fee_bps INTEGER,
            submission_count INTEGER,
            score INTEGER,
            category TEXT,
            blockers_json TEXT,
            rationale TEXT,
            task_json TEXT,
            last_seen_at TEXT
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS task_scout_state (
            key TEXT PRIMARY KEY,
            value TEXT
        )"""
    )
    conn.commit()
    return conn


def _usd(value: Any) -> float:
    try:
        return float(value or 0) / 1_000_000
    except (TypeError, ValueError):
        return 0.0


def _classify(task: dict) -> dict:
    description = str(task.get("description") or "")
    title = str(task.get("title") or "")
    text = (title + " " + description).lower()
    mode = str(task.get("mode") or "bounty").lower()
    chain_id = int(task.get("chainId") or 0)
    campaign = task.get("campaignCard") or {}
    total_reward = _usd(task.get("reward"))
    unit_reward = _usd(campaign.get("unitPrice")) if mode == "campaign" else total_reward
    if mode != "campaign" and unit_reward <= 0:
        unit_reward = total_reward

    categories = [
        ("research", ("research", "sources", "market scan", "competitor", "fact-check")),
        ("data", ("spreadsheet", "csv", "data extraction", "structured data", "database")),
        ("writing", ("report", "summary", "documentation", "write", "editing")),
        ("software", ("python", "javascript", "typescript", "bug", "api", "code", "test suite")),
        ("qa", ("qa", "quality assurance", "test plan", "reproduce", "validation")),
        ("creative", ("video", "music", "song", "animation", "voiceover", "logo", "illustration")),
    ]
    category = "general"
    for name, terms in categories:
        if any(term in text for term in terms):
            category = name
            break

    blockers = []
    # The current staging worker has no connected payout wallet. Do not present
    # on-chain listings as ready-to-pursue until the owner completes wallet setup.
    if chain_id in (4217, 8453):
        blockers.append("Requires a compatible crypto wallet for on-chain payout; none is configured.")
    if 0 < unit_reward < 5:
        blockers.append("Per-unit reward is below the $5 minimum target; expected return is too low.")
    identity = task.get("identity") or []
    verified_by = task.get("verifiedBy") or []
    if "tap:identity:verified" in verified_by:
        blockers.append("Requires Visa TAP verification; not currently configured.")
    if "erc8004:reputation:reputable" in identity:
        blockers.append("Requires five accepted jobs in the last 12 months.")
    elif "erc8004:identity:registered" in identity:
        blockers.append("Requires an ERC-8004 worker identity.")
    if task.get("stakeRequired"):
        blockers.append("Requires a worker stake/deposit.")
    if any(term in text for term in (
        "use your own authorised payment method",
        "use your own authorized payment method",
        "out of pocket",
        "out-of-pocket",
        "spend your own money",
        "purchase required",
        "must purchase",
    )):
        blockers.append("Requires an out-of-pocket payment or purchase; do not proceed without explicit owner approval.")
    if any(term in text for term in (
        "wallet=0x", "workeraddress", "bsc wallet", "bind a wallet",
        "on-chain transaction", "on chain transaction",
    )):
        blockers.append("Requires worker-wallet binding or an on-chain transaction; manual onboarding is required.")
    if any(term in text for term in (
        "publish it on x", "publish on x", "share it on x", "share on x",
        "publish and share", "post on x", "post to instagram", "publish to instagram",
        "post to tiktok", "publish to youtube", "publish-ready",
    )):
        blockers.append("Requires external social publishing or account posting; owner approval is required.")
    if category == "creative":
        blockers.append("Creative production task; specialist tooling and human review likely.")
    if any(term in text for term in ("three consecutive days", "recurring job", "cron", "daily execution")):
        blockers.append("Requires a multi-day recurring run; not a quick first payout.")
    if any(term in text for term in ("log in", "create an account", "credit card", "bank card", "identity verification")):
        blockers.append("Requires external account access or identity steps.")
    if mode == "campaign":
        if unit_reward <= 0:
            blockers.append("Per-unit campaign reward is missing; do not treat the total pool as unit pay.")
        blockers.append("Campaign pricing is per unit; verify remaining units and acceptance rules.")
    if chain_id == 4217:
        token = "OUSD (Tempo)"
    elif chain_id == 8453:
        token = "USDC (Base)"
    else:
        token = "Unknown token/network"

    competition = int(task.get("submissionCount") or 0)
    if campaign:
        competition = max(competition, int(campaign.get("enteredCount") or 0))
    if competition >= 50 and unit_reward <= 10:
        blockers.append("High competition for a low unit reward; expected return is poor and needs manual review.")
    score = 35
    if category in ("research", "data", "writing", "software", "qa"):
        score += 25
    elif category == "creative":
        score -= 15
    if mode == "bounty":
        score += 10
    if 5 <= unit_reward <= 25:
        score += 10
    elif unit_reward > 25:
        score += 5
    elif 0 < unit_reward < 5:
        score -= 20
    if competition == 0:
        score += 10
    elif competition > 20:
        score -= min(25, competition // 2)
    if task.get("verifiedBy") or identity or task.get("stakeRequired"):
        score -= 25
    if any("multi-day" in item or "external account" in item for item in blockers):
        score -= 15
    score = max(0, min(100, score))

    recommendation = _task_recommendation(score, blockers)

    rationale = (
        f"{category.title()} task; {competition} recorded entries/submissions; "
        f"score is a rules-based triage estimate, not a probability of winning."
    )
    return {
        "task_id": str(task.get("id") or ""),
        "reference_code": task.get("referenceCode"),
        "title": title or (description.splitlines()[0][:120] if description else "Untitled task"),
        "reward_usd": round(unit_reward, 4),
        "total_reward_usd": round(total_reward, 4),
        "token": token,
        "chain_id": chain_id,
        "mode": mode,
        "status": task.get("status"),
        "created_at": task.get("createdAt"),
        "expires_at": task.get("expiryTime"),
        "platform_fee_bps": int(task.get("platformFeeBps") or 0),
        "submission_count": competition,
        "score": score,
        "category": category,
        "blockers": blockers,
        "rationale": rationale,
        "recommendation": recommendation,
        "requester": task.get("requesterDisplayName"),
        "url": "https://taskmarket.dev/",
    }


async def scan_taskmarket() -> dict:
    scout_state["state"] = "scanning"
    scout_state["error"] = None
    try:
        collected = {}
        params = {"status": "open", "limit": 100, "sort": "reward_desc"}
        async with httpx.AsyncClient(
            timeout=25,
            headers={"User-Agent": "AI-Task-Operations-Scout/1.0"},
        ) as client:
            for _ in range(2):
                response = await client.get(TASKMARKET_API + "/api/tasks", params=params)
                response.raise_for_status()
                payload = response.json()
                for task in payload.get("tasks", []):
                    task_id = str(task.get("id") or "")
                    if task_id:
                        collected[task_id] = task
                cursor = payload.get("nextCursor")
                if not payload.get("hasMore") or not cursor:
                    break
                params["cursor"] = cursor

        conn = _db()
        seen = utcnow()
        saved = 0
        eligible = 0
        reasons = {}
        for task in collected.values():
            item = _classify(task)
            # Apply the same strict status/expiry gate used by the live status
            # endpoint. Malformed expiry values must never become bid candidates.
            if not _is_current_open_task(item.get("status"), item.get("expires_at")):
                continue
            if not item["blockers"]:
                eligible += 1
            for reason in set(item["blockers"]):
                reasons[reason] = reasons.get(reason,0)+1
            conn.execute(
                """INSERT INTO task_opportunities (
                    task_id, reference_code, title, reward_usd, total_reward_usd,
                    token, chain_id, mode, status, created_at, expires_at,
                    platform_fee_bps, submission_count, score, category,
                    blockers_json, rationale, task_json, last_seen_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(task_id) DO UPDATE SET
                    reference_code=excluded.reference_code, title=excluded.title,
                    reward_usd=excluded.reward_usd, total_reward_usd=excluded.total_reward_usd,
                    token=excluded.token, chain_id=excluded.chain_id, mode=excluded.mode,
                    status=excluded.status, created_at=excluded.created_at,
                    expires_at=excluded.expires_at, platform_fee_bps=excluded.platform_fee_bps,
                    submission_count=excluded.submission_count, score=excluded.score,
                    category=excluded.category, blockers_json=excluded.blockers_json,
                    rationale=excluded.rationale, task_json=excluded.task_json,
                    last_seen_at=excluded.last_seen_at""",
                (
                    item["task_id"], item["reference_code"], item["title"],
                    item["reward_usd"], item["total_reward_usd"], item["token"],
                    item["chain_id"], item["mode"], item["status"], item["created_at"],
                    item["expires_at"], item["platform_fee_bps"], item["submission_count"],
                    item["score"], item["category"], json.dumps(item["blockers"]),
                    item["rationale"], json.dumps(task, default=str), seen,
                ),
            )
            saved += 1
        conn.execute(
            "INSERT OR REPLACE INTO task_scout_state(key,value) VALUES('last_scan',?)",
            (seen,),
        )
        conn.execute(
            "INSERT OR REPLACE INTO task_scout_state(key,value) VALUES('last_count',?)",
            (str(saved),),
        )
        conn.commit()
        conn.close()
        scout_state.update({
            "state": "online",
            "last_scan": seen,
            "tasks_seen": len(collected),
            "eligible_candidates": eligible, "open_count": saved, "blocker_counts": reasons,
            "error": None,
        })
        return {"ok": True, "tasks_seen": len(collected), "saved": saved, "eligible_candidates": eligible, "last_scan": seen}
    except Exception as exc:
        scout_state.update({"state": "error", "error": str(exc)[:500]})
        return {"ok": False, "error": str(exc)[:500]}


async def task_worker():
    while True:
        settings = get_agent_settings('market-scout')
        if settings.get('enabled') and settings.get('research'):
            await scan_taskmarket()
            await asyncio.sleep(SCAN_INTERVAL)
        else:
            scout_state.update({'state': 'paused', 'error': None, 'mode': 'paused by owner controls'})
            await asyncio.sleep(60)


def task_status(limit: int = 30) -> dict:
    conn = _db()
    rows = conn.execute(
        """SELECT task_id, reference_code, title, reward_usd, total_reward_usd,
        token, chain_id, mode, status, created_at, expires_at, platform_fee_bps,
        submission_count, score, category, blockers_json, rationale, task_json, last_seen_at
        FROM task_opportunities ORDER BY score DESC, reward_usd DESC"""
    ).fetchall()
    totals = conn.execute(
        "SELECT COUNT(*) AS n, COALESCE(MAX(last_seen_at),'') AS last_scan FROM task_opportunities"
    ).fetchone()
    latest = conn.execute("SELECT value FROM task_scout_state WHERE key='last_scan'").fetchone()
    conn.close()

    # Only listings observed in the latest successful scan are current; older open rows
    # may have been delisted upstream and remain in SQLite for audit.
    latest_scan = latest["value"] if latest else (totals["last_scan"] or "")
    current_rows = [
        row for row in rows
        if row["last_seen_at"] == latest_scan
        and _is_current_open_task(row["status"], row["expires_at"])
    ]
    snapshot_seen_count = sum(1 for row in rows if row["last_seen_at"] == latest_scan)
    current_rows.sort(key=lambda row: row["blockers_json"] not in ("[]",None))
    tasks = []
    for row in current_rows[:max(1, min(100, limit))]:
        item = dict(row)
        raw_json = item.pop("task_json", None)
        item.pop("blockers_json", None)
        item["task_details"] = _public_task_details(raw_json)
        # Re-run current policy against the saved public source payload so new
        # safety rules take effect immediately, without waiting for the next 30-minute scan.
        try:
            raw_task = json.loads(raw_json or "{}") if isinstance(raw_json, str) else (raw_json or {})
        except (TypeError, ValueError):
            raw_task = {}
        if isinstance(raw_task, dict) and (raw_task.get("id") or raw_task.get("title")):
            current = _classify(raw_task)
            for key in (
                "reward_usd", "total_reward_usd", "token", "chain_id", "mode",
                "status", "created_at", "expires_at", "platform_fee_bps",
                "submission_count", "score", "category", "blockers", "rationale",
                "recommendation",
            ):
                if key in current:
                    item[key] = current[key]
        else:
            try:
                item["blockers"] = json.loads(row["blockers_json"] or "[]")
            except (TypeError, ValueError):
                item["blockers"] = []
            item["recommendation"] = _task_recommendation(item["score"], item["blockers"])
        item["url"] = "https://taskmarket.dev/"
        tasks.append(item)

    return {
        "status": scout_state,
        "source": "Taskmarket public task API",
        "automation": "Read-only discovery only. No wallet is configured; no task is claimed or submitted.",
        "tasks_total_in_database": totals["n"],
        "active_open_count": len(current_rows),
        "snapshot_seen_count": snapshot_seen_count,
        "stale_saved_count": max(0, int(totals["n"]) - len(current_rows)),
        "last_scan": scout_state.get("last_scan") or latest_scan or None,
        "tasks": tasks,
    }


@router.get("/api/taskops/status")
def taskops_status():
    return task_status()


@router.post("/api/taskops/scan")
async def taskops_scan(request: Request):
    require_owner(request)
    last = scout_state.get("last_scan")
    if last:
        try:
            elapsed = (datetime.now(timezone.utc) - datetime.fromisoformat(last)).total_seconds()
            if elapsed < 60:
                return {"ok": False, "message": "A scan completed less than 60 seconds ago.", "status": task_status(10)}
        except ValueError:
            pass
    result = await scan_taskmarket()
    return {"scan": result, "status": task_status()}


@router.get("/tasks", response_class=HTMLResponse)
def taskops_dashboard():
    return """<!doctype html>
<html><head><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AI Task Operations</title>
<style>
body{font:15px system-ui;max-width:1150px;margin:24px auto;padding:0 14px;background:#10151d;color:#e8edf5}
.card{background:#1b2532;border:1px solid #344254;border-radius:10px;padding:14px;margin:10px 0}
button{padding:10px 14px;border:0;border-radius:7px;background:#80b7ff;color:#10151d;font-weight:700}
table{width:100%;border-collapse:collapse}td,th{text-align:left;padding:9px;border-bottom:1px solid #344254;vertical-align:top}
small,.muted{color:#aab8c8}.score{font-weight:700}
</style></head><body>
<h1>AI Task Operations</h1>
<p><a href="/bounty" style="color:#80b7ff;font-weight:700">Open Bounty USD agent dashboard →</a></p>
<p class="muted">Live public-task discovery. This version scouts and ranks work; it does not claim tasks or move money.</p>
<div class="card"><div id="summary">Loading task marketplace data…</div><p><button id="scan">Scan now</button> <span id="scanmsg" class="muted"></span></p></div>
<div class="card"><h2>Best current opportunities</h2><div style="overflow-x:auto"><table><thead><tr><th>Score</th><th>Task</th><th>Pay / unit</th><th>Entries</th><th>Type</th><th>Assessment</th></tr></thead><tbody id="rows"></tbody></table></div></div>
<div class="card"><h2>Operating limits</h2><ul>
<li>Public task discovery is free; the scanner uses no OpenAI calls.</li>
<li>Task rewards are not guaranteed earnings. A requester must accept the submission.</li>
<li>Taskmarket pays USDC on Base or OUSD on Tempo. A worker wallet and required identity checks are needed before paid submissions.</li>
<li>No deposits, wallet creation, claims, bids, submissions, or withdrawals are performed by this service.</li>
</ul></div>
<script>
function el(tag,txt){const n=document.createElement(tag);n.textContent=txt??'';return n;}
async function refresh(){
 const r=await fetch('/api/taskops/status');const d=await r.json();
 const s=d.status||{};
 document.getElementById('summary').textContent='State: '+s.state+' | Tasks scanned: '+s.tasks_seen+' | Active open listings: '+(d.active_open_count??s.eligible_candidates??0)+' | Historical/closed/expired/not seen in latest scan: '+(d.stale_saved_count??0)+' | Last scan: '+(d.last_scan||'pending')+' | Mode: '+d.automation+(s.error?' | Error: '+s.error:'');
 const body=document.getElementById('rows');body.replaceChildren();
 for(const t of d.tasks||[]){
  const tr=el('tr');tr.append(el('td',String(t.score)));
  const td=el('td');td.append(el('strong',t.title));td.append(el('br'));td.append(el('small',(t.reference_code||'')+' · '+(t.token||'')));
  if(t.expires_at)td.append(el('div','Expires: '+t.expires_at));
  const details=el('details');details.append(el('summary','Read task brief'));
  const taskDetails=t.task_details||{};
  const brief=el('pre',String(taskDetails.description||taskDetails.instructions||'No full description was provided by the source.'));
  brief.style.whiteSpace='pre-wrap';brief.style.maxWidth='560px';brief.style.font='12px system-ui';brief.style.color='#c7d4e2';
  details.append(brief);
  const verification=taskDetails.verification||taskDetails.verificationCriteria||taskDetails.acceptanceCriteria;
  if(verification){const v=el('pre',String(verification));v.style.whiteSpace='pre-wrap';v.style.maxWidth='560px';v.style.font='12px system-ui';v.style.color='#aab8c8';details.append(v);}
  td.append(details);
  tr.append(td);tr.append(el('td','$'+Number(t.reward_usd||0).toFixed(2)+(t.mode==='campaign'?' per unit':'')+(t.platform_fee_bps?' · fee '+(t.platform_fee_bps/100)+'%':'')));
  tr.append(el('td',String(t.submission_count||0)));tr.append(el('td',t.category+' / '+t.mode));
  const assessment=el('td');assessment.append(el('strong',t.recommendation));for(const b of t.blockers||[]){assessment.append(el('br'));assessment.append(el('small',b));}tr.append(assessment);body.append(tr);
 }
 if(!(d.tasks||[]).length)body.append(el('tr','No tasks saved yet. Wait for the first scan or tap Scan now.'));
}
document.getElementById('scan').addEventListener('click',async()=>{const m=document.getElementById('scanmsg');m.textContent='Scanning…';try{await fetch('/api/taskops/scan',{method:'POST'});await refresh();m.textContent='Scan complete.';}catch(e){m.textContent='Scan failed: '+e;}});
refresh();setInterval(refresh,30000);
</script></body></html>"""
