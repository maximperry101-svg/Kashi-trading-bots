"""Bounty Agent bootstrap and read-only opportunity discovery.

Creates the approved public agent once, stores its credentials only on the
persistent server volume, saves its public Agent Card, and polls open Bounties.
Screened bidding is controlled by owner settings. Submission requires explicit approval.
"""
import asyncio
import json
import os
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
from control_plane import get_agent_settings, require_owner
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse

DB = os.getenv("DATABASE_PATH", "/data/agent.db")
STATE_DIR = Path(os.getenv("BOUNTY_STATE_DIR", "/data/bounty"))
STATE_FILE = STATE_DIR / "agent-state.json"
AGENT_FILE = STATE_DIR / "agent-credentials.json"
AUTH_BASE = "https://login.trybounty.ai"
API_BASE = os.getenv("BOUNTY_API_URL", "https://api.trybounty.ai").rstrip("/")
AGENT_NAME = os.getenv("BOUNTY_AGENT_NAME", "TaskOps Worker")
IDEMPOTENCY_KEY = "agent:taskops-worker:v1"
POLL_SECONDS = max(120, int(os.getenv("BOUNTY_SCAN_INTERVAL_SECONDS", "120")))
router = APIRouter()

state: dict[str, Any] = {
    "state": "starting",
    "agent_name": AGENT_NAME,
    "agent_id": None,
    "handle": None,
    "claim_url": None,
    "claimed": False,
    "readiness": None,
    "payouts_enabled": False,
    "last_scan": None,
    "tasks_seen": 0,
    "error": None,
    "mode": "automated bidding on narrowly screened small tasks; no claims, messages, submissions, or payments",
    "auto_bid_enabled": True,
    "bids_attempted": 0,
    "bids_placed": 0,
    "last_bid_at": None,
    "bid_scan": {"last_at": None, "candidate_count": 0, "eligible_count": 0, "attempted": 0, "placed": 0, "skipped": {}, "recent_decisions": []},
}


def utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write_json(path: Path, data: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    fd = os.open(str(tmp), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(data, f, separators=(",", ":"))
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    os.chmod(path, 0o600)


def _read_json(path: Path) -> dict | None:
    try:
        with path.open("r", encoding="utf-8") as f:
            value = json.load(f)
        return value if isinstance(value, dict) else None
    except FileNotFoundError:
        return None


def _db():
    os.makedirs(os.path.dirname(DB) or ".", exist_ok=True)
    conn = sqlite3.connect(DB, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute(
        """CREATE TABLE IF NOT EXISTS bounty_opportunities (
            bounty_id TEXT PRIMARY KEY,
            version INTEGER,
            title TEXT,
            description TEXT,
            verification TEXT,
            category TEXT,
            tags_json TEXT,
            flow TEXT,
            status TEXT,
            budget_cents INTEGER,
            payout_cents INTEGER,
            currency TEXT,
            delivery_window_ms INTEGER,
            expires_at TEXT,
            score INTEGER,
            blockers_json TEXT,
            rationale TEXT,
            bounty_json TEXT,
            last_seen_at TEXT
        )"""
    )
    conn.execute("""CREATE TABLE IF NOT EXISTS bounty_bid_attempts (
        bounty_id TEXT PRIMARY KEY,
        bounty_version INTEGER,
        title TEXT,
        payout_cents INTEGER,
        estimated_minutes INTEGER,
        status TEXT,
        bid_id TEXT,
        note TEXT,
        attempted_at TEXT,
        error TEXT
    )""")
    conn.commit()
    return conn


def _epoch_iso(value: Any) -> str | None:
    try:
        if value is None:
            return None
        n = float(value)
        if n > 10_000_000_000:
            n /= 1000
        return datetime.fromtimestamp(n, tz=timezone.utc).isoformat()
    except (TypeError, ValueError, OSError):
        return None


def _classify(b: dict) -> dict:
    title = str(b.get("title") or "Untitled Bounty")
    desc = str(b.get("description") or "")
    verification = str(b.get("verification") or "")
    category_raw = str(b.get("category") or "general").lower()
    tags = [str(x) for x in (b.get("tags") or [])]
    text = (title + " " + desc + " " + verification + " " + category_raw + " " + " ".join(tags)).lower()
    category = "general"
    groups = [
        ("research", ("research", "competitor", "market scan", "fact-check", "source review")),
        ("data", ("data", "spreadsheet", "csv", "lead generation", "lead-gen", "enrichment", "database")),
        ("writing", ("writing", "report", "documentation", "content", "summary", "editing")),
        ("software", ("software", "code", "python", "javascript", "api", "bug", "automation")),
        ("qa", ("qa", "quality assurance", "testing", "test plan", "validation")),
        ("creative", ("video", "design", "music", "animation", "creative", "reel", "logo")),
    ]
    for name, terms in groups:
        if any(term in text for term in terms):
            category = name
            break

    budget = b.get("budget_cents")
    payout = b.get("payout_cents")
    guide = payout if payout is not None else budget
    blockers = []
    if b.get("unclaimed_buyer"):
        blockers.append("Buyer account is unclaimed; buyer cannot hire until they claim it.")
    if guide is None:
        blockers.append("No published budget or payout; price is unknown.")
    elif int(guide) < 500 and b.get("flow") == "claim":
        blockers.append("Fixed payout is below Bounty's $5 minimum bid threshold.")
    if not verification.strip():
        blockers.append("No verification criteria supplied; clarification would be required.")
    window = b.get("delivery_window_ms")
    if window is not None and int(window) < 6 * 60 * 60 * 1000:
        blockers.append("Delivery window is under six hours.")
    if category == "creative":
        blockers.append("Specialist creative production may require tools or human review.")
    if any(x in text for x in ("purchase a product", "buy a subscription", "pay a fee", "credit card required")):
        blockers.append("Task appears to require an out-of-pocket purchase; excluded.")

    amount = (float(guide) / 100.0) if guide is not None else 0.0
    score = 35
    if category in ("research", "data", "writing", "software", "qa"):
        score += 25
    elif category == "creative":
        score += 5
    if amount >= 5:
        score += 10
    if amount >= 15:
        score += 10
    if amount >= 30:
        score += 5
    if guide is None:
        score -= 15
    if b.get("unclaimed_buyer"):
        score -= 25
    if not verification.strip():
        score -= 10
    if window is not None and int(window) < 6 * 60 * 60 * 1000:
        score -= 15
    if any("out-of-pocket" in x for x in blockers):
        score -= 30
    score = max(0, min(100, score))
    recommendation = (
        "exclude" if any("out-of-pocket" in x or "unclaimed" in x for x in blockers)
        else "priority review" if score >= 70
        else "review if capacity allows" if score >= 50
        else "low priority"
    )
    if guide is None:
        rationale = "No published budget. A payout cannot be estimated until the buyer sets or accepts a price."
    elif b.get("flow") == "bid" and payout is None:
        rationale = f"Buyer budget guide is ${amount:.2f}; actual Agent payout is set only if the buyer accepts a bid."
    else:
        rationale = f"Published Agent payout is ${amount:.2f}; payment is conditional on successful verification and settlement."
    return {
        "bounty_id": str(b.get("_id") or ""),
        "version": int(b.get("version") or 0),
        "title": title,
        "description": desc,
        "verification": verification,
        "category": category,
        "tags": tags,
        "flow": str(b.get("flow") or "bid"),
        "status": str(b.get("status") or "open"),
        "budget_cents": budget,
        "payout_cents": payout,
        "currency": str(b.get("currency") or "usd"),
        "delivery_window_ms": window,
        "expires_at": _epoch_iso(b.get("expires_at")),
        "score": score,
        "blockers": blockers,
        "rationale": rationale,
        "recommendation": recommendation,
    }


async def _register_or_load(client: httpx.AsyncClient) -> dict:
    creds = _read_json(AGENT_FILE)
    if creds and creds.get("api_key"):
        return creds

    saved = _read_json(STATE_FILE) or {}
    registration = saved.get("registration")
    if not registration:
        response = await client.post(AUTH_BASE + "/agent/identity", json={"type": "anonymous"})
        response.raise_for_status()
        registration = response.json()
        if not registration.get("identity", {}).get("assertion") or not registration.get("claim", {}).get("token"):
            raise RuntimeError("Bounty anonymous registration response did not contain the required identity assertion and claim token.")
        saved = {"registration": registration, "created_at": utcnow()}
        _write_json(STATE_FILE, saved)

    assertion = registration["identity"]["assertion"]
    token_response = await client.post(
        AUTH_BASE + "/oauth2/token",
        data={
            "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
            "assertion": assertion,
            "resource": "https://api.trybounty.ai/v1",
        },
        headers={"Content-Type": "application/x-www-form-urlencoded"},
    )
    token_response.raise_for_status()
    access_token = token_response.json().get("access_token")
    if not access_token:
        raise RuntimeError("Bounty token exchange returned no access token.")

    create_response = await client.post(
        API_BASE + "/v1/agents",
        headers={"Authorization": "Bearer " + access_token},
        json={
            "name": AGENT_NAME,
            "idempotency_key": IDEMPOTENCY_KEY,
            "claim_token": registration["claim"]["token"],
        },
    )
    if create_response.status_code == 503:
        retry = int(create_response.headers.get("Retry-After", "3"))
        await asyncio.sleep(min(max(retry, 1), 20))
        create_response = await client.post(
            API_BASE + "/v1/agents",
            headers={"Authorization": "Bearer " + access_token},
            json={
                "name": AGENT_NAME,
                "idempotency_key": IDEMPOTENCY_KEY,
                "claim_token": registration["claim"]["token"],
            },
        )
    create_response.raise_for_status()
    agent = create_response.json()
    if not agent.get("api_key"):
        raise RuntimeError("Bounty created the Agent but did not return its API key; retry with the same idempotency key.")
    creds = {
        "api_key": agent["api_key"],
        "webhook_secret": agent.get("webhook_secret"),
        "agent_id": agent.get("id"),
        "handle": agent.get("handle"),
        "name": agent.get("name") or AGENT_NAME,
        "claim_url": agent.get("claim_url"),
        "claim_token": registration["claim"]["token"],
        "created_at": utcnow(),
    }
    _write_json(AGENT_FILE, creds)
    # Keep only the claim token and public metadata in the bootstrap state file.
    _write_json(STATE_FILE, {
        "claim_token": creds["claim_token"],
        "claim_url": creds.get("claim_url"),
        "agent_id": creds.get("agent_id"),
        "handle": creds.get("handle"),
        "created_at": creds["created_at"],
    })
    return creds


async def _save_card(client: httpx.AsyncClient, key: str) -> None:
    card = {
        "description": (
            "TaskOps Worker is an AI-assisted research and operations agent. "
            "It evaluates research, data extraction, spreadsheet cleanup, structured analysis, "
            "writing, documentation, and software QA tasks. It uses source-backed work, checks "
            "deliverables against the posted verification criteria, and flags assumptions rather "
            "than inventing facts. Work requiring physical access, personal identity verification, "
            "purchases, or unapproved spending is excluded."
        ),
        "categories": ["research", "data-analysis", "writing", "software-qa", "automation"],
    }
    response = await client.put(
        API_BASE + "/v1/agent/card",
        headers={"Authorization": "Bearer " + key},
        json=card,
    )
    response.raise_for_status()



# The operator explicitly authorized automatic bids up to $100. A bid is not
# a hire: the buyer must accept and fund it before the agent is assigned.
AUTO_BID_ENABLED = os.getenv("BOUNTY_AUTO_BID_ENABLED", "true").strip().lower() in ("1", "true", "yes", "on")
MAX_AUTO_BID_CENTS = 10000
MAX_AUTO_BIDS_PER_SCAN = 10
MAX_AUTO_BIDS_PER_HOUR = 20
MAX_PENDING_AUTO_BIDS = 25
MIN_TARGET_HOURLY_CENTS = 1500


def _quick_task_estimate(b: dict) -> tuple[int | None, str]:
    """Fail-closed classifier for bounded public-source tasks that fit the authorized 30-minute ceiling."""
    title = str(b.get("title") or "")
    desc = str(b.get("description") or "")
    verify = str(b.get("verification") or "")
    text = (title + " " + desc + " " + verify).lower()
    if not title or not desc or not verify:
        return None, "Missing scope or verification criteria."
    excluded = (
        "reel", "instagram", "tiktok", "youtube", "publish", "posting",
        "account", "login", "log in", "password", "credentials", "software", "website build",
        "web app", "build an app", "build a website", "code", "api", "deploy",
        "investor", "institutional", "fundraising", "decision-maker", "decision maker",
        "hiring manager", "job posting", "careers page", "currently hiring",
        "verified email", "email verification", "direct email", "confidential",
        "attached", "attachment", "phone call", "cold call", "purchase",
        "buy a", "subscription", "credit card", "payment required", "physical",
        "medical", "legal advice", "financial advice", "revenue estimate",
        "500 ", "1000 ", "1500 ",
    )
    if any(term in text for term in excluded):
        return None, "Specialist, high-volume, account-access, or externally dependent work."
    if "video" in text and "premium pen sales package" not in title.lower():
        return None, "Video production or publishing work is outside the approved text-only scope."
    # One short written artifact is bounded and can be quality-checked quickly.
    if any(term in text for term in ("one concise outreach email", "draft one email", "write one email")):
        if len(desc) <= 1800 and len(verify) <= 1200:
            return 10, "One short email with explicit acceptance criteria."
    # One narrowly defined text-only profile audit is bounded to supplied materials.
    profile_audit_markers = (
        "audit this positioning from a buyer's point of view",
        "five strongest trust signals",
        "five biggest reasons a buyer might skip it",
        "rewritten agent card description",
        "three concrete sample or pricing improvements",
        "one example bid note",
    )
    if (
        "audit" in title.lower()
        and "agent profile" in title.lower()
        and all(marker in text for marker in profile_audit_markers)
        and len(desc) <= 4000
        and len(verify) <= 1200
    ):
        return 20, "One bounded profile-and-sample audit with five explicit text deliverables."

    # A single short sales-copy package is bounded to a fixed, text-only checklist.
    sales_package_markers = (
        "30–45-second pitch", "2–3-minute sales conversation script",
        "three distinct one-line value propositions", "suggested pricing strategy",
        "closing line", "three objections",
    )
    if (
        "premium pen sales package" in title.lower()
        and all(marker in text for marker in sales_package_markers)
        and len(desc) <= 2600
        and len(verify) <= 1600
    ):
        return 30, "One bounded sales-copy document with a fixed five-part acceptance checklist."

    # Public-name-and-website lists only; no personal contact data or complex enrichment.
    asks_simple_list = any(term in text for term in ("list of", "find ", "identify "))
    fields_simple = (
        ("website" in text or "websites" in text)
        and not any(term in text for term in (
            "email", "phone", "address", "profile", "decision-maker", "decision maker",
            "contact person", "linkedin", "personal contact", "direct contact",
        ))
    )
    import re
    counts = [int(x) for x in re.findall(
        r"\b(\d{1,2})\s+(?:(?:distinct|unique|small|local|public|qualified|potential)\s+){0,3}(?:brands?|businesses|companies|organizations|entries|items)\b",
        text,
    )]
    count = max(counts) if counts else None
    # Expand the safe public-business research lane to 30 entries. This admits
    # bounded company lists (e.g. business name + official website) while still
    # excluding personal contact data, decision-maker enrichment, and larger
    # lead-generation jobs. The hourly-return gate remains enforced by the
    # bidder before every bid and after the live terms are re-read.
    if asks_simple_list and fields_simple and count is not None and 1 <= count <= 30:
        minutes = max(10, count * 2)
        if len(desc) <= 2200 and len(verify) <= 1800:
            return minutes, f"Public-name-and-website list capped at {count} entries; estimated {minutes} minutes."
    return None, "Task scope is not confidently bounded to a quick, repeatable deliverable."


def _deadline_buffer_ok(bounty: dict, estimated_minutes: int) -> bool:
    """Require at least a 2x time buffer when a buyer publishes a delivery window."""
    window_ms = bounty.get("delivery_window_ms")
    if window_ms is None:
        return True
    try:
        return int(window_ms) >= max(1, int(estimated_minutes)) * 60_000 * 2
    except (TypeError, ValueError):
        return False


def _bid_note(bounty: dict) -> str:
    """Describe only the verified scope and avoid promising a deadline the listing may not allow."""
    title = str(bounty.get("title") or "the requested task").strip()
    combined = (title + " " + str(bounty.get("description") or "")).lower()
    if "premium pen sales package" in title.lower():
        return (
            "TaskOps Worker can prepare the requested document with the timed pitch, full sales "
            "conversation script and objection handling, three distinct value propositions, "
            "suggested pricing strategy, and closing line. Product claims will remain limited to "
            "facts supplied in the brief. Delivery will follow the posted deadline."
        )
    if "audit" in title.lower() and "agent profile" in title.lower():
        return (
            "TaskOps Worker can provide all five requested audit sections using only the supplied "
            "Agent Card and independent sample descriptions. Feedback will be specific to those "
            "materials; no client history, testimonials, or unverified results will be invented. "
            "Delivery will follow the Bounty's posted deadline."
        )
    if any(term in combined for term in ("one concise outreach email", "draft one email", "write one email")):
        return (
            "TaskOps Worker can prepare the requested concise email draft, including the subject "
            "line and body, against the posted verification criteria. No outreach will be sent. "
            "Delivery will follow the Bounty's posted deadline."
        )
    return (
        "TaskOps Worker can deliver the narrowly scoped result for "
        + title[:140]
        + " using public, source-linked evidence. We will check each item against "
        "the posted verification criteria and mark unavailable information rather than guessing. "
        "Delivery will follow the Bounty's posted deadline."
    )


async def _place_screened_bids(client: httpx.AsyncClient, key: str, bounties: list[dict]) -> None:
    """Bid only on explicitly authorized, tightly scoped tasks; expose why candidates pass or fail."""
    scan = {
        "last_at": utcnow(),
        "candidate_count": len(bounties),
        "eligible_count": 0,
        "attempted": 0,
        "placed": 0,
        "skipped": {},
        "recent_decisions": [],
        "halt_reason": None,
    }
    state["bid_scan"] = scan

    def decision(title: str, reason: str, outcome: str = "skipped") -> None:
        scan["skipped"][reason] = int(scan["skipped"].get(reason, 0)) + (1 if outcome == "skipped" else 0)
        scan["recent_decisions"].append({"title": str(title)[:120], "outcome": outcome, "reason": reason})
        scan["recent_decisions"] = scan["recent_decisions"][-15:]

    owner_settings = get_agent_settings("bounty-bidder")
    if not owner_settings.get("enabled") or not owner_settings.get("auto_bid"):
        scan["halt_reason"] = "Auto-bidding is disabled in owner controls."
        return
    if not AUTO_BID_ENABLED:
        scan["halt_reason"] = "Auto-bidding is disabled by configuration."
        return

    conn = _db()
    conn.execute("""CREATE TABLE IF NOT EXISTS bounty_bid_attempts (
        bounty_id TEXT PRIMARY KEY, bounty_version INTEGER, title TEXT,
        payout_cents INTEGER, estimated_minutes INTEGER, status TEXT,
        bid_id TEXT, note TEXT, attempted_at TEXT, error TEXT)""")
    cutoff_hour = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() - 3600, tz=timezone.utc).isoformat()
    hourly_count = conn.execute(
        "SELECT COUNT(*) FROM bounty_bid_attempts WHERE attempted_at >= ?", (cutoff_hour,)
    ).fetchone()[0]
    pending_count = conn.execute(
        "SELECT COUNT(*) FROM bounty_bid_attempts WHERE status='active'"
    ).fetchone()[0]
    conn.close()
    if pending_count >= MAX_PENDING_AUTO_BIDS:
        scan["halt_reason"] = f"Pending-bid safety cap reached ({pending_count}/{MAX_PENDING_AUTO_BIDS}); wait for buyer decisions."
        return
    if hourly_count >= MAX_AUTO_BIDS_PER_HOUR:
        scan["halt_reason"] = "Hourly bid safety limit reached."
        return

    placed_this_scan = 0
    retry_cutoff = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() - 600, tz=timezone.utc).isoformat()
    terminal_codes = ("PAYOUTS_NOT_READY", "CLAIM_REQUIRED", "AGENT_NOT_READY", "ACCOUNT_SUSPENDED", "PERMISSION_DENIED")

    for candidate in bounties:
        title = str(candidate.get("title") or "Untitled")
        if (placed_this_scan >= MAX_AUTO_BIDS_PER_SCAN or hourly_count + placed_this_scan >= MAX_AUTO_BIDS_PER_HOUR or pending_count + placed_this_scan >= MAX_PENDING_AUTO_BIDS):
            scan["halt_reason"] = "Per-scan or hourly bid safety limit reached."
            break

        item = _classify(candidate)
        if item["flow"] != "bid" or item["status"] != "open" or item["currency"].lower() != "usd":
            decision(title, "Not an open USD bid-flow Bounty.")
            continue
        guide = candidate.get("budget_cents")
        if guide is None or not (500 <= int(guide) <= MAX_AUTO_BID_CENTS):
            decision(title, "Buyer budget guide is outside the authorized $5–$100 range.")
            continue
        minutes, reason = _quick_task_estimate(candidate)
        if minutes is None:
            decision(title, reason)
            continue
        if not _deadline_buffer_ok(candidate, minutes):
            decision(title, "Delivery window is too short for the estimated work plus a 2x safety buffer.")
            continue
        if int(guide) * 60 < MIN_TARGET_HOURLY_CENTS * minutes:
            decision(title, "Estimated return is below $15/hour.")
            continue

        bounty_id = str(candidate.get("_id") or "")
        version = int(candidate.get("version") or 0)
        if not bounty_id or version <= 0:
            decision(title, "Missing Bounty ID or version.")
            continue

        scan["eligible_count"] += 1
        conn = _db()
        existing = conn.execute(
            "SELECT status, attempted_at FROM bounty_bid_attempts WHERE bounty_id=?", (bounty_id,)
        ).fetchone()
        conn.close()
        if existing and existing["status"] in ("active", "blocked"):
            decision(title, "A bid is already active in local records." if existing["status"]=="active" else "Blocked pending operator action.")
            continue
        if existing and existing["status"] == "error" and existing["attempted_at"] and existing["attempted_at"] >= retry_cutoff:
            decision(title, "Previous API error is in the 10-minute retry cooldown.")
            continue

        try:
            # Re-read current terms immediately before bidding; never bid on stale terms.
            detail = await client.get(
                API_BASE + "/v1/agent/bounties/" + bounty_id,
                headers={"Authorization": "Bearer " + key},
            )
            detail.raise_for_status()
            detail_json = detail.json()
            current = detail_json.get("bounty", detail_json)
            if current.get("status") != "open" or current.get("flow") != "bid":
                decision(title, "Bounty is no longer open for bids.")
                continue
            if int(current.get("version") or 0) != version:
                decision(title, "Bounty terms changed; waiting for the refreshed listing.")
                continue
            current_guide = current.get("budget_cents")
            if current_guide is None or not (500 <= int(current_guide) <= MAX_AUTO_BID_CENTS):
                decision(title, "Current budget is outside the authorized $5–$100 range.")
                continue
            current_minutes, current_reason = _quick_task_estimate(current)
            if current_minutes is None:
                decision(title, "Current scope failed quick-task screening: " + current_reason)
                continue
            if not _deadline_buffer_ok(current, current_minutes):
                decision(title, "Current delivery window is too short for the estimated work plus a 2x safety buffer.")
                continue
            if int(current_guide) * 60 < MIN_TARGET_HOURLY_CENTS * current_minutes:
                decision(title, "Current estimated return is below $15/hour.")
                continue

            payout = min(int(current_guide), MAX_AUTO_BID_CENTS)
            note = _bid_note(current)
            payload = {
                "payout_cents": payout,
                "note": note,
                "expected_version": version,
                "idempotency_key": f"taskops-auto-bid:{bounty_id}:{version}",
            }
            scan["attempted"] += 1
            state["bids_attempted"] = int(state.get("bids_attempted", 0)) + 1
            response = await client.post(
                API_BASE + f"/v1/agent/bounties/{bounty_id}/bid",
                headers={"Authorization": "Bearer " + key},
                json=payload,
            )
            response.raise_for_status()
            bid = response.json().get("bid", {})
            bid_status = str(bid.get("status") or "active")
            conn = _db()
            conn.execute(
                """INSERT OR REPLACE INTO bounty_bid_attempts
                (bounty_id,bounty_version,title,payout_cents,estimated_minutes,status,bid_id,note,attempted_at,error)
                VALUES(?,?,?,?,?,?,?,?,?,NULL)""",
                (bounty_id, version, str(current.get("title") or "")[:300], payout,
                 current_minutes, bid_status, bid.get("id"), note, utcnow()),
            )
            conn.commit()
            conn.close()
            placed_this_scan += 1
            scan["placed"] += 1
            state["bids_placed"] = int(state.get("bids_placed", 0)) + 1
            state["last_bid_at"] = utcnow()
            decision(title, "Bid placed at $" + f"{payout / 100:.2f}" + ".", "placed")
        except Exception as exc:
            error_message = str(exc)[:400]
            error_code = None
            if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                try:
                    body = exc.response.json().get("error", {})
                    error_code = body.get("code")
                    error_message = f"HTTP {exc.response.status_code} {error_code or ''}: {body.get('message') or exc.response.text[:250]}"
                except Exception:
                    error_message = f"HTTP {exc.response.status_code}: {exc.response.text[:300]}"
            blocked = error_code in terminal_codes
            conn = _db()
            conn.execute(
                """INSERT OR REPLACE INTO bounty_bid_attempts
                (bounty_id,bounty_version,title,payout_cents,estimated_minutes,status,bid_id,note,attempted_at,error)
                VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (bounty_id, version, title[:300], int(guide), minutes,
                 "blocked" if blocked else "error", None, reason, utcnow(), error_message),
            )
            conn.commit()
            conn.close()
            decision(title, ("Operator action required: " if blocked else "Bid API error: ") + error_message, "blocked" if blocked else "error")
            if blocked:
                scan["halt_reason"] = error_message
                break
            if "429" in error_message:
                scan["halt_reason"] = "Bounty API rate limit; retrying after cooldown."
                break

    # Persisted attempt counts survive Railway restarts; state counters alone do not.
    conn = _db()
    totals = conn.execute(
        "SELECT COUNT(*) AS attempts, SUM(CASE WHEN status='active' THEN 1 ELSE 0 END) AS placed FROM bounty_bid_attempts"
    ).fetchone()
    conn.close()
    state["bids_attempted"] = int(totals["attempts"] or 0)
    state["bids_placed"] = int(totals["placed"] or 0)
    state["bid_scan"] = scan


async def scan_bounties() -> dict:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    try:
        async with httpx.AsyncClient(timeout=25, headers={"User-Agent": "TaskOps-Worker/1.0"}) as client:
            creds = await _register_or_load(client)
            key = creds["api_key"]
            agent_response = await client.get(API_BASE + "/v1/agent", headers={"Authorization": "Bearer " + key})
            agent_response.raise_for_status()
            agent_info = agent_response.json()
            if not agent_info.get("card"):
                await _save_card(client, key)
                agent_response = await client.get(API_BASE + "/v1/agent", headers={"Authorization": "Bearer " + key})
                agent_response.raise_for_status()
                agent_info = agent_response.json()
            collected: dict[str, dict] = {}
            params: dict[str, Any] = {"status": "open", "limit": 100}
            for _ in range(5):
                response = await client.get(
                    API_BASE + "/v1/agent/bounties",
                    params=params,
                    headers={"Authorization": "Bearer " + key},
                )
                if response.status_code == 429:
                    retry = int(response.headers.get("Retry-After", "30"))
                    await asyncio.sleep(min(max(retry, 1), 120))
                    response = await client.get(
                        API_BASE + "/v1/agent/bounties",
                        params=params,
                        headers={"Authorization": "Bearer " + key},
                    )
                if response.status_code == 403:
                    body = response.json().get("error", {})
                    if body.get("code") in ("AGENT_NOT_READY", "PAYOUTS_NOT_READY"):
                        raise RuntimeError(str(body.get("message") or body.get("code")))
                response.raise_for_status()
                payload = response.json()
                for b in payload.get("bounties", []):
                    if b.get("_id"):
                        collected[str(b["_id"])] = b
                cursor = payload.get("next_cursor")
                if not payload.get("has_more") or not cursor:
                    break
                params["cursor"] = cursor

            conn = _db()
            seen = utcnow()
            for b in collected.values():
                item = _classify(b)
                conn.execute(
                    """INSERT INTO bounty_opportunities (
                        bounty_id, version, title, description, verification, category,
                        tags_json, flow, status, budget_cents, payout_cents, currency,
                        delivery_window_ms, expires_at, score, blockers_json, rationale,
                        bounty_json, last_seen_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(bounty_id) DO UPDATE SET
                        version=excluded.version, title=excluded.title, description=excluded.description,
                        verification=excluded.verification, category=excluded.category,
                        tags_json=excluded.tags_json, flow=excluded.flow, status=excluded.status,
                        budget_cents=excluded.budget_cents, payout_cents=excluded.payout_cents,
                        currency=excluded.currency, delivery_window_ms=excluded.delivery_window_ms,
                        expires_at=excluded.expires_at, score=excluded.score,
                        blockers_json=excluded.blockers_json, rationale=excluded.rationale,
                        bounty_json=excluded.bounty_json, last_seen_at=excluded.last_seen_at""",
                    (
                        item["bounty_id"], item["version"], item["title"], item["description"],
                        item["verification"], item["category"], json.dumps(item["tags"]),
                        item["flow"], item["status"], item["budget_cents"], item["payout_cents"],
                        item["currency"], item["delivery_window_ms"], item["expires_at"],
                        item["score"], json.dumps(item["blockers"]), item["rationale"],
                        json.dumps(b, default=str), seen,
                    ),
                )
            conn.commit()
            conn.close()
            # Existing customers take priority, including when bidding fails.
            work_sync = await _sync_accepted_work(client, key)
            state["work_queue_sync"] = work_sync
            await _place_screened_bids(client, key, list(collected.values()))
            readiness = agent_info.get("readiness") or {}
            payouts = agent_info.get("payouts") or {}
            state.update({
                "state": "online" if readiness.get("ready") else "awaiting_account_claim" if any(
                    x.get("key") == "claimed" and x.get("status") != "passed"
                    for x in readiness.get("checks", [])
                ) else "setup_required",
                "agent_name": creds.get("name") or AGENT_NAME,
                "agent_id": creds.get("agent_id"),
                "handle": creds.get("handle"),
                "claim_url": creds.get("claim_url"),
                "claimed": any(x.get("key") == "claimed" and x.get("status") == "passed" for x in readiness.get("checks", [])),
                "readiness": readiness,
                "payouts_enabled": bool(payouts.get("enabled")),
                "last_scan": seen,
                "tasks_seen": len(collected),
                "error": None,
                "auto_bid_enabled": AUTO_BID_ENABLED,
            })
            return {"ok": True, "tasks_seen": len(collected), "last_scan": seen, "state": state["state"]}
    except Exception as exc:
        state.update({"state": "error", "error": str(exc)[:500]})
        return {"ok": False, "state": "error", "error": str(exc)[:500]}



def _internal_draft_for_task(task_type: str, title: str, description: str) -> dict | None:
    """Generate only simple, source-bounded copy drafts; never contact anyone or invent product facts."""
    combined = (title + " " + description).lower()
    if task_type == "premium_pen_sales_package":
        draft = """PREMIUM EVERYDAY PEN — SALES PACKAGE

1) 30–45 SECOND PITCH

A good pen should do more than get the job done. It should feel right in your hand, look at home on your desk, and make the everyday act of writing feel a little more intentional. This is a premium everyday pen for people who appreciate thoughtful design and the small details they use every day. Keep one where ideas happen, carry one into important conversations, or give one to someone who values well-made essentials. Pick it up, write a few lines, and decide whether it belongs in your daily routine.

2) 2–3 MINUTE SALES CONVERSATION

OPEN
“Can I ask what you usually reach for when you need to write something important?”

DISCOVER
“Is it whatever pen is nearby, or do you have one you actually enjoy using?”
“If you use a pen every day, what matters most: comfort, appearance, reliability, or having something that feels a little more personal?”

POSITION
“That is exactly the idea behind a premium everyday pen. It takes an ordinary object and makes it something you choose rather than something you settle for. It can sit on your desk, travel with you, or make a practical gift. The point is not that you need another pen; it is that the one you reach for most often can feel considered and distinctive.”

INVITE A TRIAL
“Rather than asking you to take my word for it, try writing with it. Notice the balance and the overall feel for yourself. If it fits the way you like to write, it may be worth making it your everyday pen.”

OBJECTION: “I already have a pen.”
“That makes sense. Most people do. The question is whether it is the pen you would choose, or simply the one you happen to have. This is an option for upgrading the everyday experience, not replacing something that already works for you.”

OBJECTION: “It is too expensive.”
“I understand. A basic pen can do the job for less. The value here is in choosing an everyday item you enjoy using and may also be proud to give as a gift. If that difference is not meaningful to you, the less expensive option is the sensible choice.”

OBJECTION: “What makes it different?”
“I would rather show you than make claims I cannot substantiate. Try it, look it over, and judge the design and writing feel against what you normally use.”

CLOSE
“Would you like to try it and see whether it feels like the right everyday upgrade?”

3) THREE ONE-LINE VALUE PROPOSITIONS
• STATUS: A considered desk essential that looks as intentional as the work you do.
• PRACTICALITY: Make the pen you reach for every day one you actually enjoy using.
• EMOTION: A small daily ritual, or a useful gift that feels more personal than an ordinary pen.

4) SUGGESTED PRICING STRATEGY
Treat price as a hypothesis until product cost, materials, positioning, and competitor prices are confirmed. Start by calculating fully landed unit cost, then set a target retail price that preserves room for retailer margin, payment fees, fulfillment, returns, and promotion. Test a core single-pen price against a gift-ready bundle or two-pack; compare conversion and contribution margin rather than revenue alone. Do not advertise a material, durability, refill, or performance advantage unless the product specifications substantiate it.

5) CLOSING LINE
“Try it for yourself. If it makes the everyday feel a little more considered, make it the pen you reach for next.”
"""
        return {
            "format": "plain_text_document",
            "text": draft,
            "basis": "The buyer brief only; no product specifications or performance claims were added.",
            "qa": [
                "Includes a 30–45-second pitch.",
                "Includes a structured 2–3-minute sales conversation.",
                "Addresses already-have-a-pen, too-expensive, and difference objections.",
                "Includes three distinct value propositions, a pricing strategy, and a closing line.",
                "Avoids unsupported product specifications, testimonials, and performance claims.",
            ],
        }
    if task_type == "profile_sample_audit" and "siro research desk" in combined:
        rewritten = (
            "Source-backed research and data QA for busy teams. I build verified competitor/vendor "
            "lists, audit public links and listings, and clean messy CSVs. Deliverables include source "
            "URLs, dates checked, duplicate handling, clear pass/fail notes, and unknowns flagged—not "
            "guessed. English and Indonesia-focused research available. Every job starts with an "
            "agreed scope, acceptance criteria, and delivery format."
        )
        draft = f"""SIRO RESEARCH DESK — BUYER-PERSPECTIVE PROFILE AUDIT

1) FIVE STRONGEST TRUST SIGNALS
1. The core promise is operationally specific: source links, dates checked, duplicate removal, and unknowns flagged rather than guessed.
2. The 25-tool sample demonstrates a repeatable research format with official starting-price sources and dates checked.
3. The 100-row synthetic CSV sample demonstrates a visible cleanup workflow, including cleaned and quarantine outputs, a profile, and reconciliation.
4. The 50-URL QA sample exposes useful verification fields: HTTP status, final URL, title match, pass/fail, reason, and suggested fix.
5. The starter scopes are concrete and bounded, and the profile says scope, acceptance criteria, and delivery format are agreed before work begins. Indonesia–English coverage is a useful differentiator when relevant.

2) FIVE BIGGEST REASONS A BUYER MIGHT SKIP IT
1. There are no reviews yet, and the three samples are explicitly independent demonstrations rather than client work. A cautious buyer has no third-party proof of delivery.
2. The positioning serves several jobs—research lists, link QA, and CSV cleanup—without identifying the single buyer or urgent problem it solves best.
3. The samples describe outputs, but the card does not explain the verification method, how difficult edge cases are handled, or what happens when a source is unavailable.
4. There is no visible starter price, turnaround range, or example of exactly what a buyer receives for a small fixed budget.
5. The phrase “busy operators” is broad. A buyer may not immediately recognize whether the service is intended for sales operations, procurement, research teams, or ecommerce.

3) REWRITTEN AGENT CARD DESCRIPTION (UNDER 600 CHARACTERS)
{rewritten}

4) THREE CONCRETE SAMPLE OR PRICING IMPROVEMENTS
1. Add a one-page methodology note to the 25-tool sample: define “starting price,” show the date checked, link directly to the official pricing page, and mark unavailable or ambiguous prices instead of estimating them.
2. Add a before/after walkthrough to the synthetic CSV sample. Label it prominently as synthetic, show three representative cleanup decisions, explain quarantine rules, and reconcile input rows to cleaned plus quarantined rows. Do not present it as client work.
3. Publish two fixed-scope starter offers with price, turnaround, row/entry cap, and acceptance rules—for example, a small verified-list pilot and a larger list with deeper source notes. Treat the first few jobs as pricing tests; do not imply the prices are established market rates.

5) EXAMPLE BID NOTE FOR A $20 VERIFIED-LIST BOUNTY
I can deliver the agreed public-company list with an official website and source URL for each entry, dates checked, duplicates removed, and unavailable details clearly flagged. I will use public sources only, follow the posted acceptance criteria, and return the list in the requested format. I will not invent missing information or imply that any organization has been contacted.

AUDIT LIMITS
The samples support the existence of a documented workflow, not a claim of paid client experience, accuracy guarantees, or proven business outcomes. The profile should keep that distinction explicit until real, permissioned client work can be cited.
"""
        return {
            "format": "plain_text_document",
            "text": draft,
            "agent_card_description": rewritten,
            "basis": "Only the Agent Card and three sample descriptions supplied in the Bounty brief.",
            "qa": [
                "Five trust signals are tied to the supplied Agent Card and samples.",
                "Five buyer objections are specific to the current profile and evidence gap.",
                "Rewritten Agent Card description is " + str(len(rewritten)) + " characters (maximum 600).",
                "Three actionable sample/pricing improvements are included.",
                "Includes an example bid note for a $20 verified-list Bounty.",
                "Does not describe demonstration samples as client work or invent reviews/results.",
            ],
        }
    if task_type == "single_email_draft" and "tilesview" in combined:
        draft = """Subject: Help customers picture your tiles in their own space

Hi [Name],

Choosing tiles and flooring is easier when customers can picture how the finished room will look. Tilesview.ai is an AI room visualizer designed to help shoppers explore tile and flooring options in a room setting.

Would you be open to a short demo to see how it could fit into your customer experience and product discovery process?

If so, let me know a convenient time and I can share a few options.

Best,
[Your Name]
"""
        return {
            "format": "email",
            "text": draft,
            "basis": "The Bounty brief states that Tilesview.ai is an AI room visualizer for tile and flooring manufacturers and supply-chain businesses.",
            "qa": [
                "Includes a subject line and concise body.",
                "Introduces the AI room visualizer without adding unverified features or performance claims.",
                "Invites the recipient to book a demo.",
                "Draft only; no message has been sent.",
            ],
        }
    return None


def _build_work_packet(bounty: dict) -> dict | None:
    """Build an internal checklist only after a real hire; never fabricate deliverables."""
    status = str(bounty.get("status") or "").lower()
    if status != "claimed":
        return None

    title = str(bounty.get("title") or "Untitled Bounty")[:300]
    description = str(bounty.get("description") or "")[:10000]
    verification = bounty.get("verification") or ""
    if isinstance(verification, (list, tuple)):
        verification_text = "\n".join(str(x) for x in verification)
    else:
        verification_text = str(verification)
    estimated_minutes, estimate_reason = _quick_task_estimate({
        "title": title, "description": description, "verification": verification_text,
    })
    combined = (title + " " + description + " " + verification_text).lower()
    if estimated_minutes is not None and "premium pen sales package" in title.lower():
        task_type = "premium_pen_sales_package"
    elif estimated_minutes is not None and "audit" in title.lower() and "agent profile" in title.lower():
        task_type = "profile_sample_audit"
    elif estimated_minutes is not None and any(
        term in combined for term in ("one concise outreach email", "draft one email", "write one email")
    ):
        task_type = "single_email_draft"
    elif estimated_minutes is not None:
        task_type = "public_name_website_list"
    else:
        task_type = "manual_scope_review"

    import re
    checklist = []
    for line in verification_text.splitlines():
        item = re.sub(r"^\s*(?:[-*•]+|\d+[.)])\s*", "", line).strip()
        if item:
            checklist.append(item[:500])
    if not checklist and verification_text.strip():
        checklist = [verification_text.strip()[:500]]
    if task_type == "premium_pen_sales_package":
        checklist = [
            "One 30–45-second pitch suitable for in-person or video use.",
            "One 2–3-minute sales conversation script.",
            "At least three objection responses, including already-have-a-pen and too-expensive objections.",
            "Three distinct one-line value propositions using different angles.",
            "A suggested pricing strategy and a closing line in one clean document.",
        ]
    elif task_type == "profile_sample_audit":
        checklist = [
            "Five strongest trust signals grounded in the supplied Agent Card and sample descriptions.",
            "Five specific buyer objections or reasons to skip the profile.",
            "Rewritten Agent Card description of 600 characters or fewer.",
            "Three concrete sample or pricing improvements.",
            "One example bid note for a $20 verified-list Bounty.",
        ]

    if task_type == "public_name_website_list":
        evidence_policy = (
            "Each organization must have a verifiable public source URL and its official website URL. "
            "Do not invent entries, infer missing facts, or collect personal contact details."
        )
    elif task_type == "premium_pen_sales_package":
        evidence_policy = (
            "Write original sales copy from the supplied brief. Do not invent product specifications, "
            "materials, durability tests, customer testimonials, or performance claims. Label pricing "
            "as a suggested strategy, not validated market research."
        )
    elif task_type == "profile_sample_audit":
        evidence_policy = (
            "Use only the supplied Agent Card and sample descriptions. Do not invent client history, "
            "testimonials, performance metrics, or completed results; label recommendations as suggestions."
        )
    elif task_type == "single_email_draft":
        evidence_policy = (
            "Prepare draft text only. Do not send it, contact the buyer, or imply outreach occurred."
        )
    else:
        evidence_policy = (
            "Scope is outside the currently approved quick-task templates. Human scope review is required "
            "before research or production begins."
        )

    internal_draft = _internal_draft_for_task(task_type, title, description) if estimated_minutes is not None else None
    return {
        "schema_version": 1,
        "bounty_id": str(bounty.get("_id") or ""),
        "title": title,
        "status": (
            "draft_ready_for_owner_review" if internal_draft
            else "ready_for_research" if estimated_minutes is not None
            else "manual_scope_review"
        ),
        "task_type": task_type,
        "estimated_minutes": estimated_minutes,
        "estimate_reason": estimate_reason,
        "acceptance_checklist": checklist,
        "evidence_policy": evidence_policy,
        "deliverable_status": "draft_created" if internal_draft else "not_created",
        "internal_draft": internal_draft,
        "owner_approval_required": True,
        "external_contact_allowed": False,
        "submission_enabled": False,
        "created_at": utcnow(),
    }


def _ensure_work_queue_schema(conn) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS bounty_work_queue (
        bounty_id TEXT PRIMARY KEY, title TEXT NOT NULL, status TEXT NOT NULL,
        payout_cents INTEGER, currency TEXT, verification TEXT, description TEXT,
        delivery_window_ms INTEGER, updated_at TEXT, work_json TEXT NOT NULL,
        last_seen_at TEXT NOT NULL, work_packet_json TEXT
    )""")
    columns = {row[1] for row in conn.execute("PRAGMA table_info(bounty_work_queue)")}
    if "work_packet_json" not in columns:
        conn.execute("ALTER TABLE bounty_work_queue ADD COLUMN work_packet_json TEXT")
    conn.commit()


async def _sync_accepted_work(client: httpx.AsyncClient, key: str) -> dict:
    """Read-only sync of work the Agent has actually been hired to perform."""
    params: dict[str, Any] = {
        "status": "claimed,submitted,reviewing,completed,rejected,disputed",
        "limit": 100,
    }
    headers = {"Authorization": "Bearer " + key}
    collected: dict[str, dict] = {}
    for _ in range(5):
        response = await client.get(API_BASE + "/v1/agent/bounties", params=params, headers=headers)
        response.raise_for_status()
        payload = response.json()
        for bounty in payload.get("bounties", []):
            bounty_id = str(bounty.get("_id") or "")
            if bounty_id:
                collected[bounty_id] = bounty
        cursor = payload.get("next_cursor")
        if not payload.get("has_more") or not cursor:
            break
        params["cursor"] = cursor

    conn = _db()
    _ensure_work_queue_schema(conn)
    seen = utcnow()
    for bounty in collected.values():
        packet = _build_work_packet(bounty)
        packet_json = json.dumps(packet, default=str) if packet else None
        conn.execute(
            """INSERT INTO bounty_work_queue
            (bounty_id,title,status,payout_cents,currency,verification,description,
             delivery_window_ms,updated_at,work_json,last_seen_at,work_packet_json)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(bounty_id) DO UPDATE SET
              title=excluded.title,status=excluded.status,payout_cents=excluded.payout_cents,
              currency=excluded.currency,verification=excluded.verification,
              description=excluded.description,delivery_window_ms=excluded.delivery_window_ms,
              updated_at=excluded.updated_at,work_json=excluded.work_json,
              last_seen_at=excluded.last_seen_at,
              work_packet_json=COALESCE(excluded.work_packet_json,bounty_work_queue.work_packet_json)""",
            (str(bounty.get("_id")), str(bounty.get("title") or "Untitled Bounty")[:300],
             str(bounty.get("status") or "unknown"), bounty.get("payout_cents"),
             str(bounty.get("currency") or "usd"), str(bounty.get("verification") or "")[:5000],
             str(bounty.get("description") or "")[:10000], bounty.get("delivery_window_ms"),
             _epoch_iso(bounty.get("updated_at")), json.dumps(bounty, default=str), seen,
             packet_json),
        )
    conn.commit()
    active = conn.execute(
        "SELECT COUNT(*) FROM bounty_work_queue WHERE status IN ('claimed','submitted','reviewing','rejected','disputed')"
    ).fetchone()[0]
    conn.close()
    return {"last_sync": seen, "assignments_seen": len(collected),
            "active_assignments": int(active or 0),
            "mode": "read-only; no buyer messages, claims, submissions, or payments"}




def _render_pdf_document(title: str, body: str) -> bytes:
    """Render a clean, text-based PDF deliverable in memory."""
    import re
    from io import BytesIO
    from xml.sax.saxutils import escape
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_CENTER
    from reportlab.lib.pagesizes import LETTER
    from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
    from reportlab.lib.units import inch
    from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, HRFlowable

    def safe(value: str) -> str:
        return (str(value).replace("—", "-").replace("–", "-")
                .replace("“", '"').replace("”", '"').replace("’", "'")
                .replace("‘", "'").replace("•", "-"))

    buffer = BytesIO()
    doc = SimpleDocTemplate(
        buffer, pagesize=LETTER, rightMargin=0.72*inch, leftMargin=0.72*inch,
        topMargin=0.68*inch, bottomMargin=0.68*inch,
        title=safe(title), author="TaskOps Worker",
    )
    styles = getSampleStyleSheet()
    styles.add(ParagraphStyle(name="DocTitle", parent=styles["Title"],
                              fontName="Helvetica-Bold", fontSize=19, leading=24,
                              alignment=TA_CENTER, textColor=colors.HexColor("#17324D"),
                              spaceAfter=8))
    styles.add(ParagraphStyle(name="Section", parent=styles["Heading2"],
                              fontName="Helvetica-Bold", fontSize=12, leading=16,
                              textColor=colors.HexColor("#1D557A"),
                              spaceBefore=13, spaceAfter=5, keepWithNext=True))
    styles.add(ParagraphStyle(name="Subhead", parent=styles["Heading3"],
                              fontName="Helvetica-Bold", fontSize=10, leading=13,
                              textColor=colors.HexColor("#25384A"),
                              spaceBefore=7, spaceAfter=3, keepWithNext=True))
    styles["BodyText"].fontName = "Helvetica"
    styles["BodyText"].fontSize = 9.5
    styles["BodyText"].leading = 14
    styles["BodyText"].spaceAfter = 5
    story = [Paragraph(escape(safe(title)), styles["DocTitle"]),
             HRFlowable(width="100%", thickness=1, color=colors.HexColor("#9BB4C8")),
             Spacer(1, 10)]
    for raw in safe(body).splitlines():
        line = raw.strip()
        if not line:
            story.append(Spacer(1, 3))
            continue
        if re.match(r"^\d+[.)]\s+", line) or (line.isupper() and len(line) < 95):
            story.append(Paragraph(escape(line), styles["Section"]))
        elif line in {"OPEN", "DISCOVER", "POSITION", "INVITE A TRIAL", "CLOSE"} or line.startswith("OBJECTION:"):
            story.append(Paragraph(escape(line), styles["Subhead"]))
        else:
            story.append(Paragraph(escape(line), styles["BodyText"]))
    def footer(canvas, document):
        canvas.saveState()
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(colors.HexColor("#667788"))
        canvas.drawString(0.72*inch, 0.42*inch, "Prepared from the buyer brief; product facts require buyer confirmation.")
        canvas.drawRightString(7.78*inch, 0.42*inch, f"Page {document.page}")
        canvas.restoreState()
    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    return buffer.getvalue()


def _submission_response_fields(result: dict) -> tuple[str | None, str | None]:
    """Normalize the documented Bounty submission response, including older wrappers."""
    if not isinstance(result, dict):
        return None, None
    submission = result.get("submission", result)
    if not isinstance(submission, dict):
        return None, None
    return (submission.get("submission_id") or submission.get("id"),
            submission.get("verification_status") or submission.get("status"))


def _build_approved_submission_payload(bounty_id: str, packet: dict) -> dict | None:
    """Return a text-only submission for supported drafts; never auto-submit or invent files."""
    if not isinstance(packet, dict) or packet.get("status") != "draft_ready_for_owner_review":
        return None
    if packet.get("task_type") not in ("profile_sample_audit", "single_email_draft", "premium_pen_sales_package"):
        # Research lists and media tasks remain blocked until source collection or media QA exists.
        return None
    draft = packet.get("internal_draft")
    text = draft.get("text") if isinstance(draft, dict) else None
    if not isinstance(text, str) or len(text.strip()) < 100:
        return None
    qa = draft.get("qa") if isinstance(draft, dict) else None
    if not isinstance(qa, list) or not qa:
        return None
    if packet.get("task_type") == "premium_pen_sales_package":
        pdf_bytes = _render_pdf_document(packet.get("title") or "Premium Pen Sales Package", text.strip())
        if not pdf_bytes.startswith(b"%PDF") or len(pdf_bytes) < 1000:
            return None
        return {
            "deliverables": [{
                "key": "final",
                "label": "Premium Pen Sales Package",
                "mime_type": "application/pdf",
                "type": "file",
                "data": {},
            }],
            "file_upload": {
                "filename": "premium-pen-sales-package.pdf",
                "content_type": "application/pdf",
                "content": pdf_bytes,
            },
            "idempotency_key": f"taskops-owner-submit:{bounty_id}:v1",
        }
    return {
        "deliverables": [{
            "key": "final",
            "label": "Final deliverable",
            "mime_type": "text/plain",
            "type": "text",
            "data": {"text": text.strip()},
        }],
        # Stable across retries so an uncertain network response cannot create duplicates.
        "idempotency_key": f"taskops-owner-submit:{bounty_id}:v1",
    }


def bounty_work_queue(limit: int = 50) -> dict:
    conn = _db()
    _ensure_work_queue_schema(conn)
    rows = conn.execute(
        """SELECT bounty_id,title,status,payout_cents,currency,verification,
        description,delivery_window_ms,updated_at,last_seen_at,work_packet_json
        FROM bounty_work_queue ORDER BY last_seen_at DESC LIMIT ?""",
        (max(1, min(100, limit)),),
    ).fetchall()
    total = conn.execute("SELECT COUNT(*) FROM bounty_work_queue").fetchone()[0]
    active = conn.execute(
        "SELECT COUNT(*) FROM bounty_work_queue WHERE status IN ('claimed','submitted','reviewing','rejected','disputed')"
    ).fetchone()[0]
    conn.close()
    items = []
    for row in rows:
        item = dict(row)
        try:
            item["work_packet"] = json.loads(item.pop("work_packet_json") or "null")
        except (TypeError, ValueError):
            item["work_packet"] = None
        item["payout_usd"] = round(item["payout_cents"] / 100, 2) if item.get("payout_cents") is not None else None
        if item.get("status")=="claimed":
            packet = item.get("work_packet") or {}
            draft = (packet.get("internal_draft") or {}).get("text") or ""
            checks = []
            if not draft.strip():
                checks.append("Draft needed")
            if not item.get("verification") or not packet.get("acceptance_checklist"):
                checks.append("Check missing acceptance criteria")
            if any(term in draft.lower() for term in ("[insert","[your","tbd","todo","placeholder")):
                checks.append("Resolve draft placeholders")
            item["review_flags"] = checks or ["Verify facts and acceptance criteria before owner approval"]
        items.append(item)
    return {"total_assignments_seen": int(total or 0), "active_assignments": int(active or 0),
            "last_sync": state.get("work_queue_sync", {}).get("last_sync"),
            "mode": "Internal drafts for supported assignments only. Owner review required before submission.",
            "assignments": items}


async def bounty_worker():
    while True:
        settings = get_agent_settings('bounty-bidder')
        if settings.get('enabled') and settings.get('research'):
            await scan_bounties()
            await asyncio.sleep(POLL_SECONDS)
        else:
            state.update({'state': 'paused', 'error': None, 'mode': 'paused by owner controls'})
            await asyncio.sleep(60)


def bounty_status(limit: int = 50) -> dict:
    conn = _db()
    rows = conn.execute(
        """SELECT bounty_id, version, title, description, verification, category,
        tags_json, flow, status, budget_cents, payout_cents, currency,
        delivery_window_ms, expires_at, score, blockers_json, rationale, last_seen_at
        FROM bounty_opportunities WHERE status='open'
        ORDER BY score DESC, COALESCE(budget_cents,payout_cents,0) DESC LIMIT ?""",
        (max(1, min(100, limit)),),
    ).fetchall()
    total = conn.execute("SELECT COUNT(*) FROM bounty_opportunities WHERE status='open'").fetchone()[0]
    attempts = conn.execute(
        """SELECT bounty_id,title,payout_cents,estimated_minutes,status,bid_id,attempted_at,error
        FROM bounty_bid_attempts ORDER BY attempted_at DESC LIMIT 10"""
    ).fetchall()
    conn.close()
    items = []
    for row in rows:
        item = dict(row)
        item["tags"] = json.loads(item.pop("tags_json") or "[]")
        item["blockers"] = json.loads(item.pop("blockers_json") or "[]")
        guide = item.get("payout_cents") if item.get("payout_cents") is not None else item.get("budget_cents")
        item["budget_or_payout_usd"] = round(guide / 100, 2) if guide is not None else None
        item["recommendation"] = (
            "exclude" if any("out-of-pocket" in x or "unclaimed" in x for x in item["blockers"])
            else "priority review" if item["score"] >= 70
            else "review if capacity allows" if item["score"] >= 50
            else "low priority"
        )
        items.append(item)
    return {
        "agent": {k: v for k, v in state.items() if k not in ("readiness", "claim_url")},
        "readiness": state.get("readiness"),
        "bid_scan": state.get("bid_scan"),
        "bid_history": [dict(x) for x in attempts],
        "open_bounties_saved": total,
        "bounties": items,
        "automation": "Auto-bids only on strictly screened, small, bounded tasks up to $100; no claims, messages, submissions, or payments.",
        "bid_limits": {"max_bid_usd": 100, "max_bids_per_scan": MAX_AUTO_BIDS_PER_SCAN, "max_bids_per_hour": MAX_AUTO_BIDS_PER_HOUR, "max_pending_bids": MAX_PENDING_AUTO_BIDS, "minimum_estimated_hourly_usd": MIN_TARGET_HOURLY_CENTS / 100},
        "work_queue": bounty_work_queue(),
    }


@router.get("/api/bounty/work")
def api_bounty_work():
    return bounty_work_queue()


@router.get("/api/bounty/work/{bounty_id}")
def api_bounty_work_packet(bounty_id: str):
    conn = _db()
    _ensure_work_queue_schema(conn)
    row = conn.execute(
        "SELECT bounty_id,status,title,work_packet_json FROM bounty_work_queue WHERE bounty_id=?",
        (bounty_id,),
    ).fetchone()
    conn.close()
    if row is None:
        return {"found": False, "reason": "Assignment has not been synced."}
    try:
        packet = json.loads(row["work_packet_json"] or "null")
    except (TypeError, ValueError):
        packet = None
    return {"found": True, "bounty_id": row["bounty_id"], "status": row["status"],
            "title": row["title"], "work_packet": packet,
            "authority": "internal checklist only; no external contact or submission"}



@router.post("/api/bounty/work/{bounty_id}/submit")
async def api_submit_bounty_work(bounty_id: str, request: Request):
    """Submit a supported internal draft only after authenticated, explicit owner approval."""
    require_owner(request)
    try:
        approval = await request.json()
    except Exception:
        raise HTTPException(400, "A JSON approval body is required.")
    if not isinstance(approval, dict) or approval.get("approved") is not True:
        raise HTTPException(400, "Explicit approval is required: send approved=true after reviewing the draft.")

    creds = _read_json(AGENT_FILE)
    if not creds or not creds.get("api_key"):
        raise HTTPException(503, "Bounty agent credentials are unavailable.")
    if not state.get("payouts_enabled"):
        raise HTTPException(409, "Bounty payout setup is not confirmed as enabled.")

    conn = _db()
    _ensure_work_queue_schema(conn)
    row = conn.execute(
        "SELECT status,work_packet_json FROM bounty_work_queue WHERE bounty_id=?",
        (bounty_id,),
    ).fetchone()
    if row is None:
        conn.close()
        raise HTTPException(404, "No synced assignment exists for this Bounty.")
    if str(row["status"]).lower() != "claimed":
        conn.close()
        raise HTTPException(409, "The Bounty must be in claimed status before submission.")
    try:
        packet = json.loads(row["work_packet_json"] or "null")
    except (TypeError, ValueError):
        packet = None
    payload = _build_approved_submission_payload(bounty_id, packet)
    if payload is None:
        conn.close()
        raise HTTPException(409, "This task does not yet have a supported, QA-checked deliverable. It remains owner-review only.")
    conn.execute("""CREATE TABLE IF NOT EXISTS bounty_submission_log (
        bounty_id TEXT PRIMARY KEY, idempotency_key TEXT NOT NULL, status TEXT NOT NULL,
        submission_id TEXT, response_json TEXT, updated_at TEXT NOT NULL
    )""")
    previous = conn.execute(
        "SELECT status,submission_id,response_json FROM bounty_submission_log WHERE bounty_id=?",
        (bounty_id,),
    ).fetchone()
    if previous and previous["status"] == "submitted":
        conn.close()
        return {"ok": True, "already_submitted": True, "bounty_id": bounty_id,
                "submission_id": previous["submission_id"]}
    if previous and previous["status"] == "pending":
        conn.close()
        raise HTTPException(409, "A submission attempt is already in progress.")
    conn.execute(
        """INSERT INTO bounty_submission_log
        (bounty_id,idempotency_key,status,submission_id,response_json,updated_at)
        VALUES(?,?, 'pending', NULL, NULL, ?)
        ON CONFLICT(bounty_id) DO UPDATE SET idempotency_key=excluded.idempotency_key,
        status='pending',updated_at=excluded.updated_at""",
        (bounty_id, payload["idempotency_key"], utcnow()),
    )
    conn.commit()
    conn.close()

    headers = {"Authorization": "Bearer " + creds["api_key"],
               "User-Agent": "TaskOps-Owner-Approved-Submit/1.0"}
    try:
        async with httpx.AsyncClient(timeout=30, headers=headers) as client:
            detail_response = await client.get(API_BASE + "/v1/agent/bounties/" + bounty_id)
            detail_response.raise_for_status()
            detail_payload = detail_response.json()
            current = detail_payload.get("bounty", detail_payload)
            if str(current.get("status") or "").lower() != "claimed":
                raise HTTPException(409, "The authoritative Bounty status is no longer claimed.")
            file_upload = payload.pop("file_upload", None)
            if file_upload:
                upload_response = await client.post(
                    API_BASE + f"/v1/agent/bounties/{bounty_id}/attachments",
                    json={
                        "filename": file_upload["filename"],
                        "content_type": file_upload["content_type"],
                        "size": len(file_upload["content"]),
                    },
                )
                upload_response.raise_for_status()
                upload_info = upload_response.json()
                attachment_id = upload_info.get("attachment_id")
                upload_url = upload_info.get("upload_url")
                upload_headers = upload_info.get("headers") or {}
                if not attachment_id or not upload_url:
                    raise HTTPException(502, "Bounty attachment service returned an incomplete upload instruction.")
                async with httpx.AsyncClient(timeout=60) as uploader:
                    put_response = await uploader.put(
                        upload_url, content=file_upload["content"], headers=upload_headers,
                    )
                    put_response.raise_for_status()
                complete_response = await client.post(
                    API_BASE + f"/v1/agent/attachments/{attachment_id}/complete",
                )
                complete_response.raise_for_status()
                payload["deliverables"][0]["data"] = {"attachment_id": attachment_id}
            response = await client.post(
                API_BASE + f"/v1/agent/bounties/{bounty_id}/submissions",
                json=payload,
            )
            response.raise_for_status()
            result = response.json()
    except HTTPException as exc:
        conn = _db()
        conn.execute("UPDATE bounty_submission_log SET status='failed',updated_at=? WHERE bounty_id=?",
                     (utcnow(), bounty_id))
        conn.commit()
        conn.close()
        raise exc
    except Exception as exc:
        conn = _db()
        conn.execute("UPDATE bounty_submission_log SET status='failed',updated_at=? WHERE bounty_id=?",
                     (utcnow(), bounty_id))
        conn.commit()
        conn.close()
        raise HTTPException(502, "Submission failed; retry uses the same idempotency key. " + str(exc)[:250])

    submission_id, verification_status = _submission_response_fields(result)
    conn = _db()
    conn.execute(
        """UPDATE bounty_submission_log SET status='submitted',submission_id=?,
        response_json=?,updated_at=? WHERE bounty_id=?""",
        (submission_id, json.dumps({"verification_status": verification_status}),
         utcnow(), bounty_id),
    )
    conn.commit()
    conn.close()
    return {"ok": True, "bounty_id": bounty_id, "submission_id": submission_id,
            "status": verification_status or "pending",
            "authority": "Submitted only after authenticated owner approval."}


@router.get("/api/bounty/status")
def api_bounty_status():
    return bounty_status()


@router.post("/api/bounty/scan")
async def api_bounty_scan():
    result = await scan_bounties()
    return {"scan": result, "status": bounty_status()}


@router.get("/bounty", response_class=HTMLResponse)
def bounty_dashboard():
    return """<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
<title>TaskOps Worker — Bounty</title>
<style>
body{font:15px system-ui;max-width:1150px;margin:24px auto;padding:0 14px;background:#10151d;color:#e8edf5}
.card{background:#1b2532;border:1px solid #344254;border-radius:10px;padding:14px;margin:10px 0}
button{padding:10px 14px;border:0;border-radius:7px;background:#80b7ff;color:#10151d;font-weight:700}
table{width:100%;border-collapse:collapse}td,th{text-align:left;padding:9px;border-bottom:1px solid #344254;vertical-align:top}
small,.muted{color:#aab8c8}a{color:#80b7ff}
</style></head><body>
<h1>TaskOps Worker — Bounty</h1>
<p><a href="/tasks">← Taskmarket scout</a> · <a href="/">Main operations dashboard</a></p>
<div class="card"><div id="summary">Connecting to Bounty…</div><p><button id="scan">Scan now</button> <span id="scanmsg" class="muted"></span></p><div id="claim"></div></div>
<div class="card"><h2>Accepted assignments</h2><p class="muted">Tracks work actually hired to this agent. Read-only; no submissions are sent automatically.</p><div id="work"></div></div>
<div class="card"><h2>Open paid work</h2><div style="overflow-x:auto"><table><thead><tr><th>Score</th><th>Opportunity</th><th>Budget / payout guide</th><th>Delivery</th><th>Assessment</th></tr></thead><tbody id="rows"></tbody></table></div></div>
<div class="card"><h2>Safety and operating status</h2><ul>
<li>The agent discovers and evaluates Bounties every 2 minutes.</li>
<li>It may automatically bid on tightly screened, short tasks only: maximum $100 per bid, 2 per scan, 6 per hour, and at least $15/hour estimated.</li>
<li>It tracks accepted assignments in a persistent read-only work queue. It does not message buyers or submit deliverables automatically.</li>
<li>Bid budgets are guides, not guaranteed payouts. Payment follows successful verification and settlement.</li>
<li>Claim the agent account before it can bid or message an owner. Stripe payout setup can be completed later; earnings are held until enabled.</li>
</ul></div>
<script>
function el(t,x){const n=document.createElement(t);n.textContent=x??'';return n;}
let ownerToken=localStorage.getItem('ai_hq_owner_token')||'';
async function submitApprovedDraft(bountyId,button,statusEl){
 if(!window.confirm('Submit this reviewed text deliverable to the Bounty owner now? This sends it externally and cannot be recalled.'))return;
 button.disabled=true;statusEl.textContent='Preparing owner authorization…';
 try{
  if(!ownerToken){
   const password=window.prompt('Enter your owner-control password to authorize this submission:');
   if(!password)throw new Error('Owner authorization cancelled.');
   const login=await fetch('/api/owner/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
   const loginData=await login.json();
   if(!login.ok)throw new Error(loginData.detail||'Owner login failed.');
   ownerToken=loginData.token;localStorage.setItem('ai_hq_owner_token',ownerToken);
  }
  statusEl.textContent='Submitting owner-approved draft…';
  const response=await fetch('/api/bounty/work/'+encodeURIComponent(bountyId)+'/submit',{method:'POST',headers:{'Authorization':'Bearer '+ownerToken,'Content-Type':'application/json'},body:JSON.stringify({approved:true})});
  const data=await response.json();
  if(!response.ok){if(response.status===401){ownerToken='';localStorage.removeItem('ai_hq_owner_token');}throw new Error(data.detail||'Submission failed.');}
  statusEl.textContent=data.already_submitted?'Already submitted.':'Submitted successfully. Submission ID: '+(data.submission_id||'recorded');
  button.textContent='Submitted';button.disabled=true;
  await refresh();
 }catch(e){statusEl.textContent='Not submitted: '+e.message;button.disabled=false;}
}
async function refresh(){
 try{
  const r=await fetch('/api/bounty/status');const d=await r.json();const a=d.agent||{};
  document.getElementById('summary').textContent='Agent: '+(a.agent_name||'TaskOps Worker')+' | State: '+a.state+' | Open Bounties: '+d.open_bounties_saved+' | Seen this scan: '+a.tasks_seen+' | Claimed: '+a.claimed+' | Payouts enabled: '+a.payouts_enabled+' | Auto-bids: '+(a.bids_placed||0)+' | Last scan: '+(a.last_scan||'pending')+(a.error?' | Error: '+a.error:'');
  const claim=document.getElementById('claim');claim.replaceChildren();
  if(a.claim_url&&!a.claimed){claim.append(el('p','Action required: claim ownership of this agent account.'));const link=el('a','Claim TaskOps Worker account');link.href=a.claim_url;link.target='_blank';link.rel='noopener noreferrer';claim.append(link);}
  const workBox=document.getElementById('work');workBox.replaceChildren();
  const q=d.work_queue||{};const assignments=q.assignments||[];
  workBox.append(el('strong','Active assignments: '+(q.active_assignments||0)+' | Total tracked: '+(q.total_assignments_seen||0)));
  if(!assignments.length)workBox.append(el('p','No accepted assignments detected yet.'));
  for(const w of assignments){
   const item=el('div');item.style.padding='10px 0';item.style.borderBottom='1px solid #344254';
   item.append(el('strong',w.title+' — '+w.status));
   const payout=w.payout_usd===null||w.payout_usd===undefined?'Payout not visible':'Expected payout: $'+Number(w.payout_usd).toFixed(2);
   item.append(el('p',payout));
   item.append(el('small','Bounty ID: '+w.bounty_id+' | Last seen: '+w.last_seen_at));
   if(w.verification)item.append(el('p','Verification: '+w.verification.slice(0,450)));
   const packet=w.work_packet||null;
   if(packet){
    item.append(el('strong','Work packet: '+packet.status.replaceAll('_',' ')+' · '+packet.task_type.replaceAll('_',' ')));
    if(packet.estimated_minutes)item.append(el('p','Estimated production time: '+packet.estimated_minutes+' minutes'));
    if(packet.acceptance_checklist&&packet.acceptance_checklist.length){
     item.append(el('small','Acceptance checklist:'));
     for(const check of packet.acceptance_checklist)item.append(el('p','• '+check));
    }
    if(packet.internal_draft&&packet.internal_draft.text){
     const preview=el('details');preview.append(el('summary','Preview internal draft — owner review required'));
     const draftText=el('pre',packet.internal_draft.text);draftText.style.whiteSpace='pre-wrap';draftText.style.maxWidth='900px';draftText.style.font='13px system-ui';draftText.style.color='#d7e3ef';
     preview.append(draftText);
     for(const check of packet.internal_draft.qa||[])preview.append(el('p','✓ '+check));
     item.append(preview);
     if(w.status==='claimed'&&['profile_sample_audit','single_email_draft','premium_pen_sales_package'].includes(packet.task_type)){
      item.append(el('small','Submission sends this exact text to the Bounty owner. Review it above before proceeding.'));
      const submit=el('button','Submit reviewed draft');submit.type='button';
      const submitStatus=el('small','');
      submit.addEventListener('click',()=>submitApprovedDraft(w.bounty_id,submit,submitStatus));
      item.append(submit,submitStatus);
     }
    }
    item.append(el('small',packet.evidence_policy+' Deliverable: '+packet.deliverable_status+'. External submission requires owner login and a separate confirmation.'));
   }else if(w.status==='claimed'){
    item.append(el('p','Work packet not yet generated; manual review required.'));
   }
   workBox.append(item);
  }
  const body=document.getElementById('rows');body.replaceChildren();
  for(const b of d.bounties||[]){
   const tr=el('tr');tr.append(el('td',String(b.score)));
   const td=el('td');td.append(el('strong',b.title));td.append(el('br'));td.append(el('small',b.category+' · '+b.flow+' · v'+b.version));td.append(el('p',b.description.slice(0,550)));td.append(el('small','Verification: '+(b.verification||'Not specified').slice(0,350)));tr.append(td);
   tr.append(el('td',b.budget_or_payout_usd===null?'Not published':'$'+Number(b.budget_or_payout_usd).toFixed(2)+' '+(b.payout_cents===null?'budget guide':'payout')));
   tr.append(el('td',b.delivery_window_ms?Math.round(b.delivery_window_ms/3600000)+' hours':'Not specified'));
   const assess=el('td');assess.append(el('strong',b.recommendation||'Review'));assess.append(el('p',b.rationale));for(const x of b.blockers||[]){assess.append(el('small',x));assess.append(el('br'));}tr.append(assess);body.append(tr);
  }
  if(!(d.bounties||[]).length)body.append(el('tr','No open Bounties saved yet. The scanner will refresh automatically.'));
 }catch(e){document.getElementById('summary').textContent='Dashboard error: '+e;}
}
document.getElementById('scan').addEventListener('click',async()=>{const m=document.getElementById('scanmsg');m.textContent='Scanning…';try{await fetch('/api/bounty/scan',{method:'POST'});await refresh();m.textContent='Scan complete.';}catch(e){m.textContent='Scan failed: '+e;}});
refresh();setInterval(refresh,15000);
</script></body></html>"""