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
    conn.execute("PRAGMA busy_timeout=30000")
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
            try:
                await _process_ready_bid_queue(client, key, list(collected.values()))
            except Exception as exc:
                _ready_queue_state["halt_reason"] = "Ready-bid queue error: " + type(exc).__name__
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
        # Bounded public-source name-and-website lists (already screened by _quick_task_estimate).
        task_type = "research_list"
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

    if task_type == "research_list":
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
    expected_count = None
    if task_type == "research_list":
        expected_count = _research_list_expected_count(title, description, verification_text)
        # Honest scaffold only: numbered [NEEDS SOURCE] slots, never generated businesses or URLs.
        internal_draft = _research_list_scaffold(title, expected_count, checklist)
    packet = {
        "schema_version": 1,
        "bounty_id": str(bounty.get("_id") or ""),
        "title": title,
        "status": (
            "ready_for_research" if task_type == "research_list"
            else "draft_ready_for_owner_review" if internal_draft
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
    if task_type == "research_list":
        packet["research_list_expected_count"] = expected_count
        packet["deliverable_status"] = "scaffold_only"
        packet["draft_source"] = "scaffold"
    return packet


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
        if packet is not None:
            existing = conn.execute(
                "SELECT work_packet_json FROM bounty_work_queue WHERE bounty_id=?", (str(bounty.get("_id")),)
            ).fetchone()
            if existing:
                packet = _preserve_existing_draft(existing["work_packet_json"], packet)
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
    draft_meta = packet.get("internal_draft") if isinstance(packet.get("internal_draft"), dict) else {}
    if packet.get("task_type") in RESEARCH_LIST_TASK_TYPES:
        # Research lists: only owner-supplied/collaborator-supplied, source-linked, owner-reviewed
        # evidence packets pass. Scaffolds, AI-generated lists, placeholders, and unreviewed
        # packets stay blocked. The caller still enforces owner auth + approved=true.
        if _research_list_submission_problems(packet):
            return None
        draft_text = str(draft_meta.get("text") or "").strip()
        if len(draft_text) < 100:
            return None
        return {
            "deliverables": [{
                "key": "final",
                "label": "Research list",
                "mime_type": "text/plain",
                "type": "text",
                "data": {"text": draft_text},
            }],
            "idempotency_key": f"taskops-owner-submit:{bounty_id}:v1",
        }
    ai_text_draft = bool(draft_meta.get("ai_generated")) and packet.get("task_type") not in RESEARCH_LIST_TASK_TYPES
    if packet.get("task_type") not in ("profile_sample_audit", "single_email_draft", "premium_pen_sales_package") and not ai_text_draft:
        # Media and other manual-scope tasks remain blocked until their own QA exists.
        return None
    if ai_text_draft and any(marker in str(draft_meta.get("text") or "").upper() for marker in ("[NEEDS SOURCE]",)):
        # Unverified AI drafts cannot be submitted even with approval.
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
            if packet.get("task_type") in RESEARCH_LIST_TASK_TYPES:
                blockers = _research_list_submission_problems({**packet, "status": packet.get("status")})
                checks = [b for b in blockers] or ["Research list ready: owner may submit after approval"]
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
            try:
                await generate_ai_drafts_for_claimed_work()
            except Exception as exc:
                collab_state["last_ai_error"] = str(exc)[:300]
            await asyncio.sleep(POLL_SECONDS)
        else:
            state.update({'state': 'paused', 'error': None, 'mode': 'paused by owner controls'})
            await asyncio.sleep(60)


# Statuses in bounty_bid_attempts that mean a bid exists or blocks a new one
# (matches the manual-bid and ready-queue duplicate guards, plus screened-bid "blocked").
BID_HOLDING_STATUSES = ("active", "pending", "manual_pending", "stale", "blocked",
                        "submitted", "accepted", "claiming", "in_progress", "hired")


def _bounty_is_expired(value, now_utc=None) -> bool:
    """True only when expires_at parses and is <= now (UTC). Empty/unparseable -> False."""
    if value in (None, ""):
        return False
    now_utc = now_utc or datetime.now(timezone.utc)
    try:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            n = float(value)
            if n > 10_000_000_000:
                n /= 1000
            exp = datetime.fromtimestamp(n, tz=timezone.utc)
        else:
            import re as _re_exp
            text = str(value).strip()
            if _re_exp.fullmatch(r"\d+(\.\d+)?", text):
                return _bounty_is_expired(float(text), now_utc)
            exp = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if exp.tzinfo is None:
                exp = exp.replace(tzinfo=timezone.utc)
        return exp <= now_utc
    except (TypeError, ValueError, OSError, OverflowError):
        return False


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
    # Full bid map (no LIMIT) so every recorded bid is recognised, not only the 10 most recent.
    # bounty_bid_attempts.bounty_id is the PRIMARY KEY, so there is at most one row per Bounty;
    # if that ever changes, a bid-holding status wins over a non-holding one.
    bid_status_by_id: dict[str, str] = {}
    try:
        for r in conn.execute("SELECT bounty_id, status FROM bounty_bid_attempts").fetchall():
            key = str(r["bounty_id"])
            st = str(r["status"] or "")
            prev = bid_status_by_id.get(key)
            if prev is None or (prev not in BID_HOLDING_STATUSES and st in BID_HOLDING_STATUSES):
                bid_status_by_id[key] = st
    except sqlite3.OperationalError:
        pass
    conn.close()
    now_utc = datetime.now(timezone.utc)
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
        bid_status = bid_status_by_id.get(str(item.get("bounty_id")))
        item["bid_status"] = bid_status
        item["has_bid"] = bid_status in BID_HOLDING_STATUSES
        item["is_expired"] = _bounty_is_expired(item.get("expires_at"), now_utc)
        item["is_biddable"] = not item["has_bid"] and not item["is_expired"]
        items.append(item)
    # Mutually exclusive buckets: expired first, then already bid, then unbid & open.
    list_counts = {
        "open_saved": int(total),
        "listed": len(items),
        "unbid_active": sum(1 for i in items if i["is_biddable"]),
        "already_bid": sum(1 for i in items if i["has_bid"] and not i["is_expired"]),
        "expired": sum(1 for i in items if i["is_expired"]),
        "already_bid_total": sum(1 for i in items if i["has_bid"]),
    }
    return {
        "agent": {k: v for k, v in state.items() if k not in ("readiness", "claim_url")},
        "list_counts": list_counts,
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
#mbSelect{max-width:100%;width:100%;box-sizing:border-box}
input,textarea,select{max-width:100%;box-sizing:border-box}
#rqTable td{overflow-wrap:anywhere}
</style></head><body>
<h1>TaskOps Worker — Bounty</h1>
<p><a href="/tasks">← Taskmarket scout</a> · <a href="/">Main operations dashboard</a></p>
<div class="card"><div id="summary">Connecting to Bounty…</div><p><button id="scan">Scan now</button> <span id="scanmsg" class="muted"></span></p><div id="claim"></div></div>
<div class="card" id="manualBidCard"><h2>Owner-reviewed manual bid (up to $250)</h2>
<p class="muted">Automatic bidding stays capped at <strong>$100</strong> per bid. Manual bids you review yourself may be up to <strong>$250</strong>. Nothing is bid on page load or during a scan: a manual bid is sent only when you click the button below, sign in as owner, and confirm your review.</p>
<label style="display:block"><input id="showAllBounties" type="checkbox"> Show already-bid &amp; expired</label>
<p id="bountyListCounts" class="muted">Unbid &amp; open: — | Already bid: — | Expired: —</p>
<label>Open Bounty <select id="mbSelect"><option value="">— choose a saved open Bounty or enter an ID —</option></select></label><br>
<label>Bounty ID <input id="mbId" type="text" maxlength="128" autocomplete="off"></label>
<label>Bid amount (USD) <input id="mbAmount" type="number" min="0.01" max="250" step="0.01"></label><br>
<label>Bid note (optional) <textarea id="mbNote" rows="2" maxlength="1500" style="width:100%"></textarea></label>
<label style="display:block"><input id="mbReviewed" type="checkbox"> I reviewed this Bounty, its acceptance criteria, and this bid amount.</label>
<label style="display:block"><input id="mbEvidence" type="checkbox"> Research-list tasks only: I checked that I can deliver source-linked evidence for every entry.</label>
<p><button id="mbSubmit" type="button">Place owner-reviewed manual bid</button> <span id="mbStatus" class="muted"></span></p></div>
<div class="card" id="readyQueueCard"><h2>Ready-to-Bid Queue</h2>
<p class="muted">Owner-approved bids for deliverables that are already built. The worker submits a queued bid only when auto-bidding is on, the listing version is unchanged, no earlier bid exists, the safety caps allow it, and all four reviewers pass on the live listing: Avery (fit), Blake (rules &amp; window), Cameron (pricing &amp; lowball guard) and Devon (proof &amp; deliverable). Automatic bids stay capped at <strong>$100</strong>. Adding or removing a queued item never contacts trybounty.ai.</p>
<div id="rqCounts" class="muted">Loading queue counts…</div>
<p><button id="rqLoad" type="button">Owner: load queue details</button> <span id="rqStatus" class="muted"></span></p>
<div style="overflow-x:auto"><table id="rqTable" hidden><thead><tr><th>Bounty</th><th>Bid</th><th>Status</th><th>QA</th><th>Updated</th><th></th></tr></thead><tbody id="rqRows"></tbody></table></div>
<details><summary>Owner: queue a ready bid</summary>
<label>Bounty ID <input id="rqId" type="text" maxlength="128" autocomplete="off"></label>
<label>Reviewed version <input id="rqVersion" type="number" min="1" step="1" style="width:6em"></label>
<label>Bid amount (USD) <input id="rqAmount" type="number" min="5" max="100" step="0.01" style="width:7em"></label><br>
<label>Bid note <textarea id="rqNote" rows="3" maxlength="1500" style="width:100%"></textarea></label>
<label>Deliverable summary <textarea id="rqSummary" rows="2" maxlength="1000" style="width:100%"></textarea></label>
<label style="display:block"><input id="rqReady" type="checkbox"> The deliverable is built and checked, and I approve this bid note and amount.</label>
<p><button id="rqAdd" type="button">Queue ready bid</button></p></details></div>
<div class="card"><h2>Accepted assignments</h2><p class="muted">Tracks work actually hired to this agent. Read-only; no submissions are sent automatically.</p><div id="work"></div></div>
<div class="card"><h2>Open paid work</h2><p id="openWorkFilterNote" class="muted">Showing only unbid, unexpired Bounties. Tick “Show already-bid &amp; expired” above to see the rest.</p><div style="overflow-x:auto"><table><thead><tr><th>Score</th><th>Opportunity</th><th>Budget / payout guide</th><th>Delivery</th><th>Assessment</th></tr></thead><tbody id="rows"></tbody></table></div></div>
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
async function ownerAuth(){
 if(!ownerToken){
  const password=window.prompt('Enter your owner-control password:');
  if(!password)throw new Error('Owner authorization cancelled.');
  const login=await fetch('/api/owner/login',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({password})});
  const loginData=await login.json();
  if(!login.ok)throw new Error(loginData.detail||'Owner login failed.');
  ownerToken=loginData.token;localStorage.setItem('ai_hq_owner_token',ownerToken);
 }
}
async function saveResearchList(bountyId,content,reviewed,button,statusEl){
 button.disabled=true;statusEl.textContent='Saving…';
 try{
  await ownerAuth();
  const body=content.trim()?{content:content,owner_reviewed:reviewed}:{owner_reviewed:reviewed};
  const response=await fetch('/api/bounty/work/'+encodeURIComponent(bountyId)+'/draft',{method:'PUT',headers:{'Authorization':'Bearer '+ownerToken,'Content-Type':'application/json'},body:JSON.stringify(body)});
  const data=await response.json();
  if(!response.ok){if(response.status===401){ownerToken='';localStorage.removeItem('ai_hq_owner_token');}const d=data.detail;throw new Error(typeof d==='string'?d:(d&&d.problems?d.problems.join(' '):(d&&d.message)||'Save failed.'));}
  statusEl.textContent='Saved ('+String(data.status||'').replaceAll('_',' ')+'). '+((data.submission_blockers||[]).length?'Blocked: '+data.submission_blockers.join(' '):'Ready for owner-approved submit.');
  await refresh();
 }catch(e){statusEl.textContent='Not saved: '+e.message;}
 button.disabled=false;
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
     const isResearchList=['research_list','public_name_website_list'].includes(packet.task_type);
     const researchListReady=isResearchList&&packet.status==='draft_ready_for_owner_review'&&packet.owner_review&&packet.owner_review.reviewed===true&&!packet.internal_draft.scaffold&&!packet.internal_draft.ai_generated&&!(Array.isArray(w.review_flags)&&w.review_flags.some(f=>f!=='Research list ready: owner may submit after approval'));
     if(w.status==='claimed'&&(['profile_sample_audit','single_email_draft','premium_pen_sales_package'].includes(packet.task_type)||researchListReady)){
      item.append(el('small','Submission sends this exact text to the Bounty owner. Review it above before proceeding.'));
      const submit=el('button','Submit reviewed draft');submit.type='button';
      const submitStatus=el('small','');
      submit.addEventListener('click',()=>submitApprovedDraft(w.bounty_id,submit,submitStatus));
      item.append(submit,submitStatus);
     }
    }
    if(w.status==='claimed'&&['research_list','public_name_website_list'].includes(packet.task_type)){
     const rlBox=el('details');rlBox.append(el('summary','Research list: paste source-linked evidence (owner only)'));
     if(Array.isArray(w.review_flags))for(const f of w.review_flags)rlBox.append(el('p','• '+f));
     const ta=document.createElement('textarea');ta.rows=6;ta.style.width='100%';ta.placeholder='One entry per line: Name | https://website | https://source  (CSV or JSON also accepted)';
     const lab=document.createElement('label');const cb=document.createElement('input');cb.type='checkbox';lab.append(cb,document.createTextNode(' I reviewed every entry against the acceptance criteria and its public source.'));
     const save=el('button','Save research list');save.type='button';const saveStatus=el('small','');
     save.addEventListener('click',()=>saveResearchList(w.bounty_id,ta.value,cb.checked,save,saveStatus));
     rlBox.append(ta,lab,save,saveStatus);item.append(rlBox);
    }
    item.append(el('small',packet.evidence_policy+' Deliverable: '+packet.deliverable_status+'. External submission requires owner login and a separate confirmation.'));
   }else if(w.status==='claimed'){
    item.append(el('p','Work packet not yet generated; manual review required.'));
   }
   workBox.append(item);
  }
  lastBountyData=d;renderBountyLists();
 }catch(e){document.getElementById('summary').textContent='Dashboard error: '+e;}
}
let mbBounties={};
let lastBountyData=null;
function bountyIsBiddable(b){
 if(typeof b.is_biddable==='boolean')return b.is_biddable;
 return !b.has_bid&&!b.is_expired;
}
function bountyBadgeText(b){
 const parts=[];
 if(b.has_bid)parts.push('Already bid'+(b.bid_status?' ('+b.bid_status+')':''));
 if(b.is_expired)parts.push('Expired');
 return parts.join(' · ');
}
function renderBountyLists(){
 const d=lastBountyData;if(!d)return;
 const all=d.bounties||[];
 const showAll=document.getElementById('showAllBounties').checked;
 const unbid=all.filter(bountyIsBiddable).length;
 const expired=all.filter(b=>!!b.is_expired).length;
 const bid=all.filter(b=>!!b.has_bid&&!b.is_expired).length;
 const lc=d.list_counts||{};
 document.getElementById('bountyListCounts').textContent='Unbid & open: '+(lc.unbid_active??unbid)+' | Already bid: '+(lc.already_bid??bid)+' | Expired: '+(lc.expired??expired)+(showAll?' (showing all saved open Bounties)':' (hiding already-bid and expired)');
 mbBounties={};const mbSel=document.getElementById('mbSelect');const mbPrev=mbSel.value;mbSel.replaceChildren();const mbOpt=document.createElement('option');mbOpt.value='';mbOpt.textContent='— choose a saved open Bounty or enter an ID —';mbSel.append(mbOpt);
 const body=document.getElementById('rows');body.replaceChildren();
 let shown=0;
 for(const b of all){
  const biddable=bountyIsBiddable(b);
  if(!biddable&&!showAll)continue;
  shown++;
  const tr=el('tr');mbBounties[b.bounty_id]=b;
  const mbO=document.createElement('option');mbO.value=b.bounty_id;
  mbO.textContent=(biddable?'':'['+(b.has_bid?'Already bid':'Expired')+'] ')+b.title+' ('+(b.budget_or_payout_usd===null?'no guide':'$'+Number(b.budget_or_payout_usd).toFixed(2))+')';
  if(!biddable)mbO.disabled=true;
  mbSel.append(mbO);
  tr.append(el('td',String(b.score)));
  const td=el('td');td.append(el('strong',b.title));
  if(!biddable){const badge=el('span',' '+bountyBadgeText(b));badge.className='badge';badge.style.cssText='display:inline-block;margin-left:6px;padding:1px 7px;border-radius:9px;font-size:12px;font-weight:700;background:'+(b.has_bid?'#3b5bdb':'#7a4b1d')+';color:#fff';td.append(badge);}
  td.append(el('br'));td.append(el('small',b.category+' · '+b.flow+' · v'+b.version));td.append(el('p',(b.description||'').slice(0,550)));td.append(el('small','Verification: '+(b.verification||'Not specified').slice(0,350)));tr.append(td);
  tr.append(el('td',b.budget_or_payout_usd===null?'Not published':'$'+Number(b.budget_or_payout_usd).toFixed(2)+' '+(b.payout_cents===null?'budget guide':'payout')));
  tr.append(el('td',b.delivery_window_ms?Math.round(b.delivery_window_ms/3600000)+' hours':'Not specified'));
  const assess=el('td');assess.append(el('strong',b.recommendation||'Review'));assess.append(el('p',b.rationale));for(const x of b.blockers||[]){assess.append(el('small',x));assess.append(el('br'));}tr.append(assess);body.append(tr);
 }
 if(mbPrev&&mbBounties[mbPrev]&&bountyIsBiddable(mbBounties[mbPrev]))mbSel.value=mbPrev;else mbSel.value='';
 if(!shown){const tr=el('tr');const td=el('td',all.length?'No unbid, unexpired Bounties right now. Tick “Show already-bid & expired” to see the rest.':'No open Bounties saved yet. The scanner will refresh automatically.');td.colSpan=5;tr.append(td);body.append(tr);}
}
document.getElementById('showAllBounties').addEventListener('change',renderBountyLists);
async function placeManualBid(){
 const btn=document.getElementById('mbSubmit'),st=document.getElementById('mbStatus');
 const id=document.getElementById('mbId').value.trim();const amount=document.getElementById('mbAmount').value.trim();
 const reviewed=document.getElementById('mbReviewed').checked,evidence=document.getElementById('mbEvidence').checked;
 st.textContent='';
 if(!id){st.textContent='Enter a Bounty ID.';return;}
 const n=Number(amount);
 if(!amount||!Number.isFinite(n)||n<=0||n>250){st.textContent='Enter a bid amount greater than $0 and at most $250.';return;}
 if(!reviewed){st.textContent='Tick the owner review checkbox before placing a manual bid.';return;}
 if(!window.confirm('Place a manual bid of $'+n.toFixed(2)+' on Bounty '+id+'? This sends a bid to trybounty.ai.'))return;
 btn.disabled=true;st.textContent='Authorizing…';
 try{
  await ownerAuth();
  const b=mbBounties[id];
  const body={bounty_id:id,amount_usd:amount,owner_reviewed:true,evidence_confirmed:evidence};
  const note=document.getElementById('mbNote').value.trim();if(note)body.note=note;
  if(b&&b.version)body.expected_version=b.version;
  const response=await fetch('/api/bounty/bids/manual',{method:'POST',headers:{'Authorization':'Bearer '+ownerToken,'Content-Type':'application/json'},body:JSON.stringify(body)});
  const data=await response.json().catch(()=>({}));
  if(!response.ok){if(response.status===401){ownerToken='';localStorage.removeItem('ai_hq_owner_token');}const d=data.detail;throw new Error(typeof d==='string'?d:(d&&d.message)||('Request failed ('+response.status+')'));}
  st.textContent='Manual bid placed: $'+Number(data.amount_usd).toFixed(2)+' ('+(data.status||'active')+').';
  document.getElementById('mbReviewed').checked=false;document.getElementById('mbEvidence').checked=false;
  await refresh();
 }catch(e){st.textContent='Not bid: '+e.message;}
 btn.disabled=false;
}
document.getElementById('mbSubmit').addEventListener('click',placeManualBid);
async function rqCounts(){
 try{const r=await fetch('/api/command-center/summary');const d=await r.json();const q=d.ready_queue||{};
 document.getElementById('rqCounts').textContent=['queued','blocked','stale','active','error'].map(k=>k+': '+(q[k]||0)).join(' · ')+(q.last_run_at?' · last run '+new Date(q.last_run_at).toLocaleString():'')+(q.halt_reason?' · '+q.halt_reason:'');
 }catch(e){document.getElementById('rqCounts').textContent='Queue counts unavailable.';}
}
rqCounts();
function rqMsg(t){document.getElementById('rqStatus').textContent=t;}
async function rqApi(path,method,body){
 await ownerAuth();
 const opt={method:method,headers:{'Authorization':'Bearer '+ownerToken,'Content-Type':'application/json'}};
 if(body)opt.body=JSON.stringify(body);
 const r=await fetch(path,opt);const d=await r.json().catch(()=>({}));
 if(!r.ok){if(r.status===401){ownerToken='';localStorage.removeItem('ai_hq_owner_token');}const x=d.detail;throw new Error(typeof x==='string'?x:(x&&x.message?x.message+((x.reasons||[]).length?' '+x.reasons.join(' '):''):'Request failed ('+r.status+')'));}
 return d;
}
async function rqLoad(){
 rqMsg('Loading…');
 try{
  const d=await rqApi('/api/bounty/ready-queue','GET');
  const tb=document.getElementById('rqRows');tb.replaceChildren();
  for(const it of d.items||[]){
   const tr=el('tr');
   tr.append(el('td',(it.title||'')+' ('+it.bounty_id+', v'+(it.bounty_version??'?')+')'));
   tr.append(el('td',it.payout_usd===null?'—':'$'+Number(it.payout_usd).toFixed(2)));
   tr.append(el('td',it.status+(it.error?' — '+it.error:'')));
   const qa=it.qa||{};const parts=['avery_fit','blake_rules','cameron_pricing','devon_proof'].map(k=>k.split('_')[0]+': '+(qa[k]?(qa[k].passed?'pass':'fail'):'—'));
   const qtd=el('td',parts.join(', '));if((qa.reasons||[]).length)qtd.append(el('div',qa.reasons.join(' ')));tr.append(qtd);
   tr.append(el('td',it.updated_at?new Date(it.updated_at).toLocaleString():''));
   const act=el('td','');
   if(it.status!=='active'){const b=el('button','Remove');b.type='button';b.onclick=async()=>{if(!window.confirm('Remove queued ready bid for '+it.bounty_id+'?'))return;try{await rqApi('/api/bounty/ready-queue/'+encodeURIComponent(it.bounty_id),'DELETE');await rqLoad();await rqCounts();}catch(e){rqMsg('Not removed: '+e.message);}};act.append(b);}
   tr.append(act);tb.append(tr);
  }
  document.getElementById('rqTable').hidden=false;rqMsg((d.items||[]).length?'':'Queue is empty.');
 }catch(e){rqMsg('Not loaded: '+e.message);}
}
document.getElementById('rqLoad').addEventListener('click',rqLoad);
document.getElementById('rqAdd').addEventListener('click',async()=>{
 rqMsg('');
 const id=document.getElementById('rqId').value.trim();const v=document.getElementById('rqVersion').value.trim();const amt=document.getElementById('rqAmount').value.trim();
 if(!id||!v||!amt){rqMsg('Enter the Bounty ID, reviewed version, and bid amount.');return;}
 if(!document.getElementById('rqReady').checked){rqMsg('Confirm the deliverable is ready and you approve the bid.');return;}
 try{
  await rqApi('/api/bounty/ready-queue','POST',{bounty_id:id,bounty_version:Number(v),amount_usd:amt,note:document.getElementById('rqNote').value,deliverable_summary:document.getElementById('rqSummary').value,deliverable_ready:true});
  rqMsg('Queued. It will be submitted only when the worker live checks pass.');await rqLoad();await rqCounts();
 }catch(e){rqMsg('Not queued: '+e.message);}
});
document.getElementById('mbSelect').addEventListener('change',(e)=>{const b=mbBounties[e.target.value];if(!b)return;document.getElementById('mbId').value=b.bounty_id;if(b.budget_or_payout_usd!==null&&b.budget_or_payout_usd!==undefined&&Number(b.budget_or_payout_usd)<=250)document.getElementById('mbAmount').value=Number(b.budget_or_payout_usd).toFixed(2);});
document.getElementById('scan').addEventListener('click',async()=>{const m=document.getElementById('scanmsg');m.textContent='Scanning…';try{await fetch('/api/bounty/scan',{method:'POST'});await refresh();m.textContent='Scan complete.';}catch(e){m.textContent='Scan failed: '+e;}});
refresh();setInterval(refresh,15000);
</script></body></html>"""


# ---------------------------------------------------------------------------
# AI deliverable drafting + internal collaboration intake (owner review only).
# Drafts are never submitted automatically; submission still requires the
# authenticated owner approval flow in api_submit_bounty_work.
# ---------------------------------------------------------------------------
import hmac
from control_plane import _valid_token as _owner_token_valid

AI_DRAFT_TASK_TYPE = "ai_deliverable_draft"
COLLAB_KINDS = ("proposal", "delivery_plan", "deliverable_draft")
_ai_draft_attempts: dict[str, dict] = {}
collab_state: dict[str, Any] = {"drafts_received": 0, "last_received_at": None, "ai_drafts_created": 0, "last_ai_draft_at": None, "last_ai_error": None}


def _env_lookup(*names: str) -> str:
    for name in names:
        value = os.getenv(name, "").strip()
        if value:
            return value
    lowered = {k.lower(): v for k, v in os.environ.items()}
    for name in names:
        value = str(lowered.get(name.lower(), "") or "").strip()
        if value:
            return value
    return ""


def _bounty_openai_enabled() -> bool:
    return os.getenv("OPENAI_API_ENABLED", "false").strip().lower() in ("1", "true", "yes", "on")


def bounty_ai_providers() -> dict:
    return {
        "openrouter": bool(_env_lookup("OPENROUTER_API_KEY", "Open_key_free")),
        "gemini": bool(_env_lookup("GEMINI_API_KEY", "Gemini_api_key")),
        "openai": bool(_env_lookup("OPENAI_API_KEY")) and _bounty_openai_enabled(),
    }


def _strip_json_fence(text: str) -> str:
    text = str(text or "").strip()
    fence = chr(96) * 3
    if text.startswith(fence):
        text = text[len(fence):]
        if text[:4].lower() == "json":
            text = text[4:]
        if text.rstrip().endswith(fence):
            text = text.rstrip()[: -len(fence)]
    return text.strip()


def _parse_ai_draft(raw: str) -> dict:
    text = _strip_json_fence(raw)
    try:
        obj = json.loads(text)
    except (TypeError, ValueError):
        start, end = text.find("{"), text.rfind("}")
        obj = None
        if start >= 0 and end > start:
            try:
                obj = json.loads(text[start:end + 1])
            except ValueError:
                obj = None
        if obj is None:
            # Accept a plain-text deliverable if the model ignored JSON.
            if len(text) >= 200 and not text.startswith("{"):
                obj = {"deliverable_text": text, "qa_checklist": ["Owner must verify the draft against the acceptance criteria."]}
            else:
                raise ValueError("AI draft output was not valid JSON")
    if not isinstance(obj, dict):
        raise ValueError("AI draft output was not a JSON object")
    body = obj.get("deliverable_text") or obj.get("text") or obj.get("draft")
    if not isinstance(body, str) or len(body.strip()) < 100:
        raise ValueError("AI draft was empty or too short")
    qa = obj.get("qa_checklist") or obj.get("qa") or []
    if isinstance(qa, str):
        qa = [qa]
    qa = [str(x)[:300] for x in qa if str(x).strip()][:12] if isinstance(qa, list) else []
    if not qa:
        qa = ["Owner must verify the draft against the acceptance criteria."]
    limitations = obj.get("limitations") or []
    if isinstance(limitations, str):
        limitations = [limitations]
    limitations = [str(x)[:300] for x in limitations if str(x).strip()][:10] if isinstance(limitations, list) else []
    return {"text": body.strip()[:40000], "qa": qa, "limitations": limitations}


async def _draft_text_with_fallback(prompt: str, order=("openrouter", "gemini", "openai")) -> tuple[str, str, list]:
    """Return (provider, raw_text, attempts). Raises RuntimeError if every provider fails."""
    from openai import AsyncOpenAI
    providers = bounty_ai_providers()
    attempts: list = []
    for provider in order:
        if not providers.get(provider):
            attempts.append({"provider": provider, "skipped": "missing_key_or_disabled"})
            continue
        try:
            if provider == "openrouter":
                model = os.getenv("OPENROUTER_MODEL", "openrouter/free").strip() or "openrouter/free"
                async with AsyncOpenAI(api_key=_env_lookup("OPENROUTER_API_KEY", "Open_key_free"), base_url="https://openrouter.ai/api/v1", timeout=90, max_retries=0) as c:
                    reply = await c.chat.completions.create(model=model, messages=[{"role": "user", "content": prompt}], max_tokens=3500)
                raw = (reply.choices[0].message.content or "") if reply.choices else ""
            elif provider == "gemini":
                model = os.getenv("GEMINI_MODEL", "gemini-3.1-flash-lite").strip() or "gemini-3.1-flash-lite"
                async with httpx.AsyncClient(timeout=90, headers={"x-goog-api-key": _env_lookup("GEMINI_API_KEY", "Gemini_api_key")}) as h:
                    res = await h.post("https://generativelanguage.googleapis.com/v1beta/models/" + model + ":generateContent",
                                       json={"contents": [{"parts": [{"text": prompt}]}], "generationConfig": {"maxOutputTokens": 3500}})
                    res.raise_for_status()
                    parts = ((res.json().get("candidates") or [{}])[0].get("content") or {}).get("parts") or []
                raw = "".join(p.get("text", "") for p in parts if not p.get("thought"))
            else:
                model = os.getenv("OPENAI_MODEL", "gpt-5-mini")
                async with AsyncOpenAI(api_key=_env_lookup("OPENAI_API_KEY"), timeout=90, max_retries=0) as c:
                    resp = await c.responses.create(model=model, input=prompt, max_output_tokens=3500)
                raw = resp.output_text or ""
            if not str(raw).strip():
                raise ValueError("empty response")
            return provider, str(raw), attempts
        except Exception as exc:
            attempts.append({"provider": provider, "error": (str(exc) or type(exc).__name__)[:200]})
    raise RuntimeError("No AI provider produced a draft: " + json.dumps(attempts)[:600])


def _draft_prompt(title: str, description: str, verification: str, task_type: str) -> str:
    return (
        "You are preparing an INTERNAL DRAFT deliverable for a freelance Bounty assignment. The draft will be "
        "reviewed by the human owner before anything is submitted. Rules: follow the buyer brief and every "
        "acceptance/verification criterion; do not contact anyone; do not invent facts, sources, URLs, statistics, "
        "testimonials, credentials, or completed actions. If the task needs external research you cannot verify, "
        "produce the deliverable structure and clearly mark each unverified item as [NEEDS SOURCE] instead of guessing. "
        "Do not include placeholders like [Your Name] unless the brief requires them.\n"
        "Return ONLY a JSON object with keys: deliverable_text (string, the complete draft), qa_checklist (array of "
        "strings mapping the draft to each acceptance criterion), limitations (array of strings).\n\n"
        f"TASK TYPE: {task_type}\nTITLE: {title}\n\nDESCRIPTION:\n{description}\n\nVERIFICATION / ACCEPTANCE CRITERIA:\n{verification or '(none provided)'}"
    )


def _ensure_collab_schema(conn) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS bounty_collab_drafts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        bounty_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        source TEXT,
        title TEXT,
        content TEXT NOT NULL,
        provider TEXT,
        status TEXT NOT NULL DEFAULT 'pending_owner_review',
        created_at TEXT NOT NULL
    )""")
    conn.execute("CREATE INDEX IF NOT EXISTS idx_bounty_collab_bounty ON bounty_collab_drafts(bounty_id, kind)")
    conn.commit()


def _collab_drafts_for(conn, bounty_ids: list[str]) -> dict:
    if not bounty_ids:
        return {}
    _ensure_collab_schema(conn)
    marks = ",".join("?" for _ in bounty_ids)
    rows = conn.execute(
        f"SELECT id,bounty_id,kind,source,title,content,provider,status,created_at FROM bounty_collab_drafts WHERE bounty_id IN ({marks}) ORDER BY id DESC",
        tuple(bounty_ids),
    ).fetchall()
    grouped: dict = {}
    for row in rows:
        grouped.setdefault(row["bounty_id"], []).append(dict(row))
    return grouped


def collaboration_authorized(request: Request) -> None:
    """Allow a shared collaboration secret, or the owner password / owner session token."""
    shared = os.getenv("COLLABORATION_SECRET", "").strip()
    owner = os.getenv("OWNER_CONTROL_PASSWORD", "").strip()
    supplied = []
    for header in ("x-collaboration-token", "x-owner-password"):
        value = request.headers.get(header, "").strip()
        if value:
            supplied.append(value)
    auth = request.headers.get("authorization", "")
    bearer = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    if bearer:
        supplied.append(bearer)
    if not shared and not owner:
        raise HTTPException(503, "Collaboration intake is not configured. Set COLLABORATION_SECRET or OWNER_CONTROL_PASSWORD.")
    for value in supplied:
        if shared and hmac.compare_digest(value, shared):
            return
        if owner and hmac.compare_digest(value, owner):
            return
    if owner and bearer and _owner_token_valid(bearer, owner):
        return
    raise HTTPException(401, "Collaboration token required.")


async def generate_ai_drafts_for_claimed_work(limit: int = 3) -> dict:
    """Draft deliverables with AI for claimed assignments that have no template draft."""
    if os.getenv("BOUNTY_AI_DRAFTS_ENABLED", "true").strip().lower() not in ("1", "true", "yes", "on"):
        return {"enabled": False, "drafted": 0}
    if not any(bounty_ai_providers().values()):
        return {"enabled": True, "drafted": 0, "reason": "no AI provider configured"}
    retry_seconds = max(1800, int(os.getenv("BOUNTY_AI_DRAFT_RETRY_SECONDS", "21600")))
    max_attempts = max(1, int(os.getenv("BOUNTY_AI_DRAFT_MAX_ATTEMPTS", "3")))
    conn = _db()
    _ensure_work_queue_schema(conn)
    rows = conn.execute(
        "SELECT bounty_id,title,description,verification,work_packet_json FROM bounty_work_queue WHERE status='claimed' ORDER BY COALESCE(payout_cents,0) DESC"
    ).fetchall()
    conn.close()
    drafted = 0
    now_ts = datetime.now(timezone.utc).timestamp()
    for row in rows:
        if drafted >= limit:
            break
        try:
            packet = json.loads(row["work_packet_json"] or "null")
        except (TypeError, ValueError):
            packet = None
        if not isinstance(packet, dict):
            continue
        # Any claimed assignment without a template draft is eligible, including
        # tasks that need manual scope review; the owner still approves everything.
        if packet.get("internal_draft"):
            continue
        if packet.get("task_type") in RESEARCH_LIST_TASK_TYPES:
            # Never let a model invent businesses, brands, or URLs for research lists.
            continue
        if packet.get("owner_rejected_ai_draft"):
            continue
        attempt = _ai_draft_attempts.get(row["bounty_id"], {"count": 0, "last": 0.0})
        if attempt["count"] >= max_attempts or now_ts - attempt["last"] < (retry_seconds if attempt["count"] else 0):
            continue
        attempt = {"count": attempt["count"] + 1, "last": now_ts}
        _ai_draft_attempts[row["bounty_id"]] = attempt
        verification = row["verification"] or ""
        try:
            provider, raw, attempts = await _draft_text_with_fallback(
                _draft_prompt(row["title"] or "", row["description"] or "", verification, str(packet.get("task_type") or "")))
            parsed = _parse_ai_draft(raw)
        except Exception as exc:
            collab_state["last_ai_error"] = str(exc)[:300]
            continue
        packet["internal_draft"] = {
            "format": "plain_text_document",
            "text": parsed["text"],
            "basis": "AI-generated draft from the buyer brief and acceptance criteria; unverified items must be checked by the owner.",
            "qa": parsed["qa"],
            "limitations": parsed["limitations"],
            "generated_by": provider,
            "ai_generated": True,
            "generated_at": utcnow(),
        }
        packet["status"] = "draft_ready_for_owner_review"
        packet["deliverable_status"] = "draft_created"
        packet["draft_source"] = "ai:" + provider
        packet["owner_approval_required"] = True
        packet["submission_enabled"] = False
        conn = _db()
        conn.execute("UPDATE bounty_work_queue SET work_packet_json=? WHERE bounty_id=? AND status='claimed'",
                     (json.dumps(packet, default=str), row["bounty_id"]))
        conn.commit()
        conn.close()
        drafted += 1
        collab_state["ai_drafts_created"] += 1
        collab_state["last_ai_draft_at"] = utcnow()
    return {"enabled": True, "drafted": drafted}


def _preserve_existing_draft(existing_json: str | None, packet: dict | None) -> dict | None:
    """Keep an AI or collaborator draft (and owner review decisions) across work-queue resyncs."""
    if not isinstance(packet, dict) or not existing_json:
        return packet
    try:
        existing = json.loads(existing_json)
    except (TypeError, ValueError):
        return packet
    if not isinstance(existing, dict):
        return packet
    fresh_is_scaffold = (
        packet.get("task_type") in RESEARCH_LIST_TASK_TYPES
        and isinstance(packet.get("internal_draft"), dict)
        and bool(packet["internal_draft"].get("scaffold"))
    )
    existing_draft = existing.get("internal_draft")
    keep_existing = isinstance(existing_draft, dict) and (
        not packet.get("internal_draft")
        # A fresh research-list scaffold must not wipe supplied evidence or an earlier AI draft.
        or (fresh_is_scaffold and not existing_draft.get("scaffold"))
    )
    if keep_existing:
        for key in ("internal_draft", "status", "deliverable_status", "draft_source", "research_list_evidence"):
            if key in existing:
                packet[key] = existing[key]
    for key in ("owner_review", "owner_rejected_ai_draft", "research_list_history"):
        if key in existing and key not in packet:
            packet[key] = existing[key]
    return packet


@router.post("/api/bounty/collaborate")
async def api_bounty_collaborate(request: Request):
    """Internal collaboration intake: store drafted proposals / delivery plans for owner review.

    Never places bids, contacts buyers, or submits work.
    """
    collaboration_authorized(request)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(400, "A JSON body is required.")
    drafts = body.get("drafts") if isinstance(body, dict) and isinstance(body.get("drafts"), list) else [body]
    if not drafts or len(drafts) > 20:
        raise HTTPException(400, "Send between 1 and 20 drafts.")
    cleaned = []
    for item in drafts:
        if not isinstance(item, dict):
            raise HTTPException(400, "Each draft must be an object.")
        bounty_id = str(item.get("bounty_id") or "").strip()
        kind = str(item.get("kind") or "proposal").strip().lower()
        content = item.get("content", item.get("text"))
        if not bounty_id or len(bounty_id) > 100:
            raise HTTPException(400, "Each draft needs a bounty_id.")
        if kind not in COLLAB_KINDS:
            raise HTTPException(400, "kind must be one of: " + ", ".join(COLLAB_KINDS))
        if not isinstance(content, str) or len(content.strip()) < 20:
            raise HTTPException(400, "Each draft needs content of at least 20 characters.")
        cleaned.append({
            "bounty_id": bounty_id, "kind": kind,
            "source": str(item.get("source") or "autonomous-company")[:100],
            "title": str(item.get("title") or "")[:300],
            "content": content.strip()[:20000],
            "provider": str(item.get("provider") or "")[:100],
        })
    conn = _db()
    _ensure_collab_schema(conn)
    stored = []
    for item in cleaned:
        # Replace an earlier draft of the same kind from the same source so the queue stays small.
        conn.execute("DELETE FROM bounty_collab_drafts WHERE bounty_id=? AND kind=? AND source=? AND status='pending_owner_review'",
                     (item["bounty_id"], item["kind"], item["source"]))
        cur = conn.execute(
            "INSERT INTO bounty_collab_drafts(bounty_id,kind,source,title,content,provider,status,created_at) VALUES(?,?,?,?,?,?, 'pending_owner_review', ?)",
            (item["bounty_id"], item["kind"], item["source"], item["title"], item["content"], item["provider"], utcnow()),
        )
        stored.append({"id": cur.lastrowid, "bounty_id": item["bounty_id"], "kind": item["kind"]})
    conn.commit()
    conn.close()
    collab_state["drafts_received"] += len(stored)
    collab_state["last_received_at"] = utcnow()
    # research_list: a collaborator deliverable_draft may populate the evidence packet, but it stays
    # unreviewed (never owner-reviewed, never submitted) until the owner reviews it.
    attached = []
    for item, meta in zip(cleaned, stored):
        if item["kind"] != "deliverable_draft":
            continue
        packet, err = _load_claimed_research_list(item["bounty_id"])
        if err:
            continue
        if (packet.get("owner_review") or {}).get("reviewed") is True:
            attached.append({"bounty_id": item["bounty_id"], "attached": False, "reason": "owner already reviewed current evidence"})
            continue
        packet, problems = _apply_research_list_evidence(packet, {"content": item["content"]}, "collaborator:" + item["source"], False)
        if problems:
            attached.append({"bounty_id": item["bounty_id"], "attached": False, "problems": problems[:10]})
            continue
        _save_packet(item["bounty_id"], packet)
        attached.append({"bounty_id": item["bounty_id"], "attached": True, "status": packet.get("status")})
    research_list_result = {"research_list_evidence": attached} if attached else {}
    return {"ok": True, "stored": stored, "status": "pending_owner_review", **research_list_result,
            "authority": "Stored for owner review only; no bid, message, or submission was made."}


@router.get("/api/bounty/collaborate")
def api_bounty_collaboration_feed(limit: int = 50):
    """Read-only feed: open Bounty opportunities, active bids, assignments, and collaboration drafts."""
    status = bounty_status(limit)
    work = bounty_work_queue(limit)
    conn = _db()
    _ensure_collab_schema(conn)
    rows = conn.execute(
        "SELECT id,bounty_id,kind,source,title,provider,status,created_at FROM bounty_collab_drafts ORDER BY id DESC LIMIT 200"
    ).fetchall()
    conn.close()
    drafts = [dict(r) for r in rows]
    drafted_keys = {d["bounty_id"] + ":" + d["kind"] for d in drafts}
    opportunities = [{
        "bounty_id": b.get("bounty_id"), "title": b.get("title"), "status": b.get("status"),
        "budget_or_payout_usd": b.get("budget_or_payout_usd"), "score": b.get("score"),
        "recommendation": b.get("recommendation"), "blockers": b.get("blockers"),
        "has_proposal_draft": (str(b.get("bounty_id")) + ":proposal") in drafted_keys,
    } for b in status.get("bounties", [])]
    active_bids = [{
        "bounty_id": b.get("bounty_id"), "title": b.get("title"), "status": b.get("status"),
        "payout_usd": round(b["payout_cents"] / 100, 2) if b.get("payout_cents") is not None else None,
        "has_delivery_plan": (str(b.get("bounty_id")) + ":delivery_plan") in drafted_keys,
    } for b in status.get("bid_history", [])]
    return {
        "open_opportunities": opportunities,
        "recent_bids": active_bids,
        "assignments": [{k: a.get(k) for k in ("bounty_id", "title", "status", "payout_usd", "review_flags")} for a in work.get("assignments", [])],
        "drafts": drafts,
        "collaboration": dict(collab_state),
        "ai_providers": bounty_ai_providers(),
        "mode": "read-only feed; drafts are owner-review only",
    }


@router.get("/api/bounty/collaborate/drafts")
def api_bounty_collaboration_drafts(bounty_id: str | None = None, limit: int = 50):
    conn = _db()
    _ensure_collab_schema(conn)
    if bounty_id:
        rows = conn.execute("SELECT * FROM bounty_collab_drafts WHERE bounty_id=? ORDER BY id DESC LIMIT ?", (bounty_id, max(1, min(200, limit)))).fetchall()
    else:
        rows = conn.execute("SELECT * FROM bounty_collab_drafts ORDER BY id DESC LIMIT ?", (max(1, min(200, limit)),)).fetchall()
    conn.close()
    return {"drafts": [dict(r) for r in rows], "mode": "owner-review only"}


# ---------------------------------------------------------------------------
# research_list: bounded public-source name/website lists (e.g. "Find 20 ...").
# The system only builds an honest scaffold. Real entries must be supplied by the
# owner or a collaborator with public source URLs, and the owner must review them
# before the existing owner-authenticated, approved=true submit endpoint accepts them.
# ---------------------------------------------------------------------------
import csv as _csv
import io as _io
from urllib.parse import urlparse as _urlparse

RESEARCH_LIST_TASK_TYPES = ("research_list", "public_name_website_list")  # legacy name kept for stored packets
RESEARCH_LIST_MAX_ENTRIES = 30
_RL_PLACEHOLDER_RE = None


def _research_list_expected_count(title: str, description: str, verification: str) -> int | None:
    import re
    text = (str(title) + " " + str(description) + " " + str(verification)).lower()
    counts = [int(x) for x in re.findall(
        r"\b(\d{1,2})\s+(?:(?:distinct|unique|small|local|public|qualified|potential)\s+){0,3}(?:brands?|businesses|companies|organizations|entries|items)\b",
        text,
    )]
    counts = [c for c in counts if 1 <= c <= RESEARCH_LIST_MAX_ENTRIES]
    return max(counts) if counts else None


def _research_list_scaffold(title: str, expected_count: int | None, checklist: list) -> dict:
    n = expected_count or 1
    lines = [
        "RESEARCH LIST: OWNER/COLLABORATOR SOURCE-LINKED EVIDENCE REQUIRED",
        "",
        "Assignment: " + str(title),
        "This scaffold contains no researched entries. No business, brand, website, or contact detail was generated.",
        "Supply verified rows (name + official website + public source URL) through the owner draft endpoint.",
        "",
        "Required entries: " + (str(expected_count) if expected_count else "as stated in the acceptance checklist"),
        "Acceptance checklist:",
    ]
    lines += ["- " + str(c) for c in (checklist or [])]
    lines += ["", "Rows:"]
    lines += [f"{i}. [NEEDS SOURCE] name | website | source URL" for i in range(1, n + 1)]
    lines += ["", "STATUS: awaiting source-linked evidence and owner review. Do not submit this scaffold."]
    return {
        "format": "research_list_scaffold",
        "text": "\n".join(lines),
        "basis": "Scaffold only; no entries, URLs, or contact details were generated.",
        "qa": ["Scaffold lists required fields only.", "No entries were invented."],
        "scaffold": True,
        "items": [],
    }


def _rl_has_placeholder(value: str) -> bool:
    import re
    return bool(re.search(
        r"(\[\s*tbd\s*\]|\btbd\b|\btodo\b|placeholder|\[insert|\[your\b|needs[ _-]?source|lorem ipsum|\bxxx+\b|\bn/?a\b)",
        str(value or ""), re.I))


def _rl_clean_url(value: Any) -> str | None:
    url = str(value or "").strip().rstrip(".,;)")
    if not url:
        return None
    if not url.lower().startswith(("http://", "https://")):
        return None
    try:
        host = (_urlparse(url).hostname or "").lower()
    except ValueError:
        return None
    if "." not in host or host in ("example.com", "www.example.com", "example.org", "www.example.org", "localhost"):
        return None
    if host.endswith((".example", ".invalid", ".test", ".localhost")):
        return None
    return url


def _rl_item(raw: dict) -> dict:
    lower = {str(k).strip().lower(): v for k, v in raw.items()}

    def pick(*names):
        for n in names:
            if lower.get(n) not in (None, ""):
                return lower[n]
        return ""
    name = pick("name", "business name", "business_name", "brand", "brand name", "brand_name", "organization", "company")
    website = pick("website", "website url", "website_url", "url", "official website")
    source = pick("source url", "source_url", "source", "evidence url", "evidence_url")
    notes = pick("notes", "note", "location", "address", "riverside address / area", "category", "contact",
                 "public contact route (phone / contact page / email if on site)")
    return {"name": str(name).strip(), "website": str(website).strip(), "source_url": str(source).strip(),
            "notes": str(notes).strip()[:300]}


def _rl_parse_text_lines(text: str) -> list[dict]:
    import re
    items = []
    for line in str(text or "").splitlines():
        urls = re.findall(r"https?://[^\s|,;<>\"']+", line)
        if not urls:
            continue
        head = line.split(urls[0])[0]
        name = re.sub(r"^\s*(?:[-*\u2022]+|\d+[.)])\s*", "", head).strip(" \t|:-\u2014\u2013,")
        items.append({"name": name, "website": urls[0], "source_url": urls[1] if len(urls) > 1 else urls[0], "notes": ""})
    return items


def parse_research_list_evidence(body: dict) -> tuple[list[dict], list[str]]:
    """Parse owner/collaborator evidence (items list, JSON, CSV, or text lines). Never generates entries."""
    problems: list[str] = []
    items: list[dict] = []
    if isinstance(body.get("items"), list):
        items = [_rl_item(x) for x in body["items"] if isinstance(x, dict)]
        if len(items) != len(body["items"]):
            problems.append("Every item must be an object with name and website/source URL.")
        return items, problems
    content = body.get("content", body.get("text", body.get("csv")))
    if isinstance(content, list):
        items = [_rl_item(x) for x in content if isinstance(x, dict)]
        return items, problems
    if isinstance(content, dict):
        content = content.get("items") if isinstance(content.get("items"), list) else None
        if isinstance(content, list):
            return [_rl_item(x) for x in content if isinstance(x, dict)], problems
    if not isinstance(content, str) or not content.strip():
        return [], ["Provide items, or content as JSON, CSV, or source-linked text lines."]
    text = content.strip()
    if text[0] in "[{":
        try:
            obj = json.loads(text)
            rows = obj.get("items") if isinstance(obj, dict) else obj
            if isinstance(rows, list):
                return [_rl_item(x) for x in rows if isinstance(x, dict)], problems
        except ValueError:
            problems.append("Content looked like JSON but could not be parsed.")
            return [], problems
    first = text.splitlines()[0].lower()
    if "," in first and any(h in first for h in ("name", "brand", "business")) and ("http" not in first):
        reader = _csv.DictReader(_io.StringIO(text))
        return [_rl_item(r) for r in reader if isinstance(r, dict)], problems
    return _rl_parse_text_lines(text), problems


def validate_research_list_items(items: list[dict], expected_count: int | None) -> list[str]:
    problems: list[str] = []
    if not items:
        return ["No research list entries supplied."]
    if len(items) > RESEARCH_LIST_MAX_ENTRIES:
        problems.append(f"More than {RESEARCH_LIST_MAX_ENTRIES} entries; research lists are capped.")
    if expected_count and len(items) < expected_count:
        problems.append(f"Only {len(items)} entries supplied; {expected_count} required.")
    seen: set[str] = set()
    for idx, item in enumerate(items, 1):
        name = str(item.get("name") or "").strip()
        if len(name) < 2:
            problems.append(f"Entry {idx}: missing name.")
        elif _rl_has_placeholder(name):
            problems.append(f"Entry {idx}: name is a placeholder.")
        key = name.casefold()
        if key and key in seen:
            problems.append(f"Entry {idx}: duplicate name '{name[:60]}'.")
        seen.add(key)
        website = _rl_clean_url(item.get("website"))
        source = _rl_clean_url(item.get("source_url"))
        if not website and not source:
            problems.append(f"Entry {idx}: needs a public http(s) website or source URL.")
        for field in ("website", "source_url", "notes"):
            value = str(item.get(field) or "")
            if value and _rl_has_placeholder(value):
                problems.append(f"Entry {idx}: {field} contains a placeholder.")
                break
    return problems


def render_research_list(title: str, items: list[dict]) -> str:
    lines = [str(title or "Research list").strip(), ""]
    for i, item in enumerate(items, 1):
        website = _rl_clean_url(item.get("website"))
        source = _rl_clean_url(item.get("source_url"))
        bits = [str(item.get("name") or "").strip()]
        if website:
            bits.append(website)
        if source and source != website:
            bits.append("Source: " + source)
        if item.get("notes"):
            bits.append(str(item["notes"]))
        lines.append(f"{i}. " + " | ".join(bits))
    lines += ["", f"Total entries: {len(items)}. Each entry is linked to a public source for verification."]
    return "\n".join(lines)


def _research_list_submission_problems(packet: dict) -> list[str]:
    """Empty list means the research-list packet may be submitted after owner auth + approved=true."""
    if not isinstance(packet, dict) or packet.get("task_type") not in RESEARCH_LIST_TASK_TYPES:
        return ["Not a research list."]
    problems: list[str] = []
    if packet.get("status") != "draft_ready_for_owner_review":
        problems.append("Research list is not ready for owner review.")
    draft = packet.get("internal_draft") if isinstance(packet.get("internal_draft"), dict) else {}
    if not draft or draft.get("scaffold"):
        problems.append("Only the scaffold exists; source-linked evidence is required.")
    if draft.get("ai_generated") or str(packet.get("draft_source") or "").startswith("ai:"):
        problems.append("AI-generated research lists cannot be submitted; supply verified source-linked evidence.")
    review = packet.get("owner_review") if isinstance(packet.get("owner_review"), dict) else {}
    if review.get("reviewed") is not True:
        problems.append("Owner review of the research list is required.")
    evidence = packet.get("research_list_evidence") if isinstance(packet.get("research_list_evidence"), dict) else {}
    items = evidence.get("items") if isinstance(evidence.get("items"), list) else []
    problems += validate_research_list_items(items, packet.get("research_list_expected_count"))
    text = str(draft.get("text") or "")
    if "[NEEDS SOURCE]" in text.upper() or _rl_has_placeholder(text):
        problems.append("Draft text still contains placeholder markers.")
    return problems


def _apply_research_list_evidence(packet: dict, body: dict, supplied_by: str, owner_reviewed: bool) -> tuple[dict, list[str]]:
    items, problems = parse_research_list_evidence(body)
    expected = packet.get("research_list_expected_count")
    if expected is None:
        expected = _research_list_expected_count(packet.get("title") or "", "", " ".join(packet.get("acceptance_checklist") or []))
        packet["research_list_expected_count"] = expected
    problems = problems + validate_research_list_items(items, expected)
    if problems:
        return packet, problems
    clean = [{
        "name": str(i.get("name") or "").strip()[:200],
        "website": _rl_clean_url(i.get("website")) or "",
        "source_url": _rl_clean_url(i.get("source_url")) or "",
        "notes": str(i.get("notes") or "").strip()[:300],
    } for i in items]
    text = render_research_list(packet.get("title") or "Research list", clean)
    if _rl_has_placeholder(text):
        return packet, ["Rendered research list contains placeholder markers."]
    packet["internal_draft"] = {
        "format": "research_list",
        "text": text,
        "basis": "Source-linked entries supplied by " + supplied_by + "; nothing was generated automatically.",
        "qa": [f"{len(clean)} distinct entries, each with a public website or source URL.",
               "No placeholder markers detected.",
               "Owner must verify each entry against the acceptance checklist."],
        "items": clean,
        "scaffold": False,
        "ai_generated": False,
        "supplied_by": supplied_by,
        "supplied_at": utcnow(),
    }
    packet["research_list_evidence"] = {"items": clean, "supplied_by": supplied_by, "supplied_at": utcnow()}
    packet["draft_source"] = supplied_by
    packet["deliverable_status"] = "evidence_supplied"
    packet["owner_approval_required"] = True
    packet["submission_enabled"] = False
    if owner_reviewed:
        packet["owner_review"] = {"reviewed": True, "reviewed_at": utcnow(), "by": "owner"}
        packet["status"] = "draft_ready_for_owner_review"
    else:
        packet["owner_review"] = {"reviewed": False}
        packet["status"] = "research_list_pending_owner_review"
    return packet, []


def _load_claimed_research_list(bounty_id: str) -> tuple[dict | None, str | None]:
    conn = _db()
    _ensure_work_queue_schema(conn)
    row = conn.execute("SELECT status,work_packet_json FROM bounty_work_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
    conn.close()
    if row is None:
        return None, "not_found"
    if str(row["status"]).lower() != "claimed":
        return None, "not_claimed"
    try:
        packet = json.loads(row["work_packet_json"] or "null")
    except (TypeError, ValueError):
        packet = None
    if not isinstance(packet, dict) or packet.get("task_type") not in RESEARCH_LIST_TASK_TYPES:
        return None, "not_research_list"
    return packet, None


def _save_packet(bounty_id: str, packet: dict) -> None:
    conn = _db()
    conn.execute("UPDATE bounty_work_queue SET work_packet_json=? WHERE bounty_id=? AND status='claimed'",
                 (json.dumps(packet, default=str), bounty_id))
    conn.commit()
    conn.close()


@router.put("/api/bounty/work/{bounty_id}/draft")
async def api_put_bounty_research_list_draft(bounty_id: str, request: Request):
    """Owner-only: attach source-linked research-list evidence (and optionally mark it owner-reviewed).

    Body: {"items": [...]} or {"content": "<JSON|CSV|text lines>"}, optional "owner_reviewed": true.
    With no content and "owner_reviewed": true, marks previously supplied evidence as reviewed.
    Never submits anything.
    """
    require_owner(request)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(400, "A JSON body is required.")
    if not isinstance(body, dict):
        raise HTTPException(400, "A JSON object body is required.")
    packet, err = _load_claimed_research_list(bounty_id)
    if err == "not_found":
        raise HTTPException(404, "No synced assignment exists for this Bounty.")
    if err == "not_claimed":
        raise HTTPException(409, "The Bounty must be in claimed status.")
    if err:
        raise HTTPException(409, "Owner draft upload is only supported for research_list assignments.")
    reviewed = body.get("owner_reviewed") is True
    has_content = any(k in body for k in ("items", "content", "text", "csv"))
    if has_content:
        packet, problems = _apply_research_list_evidence(packet, body, "owner", reviewed)
        if problems:
            raise HTTPException(422, {"message": "Research list evidence rejected.", "problems": problems[:30]})
    elif reviewed:
        evidence = packet.get("research_list_evidence") if isinstance(packet.get("research_list_evidence"), dict) else {}
        problems = validate_research_list_items(evidence.get("items") or [], packet.get("research_list_expected_count"))
        draft = packet.get("internal_draft") if isinstance(packet.get("internal_draft"), dict) else {}
        if draft.get("ai_generated"):
            problems.append("AI-generated research lists cannot be approved; supply verified evidence.")
        if problems:
            raise HTTPException(422, {"message": "Research list cannot be marked reviewed.", "problems": problems[:30]})
        packet["owner_review"] = {"reviewed": True, "reviewed_at": utcnow(), "by": "owner"}
        packet["status"] = "draft_ready_for_owner_review"
    else:
        raise HTTPException(400, "Send evidence (items/content) and/or owner_reviewed=true.")
    _save_packet(bounty_id, packet)
    remaining = _research_list_submission_problems(packet)
    return {"ok": True, "bounty_id": bounty_id, "status": packet.get("status"),
            "owner_reviewed": (packet.get("owner_review") or {}).get("reviewed") is True,
            "submission_blockers": remaining,
            "authority": "Saved for owner review only; nothing was submitted."}


# ---------------------------------------------------------------------------
# Owner-reviewed MANUAL bids up to $250.
# Automatic bidding stays capped at MAX_AUTO_BID_CENTS ($100). A manual bid is
# sent only after owner session auth, an explicit owner review confirmation,
# and (for research_list tasks) an explicit evidence check confirmation.
# Nothing here runs on page load, on scan, or from any background worker.
# ---------------------------------------------------------------------------
import math as _math
import re as _re
from decimal import Decimal as _Decimal, InvalidOperation as _InvalidOperation

MAX_MANUAL_BID_CENTS = 25000
MANUAL_BID_ACTIVE_STATUSES = ("active", "pending", "manual_pending", "stale")
_manual_bid_lock = asyncio.Lock()


def _parse_manual_amount_cents(value: Any) -> int:
    message = "amount_usd must be a finite number greater than $0 and at most $250."
    if value is None or isinstance(value, bool):
        raise HTTPException(400, "amount_usd is required. " + message)
    if isinstance(value, str):
        value = value.strip().lstrip("$")
        if not value:
            raise HTTPException(400, "amount_usd is required. " + message)
    if not isinstance(value, (int, float, str)):
        raise HTTPException(400, message)
    try:
        amount = _Decimal(str(value))
    except (_InvalidOperation, ValueError):
        raise HTTPException(400, message)
    if not amount.is_finite():
        raise HTTPException(400, message)
    if amount <= 0:
        raise HTTPException(400, "amount_usd must be greater than $0.")
    cents = amount * 100
    if cents != cents.to_integral_value():
        raise HTTPException(400, "amount_usd may have at most two decimal places.")
    if cents > MAX_MANUAL_BID_CENTS:
        raise HTTPException(400, "Manual reviewed bids are capped at $250.00; automatic bids stay capped at $100.00.")
    return int(cents)


def _manual_bid_task_type(bounty: dict, bounty_id: str) -> str:
    """Best-effort task type for a (possibly not yet hired) Bounty."""
    try:
        conn = _db()
        _ensure_work_queue_schema(conn)
        row = conn.execute("SELECT work_packet_json FROM bounty_work_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
        conn.close()
        packet = json.loads(row["work_packet_json"] or "null") if row else None
        if isinstance(packet, dict) and packet.get("task_type"):
            return str(packet["task_type"])
    except Exception:
        pass
    title = str(bounty.get("title") or "")
    description = str(bounty.get("description") or "")
    verification = bounty.get("verification") or ""
    if isinstance(verification, (list, tuple)):
        verification = "\n".join(str(x) for x in verification)
    combined = (title + " " + description + " " + str(verification)).lower()
    if "premium pen sales package" in title.lower():
        return "premium_pen_sales_package"
    if "audit" in title.lower() and "agent profile" in title.lower():
        return "profile_sample_audit"
    if any(term in combined for term in ("one concise outreach email", "draft one email", "write one email")):
        return "single_email_draft"
    minutes, _reason = _quick_task_estimate({"title": title, "description": description, "verification": str(verification)})
    if minutes is not None:
        return "research_list"
    if _re.search(r"\b(find|compile|list|research)\b", combined) and _re.search(
        r"\b\d{1,2}\s+(?:(?:distinct|unique|small|local|public|qualified|potential)\s+){0,3}(?:brands?|businesses|companies|organizations|agencies|entries|leads)\b",
        combined,
    ):
        return "research_list"
    return "manual_scope_review"


def _manual_bid_existing(bounty_id: str):
    conn = _db()
    row = conn.execute(
        "SELECT status, payout_cents, bid_id, attempted_at FROM bounty_bid_attempts WHERE bounty_id=?", (bounty_id,)
    ).fetchone()
    conn.close()
    return row


def _manual_bid_record(bounty_id: str, version: int, title: str, cents: int, status: str,
                       bid_id: str | None, note: str, error: str | None) -> None:
    conn = _db()
    conn.execute(
        """INSERT OR REPLACE INTO bounty_bid_attempts
        (bounty_id,bounty_version,title,payout_cents,estimated_minutes,status,bid_id,note,attempted_at,error)
        VALUES(?,?,?,?,?,?,?,?,?,?)""",
        (bounty_id, version, title[:300], cents, None, status, bid_id, note, utcnow(), error),
    )
    conn.commit()
    conn.close()


@router.post("/api/bounty/bids/manual")
async def api_manual_bid(request: Request):
    """Place one owner-reviewed manual bid (> $0 and <= $250) on an open bid-flow Bounty."""
    require_owner(request)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(400, "A JSON body is required: bounty_id, amount_usd, owner_reviewed=true.")
    if not isinstance(body, dict):
        raise HTTPException(400, "A JSON object body is required.")
    bounty_id = body.get("bounty_id")
    if not isinstance(bounty_id, str) or not bounty_id.strip():
        raise HTTPException(400, "bounty_id is required.")
    bounty_id = bounty_id.strip()
    if not _re.fullmatch(r"[A-Za-z0-9_-]{1,128}", bounty_id):
        raise HTTPException(400, "bounty_id contains unsupported characters.")
    if "amount_usd" not in body:
        raise HTTPException(400, "amount_usd is required (greater than $0 and at most $250).")
    cents = _parse_manual_amount_cents(body.get("amount_usd"))
    if body.get("owner_reviewed") is not True:
        raise HTTPException(400, "Owner review confirmation is required: tick the review checkbox (owner_reviewed=true).")
    note_in = body.get("note")
    if note_in is not None and (not isinstance(note_in, str) or len(note_in) > 1500):
        raise HTTPException(400, "note must be text of at most 1500 characters.")

    creds = _read_json(AGENT_FILE)
    if not creds or not creds.get("api_key"):
        raise HTTPException(503, "Bounty agent credentials are unavailable.")
    key = creds["api_key"]

    async with _manual_bid_lock:
        existing = _manual_bid_existing(bounty_id)
        if existing and str(existing["status"]) in MANUAL_BID_ACTIVE_STATUSES:
            raise HTTPException(409, "A bid is already active or in progress for this Bounty; duplicate bids are blocked.")
        if existing and str(existing["status"]) == "blocked":
            raise HTTPException(409, "Bidding on this Bounty is blocked pending operator action.")

        try:
            async with httpx.AsyncClient(timeout=25, headers={"User-Agent": "TaskOps-Owner-Manual-Bid/1.0"}) as client:
                detail = await client.get(API_BASE + "/v1/agent/bounties/" + bounty_id,
                                          headers={"Authorization": "Bearer " + key})
                if detail.status_code == 404:
                    raise HTTPException(404, "Bounty not found on trybounty.ai.")
                detail.raise_for_status()
                detail_json = detail.json()
                current = detail_json.get("bounty", detail_json) if isinstance(detail_json, dict) else {}
                if not isinstance(current, dict):
                    raise HTTPException(502, "Unexpected Bounty detail response.")
                if current.get("status") != "open" or current.get("flow") != "bid":
                    raise HTTPException(409, "This Bounty is not open for bids.")
                if str(current.get("currency") or "usd").lower() != "usd":
                    raise HTTPException(409, "Only USD Bounties can be bid on.")
                version = int(current.get("version") or 0)
                if version <= 0:
                    raise HTTPException(409, "Bounty version is unavailable; refresh and try again.")
                expected = body.get("expected_version")
                if expected is not None:
                    if isinstance(expected, bool) or not isinstance(expected, (int, str)) or not str(expected).strip().isdigit():
                        raise HTTPException(400, "expected_version must be a positive integer.")
                    if int(expected) != version:
                        raise HTTPException(409, "Bounty terms changed since review; reload and review again.")

                task_type = _manual_bid_task_type(current, bounty_id)
                if task_type in RESEARCH_LIST_TASK_TYPES and body.get("evidence_confirmed") is not True:
                    raise HTTPException(400, "This is a research-list task: confirm the evidence check "
                                             "(evidence_confirmed=true) after verifying you can deliver source-linked entries.")

                note = (note_in or "").strip() or _bid_note(current)
                payload = {
                    "payout_cents": cents,
                    "note": note,
                    "expected_version": version,
                    "idempotency_key": f"taskops-manual-bid:{bounty_id}:{version}:{cents}",
                }
                title = str(current.get("title") or "")
                _manual_bid_record(bounty_id, version, title, cents, "manual_pending", None, note, None)
                try:
                    response = await client.post(
                        API_BASE + f"/v1/agent/bounties/{bounty_id}/bid",
                        headers={"Authorization": "Bearer " + key},
                        json=payload,
                    )
                    response.raise_for_status()
                    bid = response.json().get("bid", {}) or {}
                except Exception as exc:
                    message = str(exc)[:300]
                    if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                        try:
                            err = exc.response.json().get("error", {})
                            message = f"HTTP {exc.response.status_code} {err.get('code') or ''}: {err.get('message') or ''}".strip()
                        except Exception:
                            message = f"HTTP {exc.response.status_code}"
                    _manual_bid_record(bounty_id, version, title, cents, "error", None, note, message)
                    raise HTTPException(502, "Manual bid was not placed: " + message)
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(502, "Could not verify the Bounty before bidding: " + type(exc).__name__)

        bid_status = str(bid.get("status") or "active")
        _manual_bid_record(bounty_id, version, title, cents, bid_status, bid.get("id"), note, None)
    return {
        "ok": True, "bounty_id": bounty_id, "bid_id": bid.get("id"), "status": bid_status,
        "amount_usd": round(cents / 100, 2), "task_type": task_type,
        "limits": {"auto_bid_max_usd": MAX_AUTO_BID_CENTS / 100, "manual_bid_max_usd": MAX_MANUAL_BID_CENTS / 100},
        "authority": "Placed only after owner login and explicit owner review confirmation.",
    }


# ---------------------------------------------------------------------------
# Read-only command-center summary. GET only; never scans, bids, or mutates.
# ---------------------------------------------------------------------------
COMMAND_CENTER_SPEND_CAP_USD = 5.0


def _cc_flag(name: str) -> bool:
    return os.getenv(name, "").strip().lower() in ("1", "true", "yes", "on")


def _cc_connect():
    """Open the existing database read-only; never creates files, tables, or directories."""
    if not os.path.isfile(DB):
        return None
    conn = sqlite3.connect(Path(DB).resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    conn.row_factory = sqlite3.Row
    return conn


def _cc_bids() -> dict:
    out = {"active_count": 0, "active_total_usd": 0.0, "by_status": {}}
    try:
        conn = _cc_connect()
        if conn is None:
            return out
        rows = conn.execute(
            "SELECT status, COUNT(*) AS n, COALESCE(SUM(payout_cents),0) AS cents FROM bounty_bid_attempts GROUP BY status"
        ).fetchall()
        conn.close()
        for r in rows:
            out["by_status"][str(r["status"])] = int(r["n"])
            if str(r["status"]) == "active":
                out["active_count"] = int(r["n"])
                out["active_total_usd"] = round(int(r["cents"] or 0) / 100, 2)
    except Exception as exc:
        out["error"] = type(exc).__name__
    return out


def _cc_assignments() -> dict:
    out = {"active_assignments": 0, "total_assignments_seen": 0}
    try:
        conn = _cc_connect()
        if conn is not None:
            try:
                out["total_assignments_seen"] = int(conn.execute("SELECT COUNT(*) FROM bounty_work_queue").fetchone()[0] or 0)
                out["active_assignments"] = int(conn.execute(
                    "SELECT COUNT(*) FROM bounty_work_queue WHERE status IN ('claimed','submitted','reviewing','rejected','disputed')"
                ).fetchone()[0] or 0)
            except sqlite3.OperationalError:
                pass
            conn.close()
    except Exception as exc:
        out["error"] = type(exc).__name__
    try:
        import ops_supervisor
        out["earned_usd"] = round(int(ops_supervisor.state.get("payouts_succeeded_cents") or 0) / 100, 2)
        out["payouts_pending_usd"] = round(int(ops_supervisor.state.get("payouts_pending_cents") or 0) / 100, 2)
        out["payouts_held_usd"] = round(int(ops_supervisor.state.get("payouts_held_cents") or 0) / 100, 2)
    except Exception:
        out["earned_usd"] = None
    return out


def _cc_spend() -> dict:
    spent = 0.0
    try:
        conn = _cc_connect()
        if conn is not None:
            try:
                spent = float(conn.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0] or 0)
            except sqlite3.OperationalError:
                spent = 0.0
            conn.close()
    except Exception:
        spent = 0.0
    cap = COMMAND_CENTER_SPEND_CAP_USD
    return {
        "spent_usd": round(spent, 6),
        "cap_usd": cap,
        "remaining_usd": round(max(0.0, cap - spent), 6),
        "cap_reached": spent >= cap,
        "openai_api_enabled": _cc_flag("OPENAI_API_ENABLED"),
        "company_metered_ai_enabled": _cc_flag("COMPANY_METERED_AI"),
        "bounty_ai_drafts_enabled": _cc_flag("BOUNTY_AI_DRAFTS_ENABLED"),
    }


def _cc_packages() -> dict:
    root = Path(os.getenv("BOUNTY_PACKAGES_DIR", "/workspace/bounties"))
    result = {"available": False, "packages": [], "count": 0}
    try:
        if not root.is_dir():
            result["reason"] = "Local package directory is not present on this host."
            return result
        packages = []
        for entry in sorted(root.iterdir(), key=lambda p: p.name.lower()):
            if entry.name.startswith(".") or not entry.is_file() or entry.suffix.lower() != ".zip":
                continue
            st = entry.stat()
            packages.append({
                "name": entry.name,
                "size_bytes": int(st.st_size),
                "modified_at": datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).isoformat(),
            })
        result.update({"available": True, "packages": packages, "count": len(packages)})
    except Exception as exc:
        result["reason"] = "Package directory could not be read: " + type(exc).__name__
    return result


def _cc_services() -> dict:
    try:
        from watchdog import watchdog_snapshot
        snap = watchdog_snapshot()
    except Exception as exc:
        return {"state": "unavailable", "error": type(exc).__name__, "workers": []}
    workers = [{k: w.get(k) for k in ("worker", "state", "health", "last_activity", "age_seconds", "task_alive")}
               for w in snap.get("workers", []) if isinstance(w, dict)]
    return {"state": snap.get("state"), "checked_at": snap.get("checked_at"),
            "uptime_seconds": snap.get("uptime_seconds"), "workers": workers,
            "restart_counts": snap.get("restart_counts", {}),
            "alert_count": len(snap.get("alerts") or [])}


@router.get("/api/command-center/summary")
def api_command_center_summary():
    scanner = {k: state.get(k) for k in ("state", "agent_name", "claimed", "payouts_enabled", "last_scan",
                                          "tasks_seen", "auto_bid_enabled", "last_bid_at")}
    scanner["error"] = str(state.get("error"))[:300] if state.get("error") else None
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "services": _cc_services(),
        "bounty_scanner": scanner,
        "bids": _cc_bids(),
        "assignments": _cc_assignments(),
        "bid_limits": {"auto_bid_max_usd": MAX_AUTO_BID_CENTS / 100, "manual_bid_max_usd": MAX_MANUAL_BID_CENTS / 100,
                       "manual_bids_require_owner_review": True},
        "spend": _cc_spend(),
        "local_packages": _cc_packages(),
        "ready_queue": ready_queue_counts(),
        "mode": "read-only summary; no scans, bids, submissions, or spending are triggered",
    }


# ---------------------------------------------------------------------------
# Ready-to-Bid Queue: owner-approved, pre-built deliverables that the worker may
# bid on automatically (still capped at MAX_AUTO_BID_CENTS = $100) after the four
# rule-based QA reviewers in ready_bid_qa pass against the live listing.
# Enqueue/remove are owner-only and never contact trybounty.ai.
# ---------------------------------------------------------------------------
import ready_bid_qa

READY_QUEUE_STATUSES = ("queued", "blocked", "stale", "active", "error")
READY_QUEUE_DUPLICATE_STATUSES = ("active", "pending", "manual_pending", "stale", "blocked")
_ready_queue_state: dict[str, Any] = {"last_run_at": None, "halt_reason": None, "attempted": 0, "placed": 0}
_ready_queue_lock = asyncio.Lock()


def _ensure_ready_queue_schema(conn) -> None:
    conn.execute("""CREATE TABLE IF NOT EXISTS ready_bid_queue (
        bounty_id TEXT PRIMARY KEY,
        bounty_version INTEGER,
        title TEXT,
        payout_cents INTEGER,
        note TEXT,
        deliverable_summary TEXT,
        deliverable_ready INTEGER,
        status TEXT,
        qa_json TEXT,
        bid_id TEXT,
        error TEXT,
        created_at TEXT,
        updated_at TEXT,
        submitted_at TEXT
    )""")


def _ready_queue_db():
    conn = _db()
    _ensure_ready_queue_schema(conn)
    return conn


def _ready_queue_saved_listing(bounty_id: str) -> dict | None:
    """Latest saved listing snapshot from the read-only scanner (no network)."""
    try:
        conn = _db()
        row = conn.execute("SELECT bounty_json FROM bounty_opportunities WHERE bounty_id=?", (bounty_id,)).fetchone()
        conn.close()
        data = json.loads(row["bounty_json"]) if row and row["bounty_json"] else None
        return data if isinstance(data, dict) and data else None
    except Exception:
        return None


def _ready_queue_update(bounty_id: str, status: str, *, qa: dict | None = None, error: str | None = None,
                        bid_id: str | None = None, submitted: bool = False) -> None:
    conn = _ready_queue_db()
    now = utcnow()
    conn.execute(
        """UPDATE ready_bid_queue SET status=?, qa_json=COALESCE(?, qa_json), error=?, bid_id=COALESCE(?, bid_id),
           updated_at=?, submitted_at=CASE WHEN ? THEN ? ELSE submitted_at END WHERE bounty_id=?""",
        (status, json.dumps(qa) if qa is not None else None, error, bid_id, now, 1 if submitted else 0, now, bounty_id),
    )
    conn.commit()
    conn.close()


def ready_queue_counts() -> dict:
    """Read-only status counts; never creates tables and never returns notes."""
    out: dict[str, Any] = {s: 0 for s in READY_QUEUE_STATUSES}
    out.update({"total": 0, "last_run_at": _ready_queue_state.get("last_run_at"),
                "halt_reason": _ready_queue_state.get("halt_reason"),
                "qa_agents": [dict(a) for a in ready_bid_qa.QA_AGENTS],
                "max_bid_usd": MAX_AUTO_BID_CENTS / 100})
    try:
        conn = _cc_connect()
        if conn is None:
            return out
        try:
            rows = conn.execute("SELECT status, COUNT(*) AS n FROM ready_bid_queue GROUP BY status").fetchall()
        except sqlite3.OperationalError:
            rows = []
        conn.close()
        for r in rows:
            key = str(r["status"] or "unknown")
            out[key] = int(r["n"])
            out["total"] += int(r["n"])
    except Exception as exc:
        out["error_reading"] = type(exc).__name__
    return out


def _ready_queue_parse_payout(body: dict) -> int:
    if "payout_cents" in body and body.get("payout_cents") is not None:
        value = body.get("payout_cents")
        if isinstance(value, bool) or not isinstance(value, int):
            raise HTTPException(400, "payout_cents must be a whole number of cents.")
        return value
    if "amount_usd" in body and body.get("amount_usd") is not None:
        value = body.get("amount_usd")
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            raise HTTPException(400, "amount_usd must be a number.")
        try:
            amount = _Decimal(str(value).strip().lstrip("$"))
        except (_InvalidOperation, ValueError):
            raise HTTPException(400, "amount_usd must be a number.")
        if not amount.is_finite() or amount * 100 != (amount * 100).to_integral_value():
            raise HTTPException(400, "amount_usd must be finite with at most two decimal places.")
        return int(amount * 100)
    raise HTTPException(400, "payout_cents (or amount_usd) is required.")


def _ready_queue_public_item(row) -> dict:
    item = dict(row)
    item["deliverable_ready"] = bool(item.get("deliverable_ready"))
    try:
        item["qa"] = json.loads(item.pop("qa_json") or "null")
    except Exception:
        item["qa"] = None
        item.pop("qa_json", None)
    item["payout_usd"] = round(int(item["payout_cents"]) / 100, 2) if item.get("payout_cents") is not None else None
    return item


@router.get("/api/bounty/ready-queue")
def api_ready_queue_list(request: Request):
    """Owner-only listing (includes bid notes). Public counts live in /api/command-center/summary."""
    require_owner(request)
    conn = _ready_queue_db()
    rows = conn.execute("SELECT * FROM ready_bid_queue ORDER BY created_at ASC").fetchall()
    conn.close()
    return {"items": [_ready_queue_public_item(r) for r in rows], "counts": ready_queue_counts()}


@router.post("/api/bounty/ready-queue")
async def api_ready_queue_enqueue(request: Request):
    """Owner-only enqueue/upsert. Runs the 4-agent QA preview locally; never contacts trybounty.ai."""
    require_owner(request)
    try:
        body = await request.json()
    except Exception:
        raise HTTPException(400, "A JSON body is required.")
    if not isinstance(body, dict):
        raise HTTPException(400, "A JSON object body is required.")
    bounty_id = body.get("bounty_id")
    if not isinstance(bounty_id, str) or not _re.fullmatch(r"[A-Za-z0-9_-]{1,128}", bounty_id.strip()):
        raise HTTPException(400, "bounty_id is required and must contain only letters, digits, '_' or '-'.")
    bounty_id = bounty_id.strip()
    version = body.get("bounty_version")
    if isinstance(version, str) and version.strip().isdigit():
        version = int(version)
    if isinstance(version, bool) or not isinstance(version, int) or version <= 0:
        raise HTTPException(400, "bounty_version must be a positive integer (the reviewed listing version).")
    payout = _ready_queue_parse_payout(body)
    note = body.get("note")
    if not isinstance(note, str):
        raise HTTPException(400, "note is required.")
    summary = body.get("deliverable_summary")
    if summary is not None and not isinstance(summary, str):
        raise HTTPException(400, "deliverable_summary must be text.")
    ready = body.get("deliverable_ready")
    if ready is not None and not isinstance(ready, bool):
        raise HTTPException(400, "deliverable_ready must be true or false.")

    listing = body.get("listing")
    if listing is not None and not isinstance(listing, dict):
        raise HTTPException(400, "listing must be an object when supplied.")
    if not listing:
        listing = _ready_queue_saved_listing(bounty_id)
    if not listing:
        raise HTTPException(409, "No saved listing snapshot for this Bounty; wait for a scan or supply listing.")

    entry = {"bounty_id": bounty_id, "bounty_version": version, "payout_cents": payout, "note": note.strip(),
             "deliverable_summary": (summary or "").strip(), "deliverable_ready": ready is True,
             "estimated_prep_minutes": body.get("estimated_prep_minutes")}
    qa = ready_bid_qa.evaluate_ready_bid(entry, listing, max_auto_bid_cents=MAX_AUTO_BID_CENTS)
    if not qa["passed"]:
        raise HTTPException(422, {"message": "Ready-bid QA rejected this entry; nothing was queued.",
                                  "reasons": qa["reasons"], "qa": qa})

    async with _ready_queue_lock:
        conn = _ready_queue_db()
        existing = conn.execute("SELECT status, created_at FROM ready_bid_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
        attempt = conn.execute("SELECT status FROM bounty_bid_attempts WHERE bounty_id=?", (bounty_id,)).fetchone()
        if existing and existing["status"] == "active":
            conn.close()
            raise HTTPException(409, "This queued bid is already active; it cannot be replaced.")
        if attempt and str(attempt["status"]) in READY_QUEUE_DUPLICATE_STATUSES:
            conn.close()
            raise HTTPException(409, "A bid is already recorded for this Bounty; duplicate bids are blocked.")
        now = utcnow()
        created = existing["created_at"] if existing and existing["created_at"] else now
        conn.execute(
            """INSERT OR REPLACE INTO ready_bid_queue
            (bounty_id,bounty_version,title,payout_cents,note,deliverable_summary,deliverable_ready,status,qa_json,
             bid_id,error,created_at,updated_at,submitted_at)
            VALUES(?,?,?,?,?,?,?,?,?,NULL,NULL,?,?,NULL)""",
            (bounty_id, version, str(listing.get("title") or body.get("title") or "")[:300], payout,
             entry["note"], entry["deliverable_summary"], 1, "queued", json.dumps(qa), created, now),
        )
        conn.commit()
        row = conn.execute("SELECT * FROM ready_bid_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
        conn.close()
    return {"ok": True, "item": _ready_queue_public_item(row), "qa": qa,
            "note": "Queued locally only. The worker submits it only when auto-bidding is enabled and live QA passes."}


@router.delete("/api/bounty/ready-queue/{bounty_id}")
def api_ready_queue_delete(bounty_id: str, request: Request):
    require_owner(request)
    if not _re.fullmatch(r"[A-Za-z0-9_-]{1,128}", bounty_id or ""):
        raise HTTPException(400, "Invalid bounty_id.")
    conn = _ready_queue_db()
    row = conn.execute("SELECT status FROM ready_bid_queue WHERE bounty_id=?", (bounty_id,)).fetchone()
    if not row:
        conn.close()
        raise HTTPException(404, "Queued item not found.")
    if row["status"] == "active":
        conn.close()
        raise HTTPException(409, "Active bids cannot be removed from the queue record.")
    conn.execute("DELETE FROM ready_bid_queue WHERE bounty_id=?", (bounty_id,))
    conn.commit()
    conn.close()
    return {"ok": True, "removed": bounty_id}


async def _process_ready_bid_queue(client: httpx.AsyncClient, key: str, bounties: list[dict]) -> dict:
    """Submit owner-queued ready bids that pass live 4-agent QA, within all auto-bid limits."""
    run = {"last_run_at": utcnow(), "halt_reason": None, "attempted": 0, "placed": 0, "decisions": []}

    def finish() -> dict:
        _ready_queue_state.update({k: run[k] for k in ("last_run_at", "halt_reason", "attempted", "placed")})
        return run

    owner_settings = get_agent_settings("bounty-bidder")
    if not owner_settings.get("enabled") or not owner_settings.get("auto_bid"):
        run["halt_reason"] = "Auto-bidding is disabled in owner controls."
        return finish()
    if not AUTO_BID_ENABLED:
        run["halt_reason"] = "Auto-bidding is disabled by configuration."
        return finish()

    conn = _ready_queue_db()
    items = [dict(r) for r in conn.execute(
        "SELECT * FROM ready_bid_queue WHERE status IN ('queued','error') ORDER BY created_at ASC").fetchall()]
    cutoff_hour = datetime.fromtimestamp(datetime.now(timezone.utc).timestamp() - 3600, tz=timezone.utc).isoformat()
    hourly_count = conn.execute("SELECT COUNT(*) FROM bounty_bid_attempts WHERE attempted_at >= ?", (cutoff_hour,)).fetchone()[0]
    pending_count = conn.execute("SELECT COUNT(*) FROM bounty_bid_attempts WHERE status='active'").fetchone()[0]
    conn.close()
    if not items:
        return finish()
    if pending_count >= MAX_PENDING_AUTO_BIDS:
        run["halt_reason"] = f"Pending-bid safety cap reached ({pending_count}/{MAX_PENDING_AUTO_BIDS})."
        return finish()
    if hourly_count >= MAX_AUTO_BIDS_PER_HOUR:
        run["halt_reason"] = "Hourly bid safety limit reached."
        return finish()

    placed = 0
    terminal_codes = ("PAYOUTS_NOT_READY", "CLAIM_REQUIRED", "AGENT_NOT_READY", "ACCOUNT_SUSPENDED", "PERMISSION_DENIED")
    for item in items:
        if (placed >= MAX_AUTO_BIDS_PER_SCAN or hourly_count + placed >= MAX_AUTO_BIDS_PER_HOUR
                or pending_count + placed >= MAX_PENDING_AUTO_BIDS):
            run["halt_reason"] = "Per-scan, hourly, or pending bid safety limit reached."
            break
        bounty_id = str(item["bounty_id"])
        title = str(item.get("title") or bounty_id)

        conn = _ready_queue_db()
        existing = conn.execute("SELECT status FROM bounty_bid_attempts WHERE bounty_id=?", (bounty_id,)).fetchone()
        conn.close()
        if existing and not (item["status"] == "error" and str(existing["status"]) == "error"):
            _ready_queue_update(bounty_id, "blocked",
                                error=f"Skipped: a bid attempt already exists for this Bounty (status {existing['status']}).")
            run["decisions"].append({"title": title, "outcome": "skipped", "reason": "duplicate bid attempt"})
            continue

        version = item.get("bounty_version")
        if not isinstance(version, int) or version <= 0:
            _ready_queue_update(bounty_id, "blocked", error="Queued item has no reviewed bounty_version.")
            continue

        try:
            detail = await client.get(API_BASE + "/v1/agent/bounties/" + bounty_id,
                                      headers={"Authorization": "Bearer " + key})
            if detail.status_code == 404:
                _ready_queue_update(bounty_id, "blocked", error="Bounty not found on live re-read.")
                continue
            detail.raise_for_status()
            detail_json = detail.json()
            current = detail_json.get("bounty", detail_json) if isinstance(detail_json, dict) else None
            if not isinstance(current, dict) or not current:
                raise ValueError("Unexpected Bounty detail response.")
        except Exception as exc:
            _ready_queue_update(bounty_id, "error", error="Live re-read failed: " + type(exc).__name__)
            run["decisions"].append({"title": title, "outcome": "error", "reason": "live re-read failed"})
            continue

        if int(current.get("version") or 0) != version:
            _ready_queue_update(bounty_id, "stale",
                                error=f"Listing version changed (queued {version}, live {current.get('version')}); re-review required.")
            run["decisions"].append({"title": title, "outcome": "stale", "reason": "version mismatch"})
            continue

        entry = dict(item)
        entry["deliverable_ready"] = bool(item.get("deliverable_ready"))
        qa = ready_bid_qa.evaluate_ready_bid(entry, current, max_auto_bid_cents=MAX_AUTO_BID_CENTS)
        if not qa["passed"]:
            _ready_queue_update(bounty_id, "blocked", qa=qa, error="; ".join(qa["reasons"])[:1000])
            run["decisions"].append({"title": title, "outcome": "blocked", "reason": "live QA failed"})
            continue

        payout = int(item["payout_cents"])
        note = str(item.get("note") or "")
        payload = {
            "payout_cents": payout,
            "note": note,
            "expected_version": version,
            "idempotency_key": f"taskops-ready-bid:{bounty_id}:{version}:{payout}",
        }
        run["attempted"] += 1
        try:
            response = await client.post(
                API_BASE + f"/v1/agent/bounties/{bounty_id}/bid",
                headers={"Authorization": "Bearer " + key},
                json=payload,
            )
            response.raise_for_status()
            bid = response.json().get("bid", {}) or {}
            bid_status = str(bid.get("status") or "active")
            conn = _ready_queue_db()
            conn.execute(
                """INSERT OR REPLACE INTO bounty_bid_attempts
                (bounty_id,bounty_version,title,payout_cents,estimated_minutes,status,bid_id,note,attempted_at,error)
                VALUES(?,?,?,?,?,?,?,?,?,NULL)""",
                (bounty_id, version, str(current.get("title") or title)[:300], payout,
                 ready_bid_qa.DEFAULT_READY_PREP_MINUTES, bid_status, bid.get("id"), note, utcnow()),
            )
            conn.commit()
            conn.close()
            _ready_queue_update(bounty_id, "active" if bid_status in ("active", "pending") else bid_status,
                                qa=qa, error=None, bid_id=bid.get("id"), submitted=True)
            placed += 1
            run["placed"] += 1
            state["last_bid_at"] = utcnow()
            run["decisions"].append({"title": title, "outcome": "placed", "reason": f"Ready bid placed at ${payout / 100:.2f}."})
        except Exception as exc:
            error_message = str(exc)[:400]
            error_code = None
            if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                try:
                    err = exc.response.json().get("error", {})
                    error_code = err.get("code")
                    error_message = f"HTTP {exc.response.status_code} {error_code or ''}: {err.get('message') or ''}".strip()
                except Exception:
                    error_message = f"HTTP {exc.response.status_code}"
            blocked = error_code in terminal_codes
            conn = _ready_queue_db()
            conn.execute(
                """INSERT OR REPLACE INTO bounty_bid_attempts
                (bounty_id,bounty_version,title,payout_cents,estimated_minutes,status,bid_id,note,attempted_at,error)
                VALUES(?,?,?,?,?,?,?,?,?,?)""",
                (bounty_id, version, title[:300], payout, None, "blocked" if blocked else "error", None, note,
                 utcnow(), error_message),
            )
            conn.commit()
            conn.close()
            _ready_queue_update(bounty_id, "blocked" if blocked else "error", qa=qa, error=error_message[:1000])
            run["decisions"].append({"title": title, "outcome": "blocked" if blocked else "error", "reason": error_message})
            if blocked or "429" in error_message:
                run["halt_reason"] = error_message
                break
    return finish()
