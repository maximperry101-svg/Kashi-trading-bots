"""$0 rule-based Ready-to-Bid QA for pre-built Bounty deliverables.

Pure, deterministic checks with no network, LLM, or third-party dependencies.
Four simulated paper-trading agents act as secondary bid-QA reviewers:

* Avery   (trader_fundamentals) - fit: open / bid-flow / USD / complete listing text.
* Blake   (trader_rules)        - traps & delivery window (fails closed).
* Cameron (trader_quant)        - pricing bounds and lowball guard.
* Devon   (trader_contrarian)   - proof-led note and ready deliverable guard.

``entry`` is the queued ready-bid item; ``listing`` is the Bounty terms (saved
snapshot at enqueue time, or the live re-read before submitting).
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from typing import Any

MAX_AUTO_BID_CENTS = 10000
MIN_BID_CENTS = 500
MIN_NOTE_CHARS = 80
MAX_NOTE_CHARS = 1500
LOWBALL_RATIO = 0.5
DEFAULT_READY_PREP_MINUTES = 15

QA_AGENTS = [
    {"key": "avery_fit", "agent_id": "trader_fundamentals", "name": "Avery", "role": "Fit"},
    {"key": "blake_rules", "agent_id": "trader_rules", "name": "Blake", "role": "Rules & Window"},
    {"key": "cameron_pricing", "agent_id": "trader_quant", "name": "Cameron", "role": "Pricing & Lowball Guard"},
    {"key": "devon_proof", "agent_id": "trader_contrarian", "name": "Devon", "role": "Proof & Deliverable QA"},
]

# Fail-closed traps: work that needs the buyer's accounts, credentials, payments,
# phone calls, physical presence, or medical/legal judgement. No override exists.
_TRAP_PATTERNS = [
    ("credential/login", r"\b(log ?in|login|sign[- ]?in|password|passcode|credentials?|2fa|two[- ]factor|otp|api key|access token)\b"),
    ("account access", r"\b(your|our|the buyer'?s|client'?s|company'?s) (account|dashboard|admin|inbox|email account)\b"),
    ("account access", r"\b(access|log into|use) (my|our|your|the) (account|dashboard|admin panel|crm|shopify|store)\b"),
    ("account access", r"\b(account access|admin access|share (your|the) (login|credentials))\b"),
    ("payment/purchase", r"\b(purchase|buy) (a|an|the|our|this) (product|subscription|item|plan|domain|service)\b"),
    ("payment/purchase", r"\b(credit card|payment required|pay a fee|upfront fee|out[- ]of[- ]pocket|send payment|wire transfer)\b"),
    ("phone call", r"\b(phone call|phone calls|cold call|cold calls|cold calling|on[- ]call|video call|zoom call|join a call)\b"),
    ("physical presence", r"\b(in[- ]person|on[- ]site|onsite|physical (presence|delivery|visit|task)|mail a|ship a|pick up)\b"),
    ("medical", r"\b(medical advice|medical diagnosis|diagnose|prescription|patient)\b"),
    ("legal", r"\b(legal advice|legal opinion|represent (you|us) in court|file a lawsuit)\b"),
]
_TRAPS = [(label, re.compile(p, re.I)) for label, p in _TRAP_PATTERNS]

_GENERIC_NOTE_PATTERNS = [
    r"taskops worker can deliver the narrowly scoped result",
    r"^\s*(i|we) (can|will|am able to) (do|complete|deliver|handle) (this|the) (task|job|bounty|work)\b",
    r"\bplease (hire|consider) me\b",
    r"\bi am (very )?interested in this (task|job|bounty)\b",
    r"\bhigh quality work\b.*\bon time\b",
]
_GENERIC = [re.compile(p, re.I) for p in _GENERIC_NOTE_PATTERNS]

# Evidence that the note points at pre-built work rather than a promise.
_PROOF = re.compile(
    r"\b(already|pre-?built|prepared|compiled|verified|ready to deliver|deliverable|"
    r"built and verified|source url|sourced|sources?|csv|table|report|sample|completed)\b",
    re.I,
)


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (list, tuple)):
        return "\n".join(str(x) for x in value)
    return str(value)


def _int(value: Any) -> int | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        if isinstance(value, float) and not value.is_integer():
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def _truthy(value: Any) -> bool:
    return value is True or value == 1 or (isinstance(value, str) and value.strip().lower() in ("true", "1", "yes"))


def _parse_time(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    try:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            n = float(value)
            if n > 10_000_000_000:
                n /= 1000
            return datetime.fromtimestamp(n, tz=timezone.utc)
        s = str(value).strip()
        if re.fullmatch(r"\d+(\.\d+)?", s):
            return _parse_time(float(s))
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def _result(passed: bool, reasons: list[str], **extra: Any) -> dict:
    out = {"passed": bool(passed), "reasons": reasons}
    out.update(extra)
    return out


def avery_fit(entry: dict, listing: dict) -> dict:
    reasons = []
    if str(listing.get("status") or "").lower() != "open":
        reasons.append("Avery (fit): listing status is not open.")
    if str(listing.get("flow") or "").lower() != "bid":
        reasons.append("Avery (fit): listing is not bid-flow.")
    if str(listing.get("currency") or "").lower() != "usd":
        reasons.append("Avery (fit): listing currency is not USD.")
    for field in ("title", "description", "verification"):
        if not _text(listing.get(field)).strip():
            reasons.append(f"Avery (fit): listing {field} is empty.")
    return _result(not reasons, reasons)


def blake_rules(entry: dict, listing: dict, now: datetime | None = None) -> dict:
    reasons = []
    now = now or datetime.now(timezone.utc)
    prep = _int(entry.get("estimated_prep_minutes"))
    if prep is None or prep <= 0:
        prep = DEFAULT_READY_PREP_MINUTES
    window = listing.get("delivery_window_ms")
    window_i = _int(window)
    if window is None or window_i is None or window_i <= 0:
        reasons.append("Blake (rules): delivery window is missing or invalid.")
    elif window_i < prep * 60_000 * 2:
        reasons.append(
            f"Blake (rules): delivery window ({window_i // 60000} min) is shorter than 2x estimated prep ({prep} min)."
        )
    expires = listing.get("expires_at")
    if expires not in (None, ""):
        exp = _parse_time(expires)
        if exp is None:
            reasons.append("Blake (rules): listing expiry could not be parsed.")
        elif exp <= now:
            reasons.append("Blake (rules): listing has expired.")
    text = " ".join(_text(listing.get(k)) for k in ("title", "description", "verification", "category"))
    tags = listing.get("tags")
    if isinstance(tags, list):
        text += " " + " ".join(_text(t) for t in tags)
    hits = []
    for label, pattern in _TRAPS:
        if pattern.search(text) and label not in hits:
            hits.append(label)
    if hits:
        reasons.append("Blake (rules): prohibited requirement detected (" + ", ".join(hits) + "); failing closed.")
    return _result(not reasons, reasons, estimated_prep_minutes=prep)


def cameron_pricing(entry: dict, listing: dict, max_auto_bid_cents: int = MAX_AUTO_BID_CENTS) -> dict:
    reasons = []
    payout = _int(entry.get("payout_cents"))
    if payout is None:
        reasons.append("Cameron (pricing): payout_cents is missing or not a whole number of cents.")
        return _result(False, reasons)
    if payout < MIN_BID_CENTS:
        reasons.append(f"Cameron (pricing): bid ${payout / 100:.2f} is below the $5.00 minimum.")
    if payout > max_auto_bid_cents:
        reasons.append(f"Cameron (pricing): bid ${payout / 100:.2f} exceeds the ${max_auto_bid_cents / 100:.2f} auto-bid cap.")
    budget = _int(listing.get("budget_cents"))
    if listing.get("budget_cents") is not None and budget is None:
        reasons.append("Cameron (pricing): listing budget_cents is invalid.")
    if budget is not None:
        if payout > budget:
            reasons.append(f"Cameron (pricing): bid ${payout / 100:.2f} is above the buyer budget ${budget / 100:.2f}.")
        elif payout < budget * LOWBALL_RATIO:
            reasons.append(
                f"Cameron (pricing): lowball guard - bid ${payout / 100:.2f} is below 50% of the buyer budget ${budget / 100:.2f}."
            )
    fixed = _int(listing.get("payout_cents"))
    if fixed is not None and payout > fixed:
        reasons.append(f"Cameron (pricing): bid ${payout / 100:.2f} is above the fixed payout ${fixed / 100:.2f}.")
    return _result(not reasons, reasons)


def devon_proof(entry: dict, listing: dict) -> dict:
    reasons = []
    note = _text(entry.get("note")).strip()
    if len(note) < MIN_NOTE_CHARS:
        reasons.append(f"Devon (proof): bid note is too short ({len(note)} chars; minimum {MIN_NOTE_CHARS}).")
    if len(note) > MAX_NOTE_CHARS:
        reasons.append(f"Devon (proof): bid note exceeds {MAX_NOTE_CHARS} characters.")
    if any(p.search(note) for p in _GENERIC):
        reasons.append("Devon (proof): bid note is generic boilerplate.")
    if note and not _PROOF.search(note):
        reasons.append("Devon (proof): bid note does not reference the pre-built deliverable or evidence.")
    if not _truthy(entry.get("deliverable_ready")):
        reasons.append("Devon (proof): deliverable_ready is not true.")
    if not _text(entry.get("deliverable_summary")).strip():
        reasons.append("Devon (proof): deliverable_summary is missing.")
    return _result(not reasons, reasons)


def evaluate_ready_bid(entry: dict, listing: dict | None, now: datetime | None = None,
                       max_auto_bid_cents: int = MAX_AUTO_BID_CENTS) -> dict:
    """Run all four QA reviewers. Missing listing fails closed."""
    entry = entry if isinstance(entry, dict) else {}
    if not isinstance(listing, dict) or not listing:
        missing = ["Listing details are unavailable; failing closed."]
        agents = {a["key"]: _result(False, list(missing)) for a in QA_AGENTS}
    else:
        agents = {
            "avery_fit": avery_fit(entry, listing),
            "blake_rules": blake_rules(entry, listing, now),
            "cameron_pricing": cameron_pricing(entry, listing, max_auto_bid_cents),
            "devon_proof": devon_proof(entry, listing),
        }
    reasons: list[str] = []
    for a in QA_AGENTS:
        reasons.extend(agents[a["key"]]["reasons"])
    out = dict(agents)
    out["passed"] = all(agents[a["key"]]["passed"] for a in QA_AGENTS)
    out["reasons"] = reasons
    out["checked_at"] = (now or datetime.now(timezone.utc)).isoformat()
    return out
