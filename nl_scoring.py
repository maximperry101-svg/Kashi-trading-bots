"""Opportunity scoring per the New Life rubric (housing 30, income 25, hiring 20, speed 15, career 10).

Deterministic; unknown facts earn no credit and are reported as missing verification.
"""
import re

VEHICLE_MONTHLY = 663.0
FOOD_MONTHLY = 450.0
TAKE_HOME_RATIO = 0.80  # rough after-tax estimate; always labelled an estimate
MIN_SURPLUS, PREF_SURPLUS = 750.0, 1500.0
HOURS_PER_MONTH = 2080 / 12

THRESHOLDS = (("priority_application", 85), ("prepare_for_review", 75), ("investigate_further", 65))
CAREER_WORDS = ("paid training", "apprentice", "advancement", "career path", "promotion", "tuition", "on-the-job training")
VERIFY_FIELDS = ("opening", "url", "compensation", "housing", "housing_cost", "deposit", "meals",
                 "transportation", "start_date", "first_paycheck", "eligibility")


def monthly_gross(j):
    v = j.get("salary_max") or j.get("salary_min")
    if not v:
        return None
    mult = {"hour": HOURS_PER_MONTH, "hourly": HOURS_PER_MONTH, "week": 52 / 12, "month": 1, "year": 1 / 12}
    return float(v) * mult.get((j.get("salary_period") or "year").lower(), 1 / 12)


def estimate_surplus(j, facts):
    """Estimated monthly disposable income, or None when pay is unknown."""
    gross = monthly_gross(j)
    if gross is None:
        return None
    take_home = gross * TAKE_HOME_RATIO
    if j.get("housing"):
        housing = float(facts.get("housing_cost_monthly") or 0)
    elif facts.get("housing_cost_monthly") is not None:
        housing = float(facts["housing_cost_monthly"])
    else:
        housing = 1000.0  # conservative placeholder when housing cost is unverified
    food = 0.0 if facts.get("meals_provided") else FOOD_MONTHLY
    return round(take_home - VEHICLE_MONTHLY - food - housing, 2)


def tier_for(score):
    for name, cut in THRESHOLDS:
        if score >= cut:
            return name
    return "reject"


def score_job(j, profile=None, facts=None):
    """Return (score, reasons, details). `profile` is the public skills profile (optional)."""
    facts = facts or {}
    profile = profile or {}
    reasons, details = [], {}
    text = ((j.get("title") or "") + " " + (j.get("description") or "")).lower()

    # housing & relocation (30)
    h = 0.0
    if j.get("housing"):
        h += 22; reasons.append("Housing: employer-provided")
        if facts.get("housing_cost_monthly") in (0, 0.0): h += 2
    if j.get("relocation"):
        h += 4; reasons.append("Relocation assistance listed")
    if facts.get("deposit_usd") == 0 and j.get("housing"): h += 2
    if (facts.get("deposit_usd") or 0) > 0: h -= 6; reasons.append("Upfront deposit required")
    h = max(0, min(30, h))

    # disposable income (25)
    surplus = estimate_surplus(j, facts)
    details["estimated_monthly_surplus"] = surplus
    if surplus is None:
        i = 0; reasons.append("Pay undisclosed; verify compensation")
    else:
        i = 25 * max(0.0, min(1.0, surplus / PREF_SURPLUS))
        reasons.append("Estimated surplus $%s/mo (%s)" % (format(surplus, ",.0f"), "meets" if surplus >= MIN_SURPLUS else "below") + " $750 minimum")
    # hiring likelihood (20)
    hits = [s for s in profile.get("skills", []) if s.lower() in text]
    hl = min(8, 2 * len(hits))
    if hits: reasons.append("Skill matches: " + ", ".join(hits[:6]))
    if facts.get("opening_verified"): hl += 8; reasons.append("Current opening verified")
    if j.get("url") and facts.get("url_verified"): hl += 4
    hl = min(20, hl)

    # speed (15)
    fp = facts.get("first_paycheck_days")
    sp = 0 if fp is None else (15 if fp <= 14 else 8 if fp <= 21 else 3)
    if fp is not None and fp <= 14: reasons.append("First paycheck within 14 days")
    if fp is None and facts.get("start_immediate"): sp = 6

    # career (10)
    cr = min(10, 5 * sum(w in text for w in CAREER_WORDS))
    if (j.get("employment_type") or "").lower() in ("full-time", "full time", "permanent"): cr = min(10, cr + 3)
    if cr: reasons.append("Training/advancement signals")

    score = h + i + hl + sp + cr
    missing = missing_verification(j, facts)
    # Unverified openings can never reach the application tiers.
    if "opening" in missing or "url" in missing:
        score = min(score, 74)
    elif "compensation" in missing:
        score = min(score, 84)
    score = round(max(0, min(100, score)), 1)
    details.update(missing=missing, components={"housing": round(h, 1), "income": round(i, 1), "hiring": round(hl, 1), "speed": sp, "career": cr}, tier=tier_for(score))
    return score, reasons, details


def missing_verification(j, facts):
    m = []
    if not facts.get("opening_verified"): m.append("opening")
    if not (j.get("url") and facts.get("url_verified")): m.append("url")
    if not (j.get("salary_min") or j.get("salary_max")): m.append("compensation")
    for key, name in (("housing_cost_monthly", "housing_cost"), ("deposit_usd", "deposit"), ("meals_provided", "meals"),
                      ("transportation", "transportation"), ("start_date", "start_date"), ("first_paycheck_days", "first_paycheck"),
                      ("eligibility", "eligibility")):
        if facts.get(key) is None: m.append(name)
    if not j.get("housing") and "housing" not in m and facts.get("housing_available") is None: m.append("housing")
    return m


def dedupe_key(company, title):
    norm = lambda s: re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()
    return norm(company) + "|" + norm(title)
