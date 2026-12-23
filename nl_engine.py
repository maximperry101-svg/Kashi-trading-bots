"""New Life engine: persistent-queue workers, task handlers and the OpenAI budget guard."""
import os, json, asyncio, hashlib
from datetime import datetime, timezone, timedelta

import nl_store as store
import nl_scoring as scoring
import nl_forms as forms

MODEL = os.getenv("NL_OPENAI_MODEL", "gpt-5-nano")
PRICES = {"gpt-5-nano": (0.05, 0.40), "gpt-5-mini": (0.25, 2.00)}  # USD per 1M tokens (input, output)
DAILY_BUDGET = float(os.getenv("NL_DAILY_API_BUDGET_USD", "0.50"))
DAILY_PREPARE_MAX = int(os.getenv("NL_DAILY_APPLICATION_MAX", "10"))
WEEKLY_MAX = int(os.getenv("NL_WEEKLY_APPLICATION_MAX", "50"))
DATA_DIR = lambda: os.getenv("NL_DATA_DIR", "/data/newlife")
WORKER_COUNT = int(os.getenv("NL_WORKERS", "2"))
POLL_SECONDS = float(os.getenv("NL_POLL_SECONDS", "5"))


def _conn():
    import new_life
    return new_life.conn()


def _j(v, default):
    try:
        return json.loads(v) if v else default
    except Exception:
        return default


# ---- OpenAI ------------------------------------------------------------------------------------------------
def openai_client():
    key = os.getenv("OPENAI_API_KEY") or os.getenv("openai_api_key") or os.getenv("OpenAI_API_KEY")
    if not key or os.getenv("OPENAI_API_ENABLED", "1") in ("0", "false"):
        return None
    from openai import AsyncOpenAI
    return AsyncOpenAI(api_key=key.strip())


def cost_of(model, tin, tout):
    pin, pout = PRICES.get(model, (0.25, 2.00))
    return (tin * pin + tout * pout) / 1_000_000


def budget_left(c):
    return max(0.0, DAILY_BUDGET - store.spent_today(c))


async def verify_openai():
    """Authenticate with a zero-token call (model retrieval). Never returns or logs the key."""
    client = openai_client()
    if not client:
        return {"ok": False, "error": "OPENAI_API_KEY is not configured"}
    try:
        m = await client.models.retrieve(MODEL)
        return {"ok": True, "model": m.id}
    except Exception as exc:
        return {"ok": False, "error": type(exc).__name__ + ": " + str(exc)[:160].replace(os.getenv("OPENAI_API_KEY", "\0"), "***")}


async def _resolve_unknown(c, fields, profile, job):
    """AI only for unresolved, non-sensitive, required fields; cached; stops at the daily budget."""
    client = openai_client()
    out = {}
    for f in fields:
        if f["status"] != "unknown" or not f["required"] or f["type"] in ("file", "radio", "checkbox") or not f["label"]:
            continue
        key = hashlib.sha256((f["label"].lower() + "|" + (job.get("company") or "")).encode()).hexdigest()
        row = c.execute("SELECT answer FROM nl_answer_cache WHERE key=?", (key,)).fetchone()
        if row:
            if row[0]: out[f["label"]] = row[0]
            continue
        if not client or budget_left(c) <= 0.01:
            continue
        answer, (tin, tout) = await forms.ai_resolve(client, MODEL, f["label"], profile, job)
        store.record_usage(c, MODEL, "form_field", tin, tout, cost_of(MODEL, tin, tout))
        c.execute("INSERT OR REPLACE INTO nl_answer_cache(key,answer,created_at) VALUES(?,?,?)", (key, answer or "", store.now()))
        c.commit()
        if answer: out[f["label"]] = answer
    return out


# ---- limits ------------------------------------------------------------------------------------------------
def prepared_today(c):
    return c.execute("SELECT COUNT(*) FROM nl_apps WHERE substr(created_at,1,10)=?", (store.today(),)).fetchone()[0]


def used_this_week(c):
    since = (datetime.now(timezone.utc) - timedelta(days=7)).isoformat()
    return c.execute("SELECT COUNT(*) FROM nl_apps WHERE created_at>=? AND status NOT IN ('rejected','failed')", (since,)).fetchone()[0]


def duplicate_exists(c, fp, job_id):
    return c.execute("SELECT 1 FROM nl_apps WHERE fingerprint=? AND job_id!=? AND status NOT IN ('rejected','failed') LIMIT 1", (fp, job_id)).fetchone() is not None


# ---- handlers ----------------------------------------------------------------------------------------------
async def h_direct(c, payload):
    """Director: assign work from real database state."""
    queued = {"discover": 0, "score": 0, "prepare": 0}
    if store.enqueue(c, "discover", dedupe_key="discover"): queued["discover"] += 1
    for r in c.execute("SELECT id FROM nl_jobs WHERE tier='' OR tier IS NULL LIMIT 50").fetchall():
        if store.enqueue(c, "score", {"job_id": r["id"]}, dedupe_key="score:%d" % r["id"]): queued["score"] += 1
    room = min(DAILY_PREPARE_MAX - prepared_today(c), WEEKLY_MAX - used_this_week(c))
    if room > 0 and store.load_private_profile(c):
        for r in c.execute("""SELECT id FROM nl_jobs WHERE tier IN ('priority_application','prepare_for_review')
                              AND id NOT IN (SELECT job_id FROM nl_apps) ORDER BY score DESC LIMIT ?""", (room,)).fetchall():
            if store.enqueue(c, "prepare", {"job_id": r["id"]}, dedupe_key="prepare:%d" % r["id"]): queued["prepare"] += 1
    return queued


async def h_discover(c, payload):
    import new_life
    return await new_life.discover_public_jobs()


async def h_score(c, payload):
    import new_life
    return new_life.rescore(c, payload["job_id"])


async def h_prepare(c, payload):
    job_id = payload["job_id"]
    job = c.execute("SELECT * FROM nl_jobs WHERE id=?", (job_id,)).fetchone()
    if not job: raise ValueError("job not found")
    job = dict(job)
    profile = store.load_private_profile(c)
    if not profile: raise RuntimeError("private profile not imported")
    if job["tier"] not in ("priority_application", "prepare_for_review") and not payload.get("force"):
        return {"skipped": "below preparation threshold"}
    fp = forms.fingerprint(job["company"], job["title"], job["url"])
    if duplicate_exists(c, fp, job_id) or c.execute("SELECT 1 FROM nl_apps WHERE job_id=?", (job_id,)).fetchone():
        return {"skipped": "duplicate application prevented"}
    if prepared_today(c) >= DAILY_PREPARE_MAX or used_this_week(c) >= WEEKLY_MAX:
        raise RuntimeError("application limit reached; retry later")
    resume = forms.build_resume_text(profile, job)
    cover = forms.build_cover_letter(profile, job)
    path = forms.write_resume_pdf(resume, os.path.join(DATA_DIR(), "resumes", "job-%d.pdf" % job_id))
    t = store.now()
    c.execute("INSERT INTO nl_apps(job_id,status,draft,fingerprint,resume_path,created_at,updated_at) VALUES(?,'preparing',?,?,?,?,?)",
              (job_id, cover, fp, path, t, t))
    c.commit()
    app_id = c.execute("SELECT id FROM nl_apps WHERE job_id=?", (job_id,)).fetchone()[0]
    store.enqueue(c, "populate", {"app_id": app_id}, dedupe_key="populate:%d" % app_id)
    return {"app_id": app_id}


def _owner_overrides(app):
    return _j(app["owner_answers"], {})


async def h_populate(c, payload):
    app = dict(c.execute("SELECT * FROM nl_apps WHERE id=?", (payload["app_id"],)).fetchone())
    job = dict(c.execute("SELECT * FROM nl_jobs WHERE id=?", (app["job_id"],)).fetchone())
    profile = store.load_private_profile(c)
    answers = forms.build_answers(profile, job)
    shot = os.path.join(DATA_DIR(), "screens", "app-%d.png" % app["id"])
    overrides = _owner_overrides(app)
    fields, outcome = await forms.populate(job["url"], answers, overrides, app["resume_path"], shot)
    ai = await _resolve_unknown(c, fields, profile, job)
    if ai:
        fields, outcome = await forms.populate(job["url"], answers, {**ai, **overrides}, app["resume_path"], shot)
        for f in fields:
            if f["label"] in ai and f["label"] not in overrides and f["status"] == "owner": f["status"] = "ai"
    missing = forms.unresolved(fields)
    blocker = "CAPTCHA present; owner must complete this application manually" if outcome["captcha"] else None
    resume_text = forms.build_resume_text(profile, job)
    problems = forms.qc_check(profile, job, resume_text, fields)
    if not fields: problems.append("No supported application form fields found at the URL")
    status = "pending_approval" if not (problems or blocker or missing) else "needs_info"
    c.execute("UPDATE nl_apps SET status=?,fields=?,missing=?,blocker=?,screenshot_path=?,updated_at=? WHERE id=?",
              (status, json.dumps(fields), json.dumps(missing + [{"label": p, "status": "qc"} for p in problems]), blocker, shot, store.now(), app["id"]))
    c.execute("UPDATE nl_jobs SET status='application_draft',updated_at=? WHERE id=?", (store.now(), job["id"]))
    c.commit()
    return {"status": status, "fields": len(fields), "missing": len(missing), "qc_problems": problems}


async def h_submit(c, payload):
    app = dict(c.execute("SELECT * FROM nl_apps WHERE id=?", (payload["app_id"],)).fetchone())
    if app["status"] != "approved" or not app["approved_at"]:
        raise RuntimeError("submission requires explicit owner approval")
    job = dict(c.execute("SELECT * FROM nl_jobs WHERE id=?", (app["job_id"],)).fetchone())
    profile = store.load_private_profile(c)
    answers = forms.build_answers(profile, job)
    saved = {f["label"]: f["value"] for f in _j(app["fields"], []) if f["status"] in ("ai", "owner") and f["value"]}
    fields, outcome = await forms.populate(job["url"], answers, {**saved, **_owner_overrides(app)}, app["resume_path"],
                                           app["screenshot_path"] or os.path.join(DATA_DIR(), "screens", "app-%d.png" % app["id"]), submit=True)
    if outcome["captcha"]:
        c.execute("UPDATE nl_apps SET status='needs_info',blocker=?,updated_at=? WHERE id=?", ("CAPTCHA present; owner must submit manually", store.now(), app["id"]))
        c.commit(); return {"blocked": "captcha"}
    if not outcome["submitted"]:
        raise RuntimeError("submit control not found")
    c.execute("UPDATE nl_apps SET status='submitted',submitted_at=?,confirmation=?,updated_at=? WHERE id=?",
              (store.now(), outcome.get("confirmation", "")[:600], store.now(), app["id"]))
    c.execute("UPDATE nl_jobs SET status='applied',updated_at=? WHERE id=?", (store.now(), job["id"]))
    c.commit()
    return {"submitted": True}


async def h_verify(c, payload):
    """Check the direct URL is live and the title appears on the page. Findings are evidence, not proof; owner confirms."""
    import httpx, re, new_life
    job = dict(c.execute("SELECT * FROM nl_jobs WHERE id=?", (payload["job_id"],)).fetchone())
    facts = _j(job.get("facts"), {})
    async with httpx.AsyncClient(timeout=25, follow_redirects=True, headers={"User-Agent": "Mozilla/5.0 NewLifeVerifier/1.0"}) as http:
        resp = await http.get(job["url"])
    text = re.sub(r"<[^>]+>", " ", resp.text).lower()
    words = [w for w in re.findall(r"[a-z]{4,}", (job["title"] or "").lower())]
    facts["url_verified"] = resp.status_code == 200
    facts["opening_verified"] = resp.status_code == 200 and bool(words) and all(w in text for w in words)
    facts["verified_at"] = store.now()
    c.execute("UPDATE nl_jobs SET facts=? WHERE id=?", (json.dumps(facts), job["id"])); c.commit()
    r = new_life.rescore(c, job["id"])
    return {"http_status": resp.status_code, **{k: facts[k] for k in ("url_verified", "opening_verified")}, **r}


HANDLERS = {"verify": h_verify, "direct": h_direct, "discover": h_discover, "score": h_score, "prepare": h_prepare,
            "populate": h_populate, "submit": h_submit}


# ---- worker loop -------------------------------------------------------------------------------------------
async def run_one(c, worker):
    """Claim and execute a single task. Returns the task or None."""
    task = store.claim(c, worker)
    if not task:
        return None
    role = store.KIND_ROLE.get(task["kind"], "director")
    store.heartbeat(c, worker, role, "working", "%s #%d" % (task["kind"], task["id"]))
    try:
        result = await HANDLERS[task["kind"]](c, json.loads(task["payload"]))
        store.complete(c, task["id"], result)
    except Exception as exc:
        status = store.fail(c, task, "%s: %s" % (type(exc).__name__, exc))
        store.event(c, "task_" + status, {"task": task["id"], "kind": task["kind"], "error": str(exc)[:200]})
    return task


DIRECT_INTERVAL = int(os.getenv("NL_DIRECT_INTERVAL_SECONDS", "300"))


def direct_due(c):
    last = store.get_state(c, "last_direct")
    return not last or (datetime.now(timezone.utc) - datetime.fromisoformat(last)).total_seconds() >= DIRECT_INTERVAL


async def worker_loop(name, stop):
    c = _conn()
    leader = name.endswith("-0")
    try:
        while not stop.is_set():
            try:
                running = store.engine_running(c)
                store.heartbeat(c, name, "director" if leader else "worker", "idle" if running else "paused")
                if running and leader:
                    store.recover_stale(c)
                    if direct_due(c):
                        store.set_state(c, "last_direct", store.now())
                        store.enqueue(c, "direct", dedupe_key="direct")
                if not (running and await run_one(c, name)):
                    await asyncio.sleep(POLL_SECONDS)
            except Exception as exc:
                store.event(c, "worker_error", {"worker": name, "error": str(exc)[:200]})
                await asyncio.sleep(POLL_SECONDS)
    finally:
        c.close()


def start_workers():
    stop = asyncio.Event()
    tasks = [asyncio.create_task(worker_loop("worker-%d" % i, stop)) for i in range(WORKER_COUNT)]
    return stop, tasks
