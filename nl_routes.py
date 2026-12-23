"""New Life command-center routes: login, engine controls, private profile, tasks, verification, dashboard data."""
import json, yaml
from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
import new_life, nl_store as store, nl_engine as engine, nl_scoring
from new_life import require_owner, owner_secret, COOKIE

public = APIRouter()
api = APIRouter(prefix="/api/new-life", tags=["New Life command center"], dependencies=[Depends(require_owner)])


class LoginIn(BaseModel):
    token: str


@public.post("/new-life/login")
def login(body: LoginIn, response: Response):
    import hmac, time
    secret = owner_secret()
    if not secret: raise HTTPException(503, "NL_OWNER_TOKEN is not configured")
    time.sleep(0.5)  # blunt brute-force throttle
    if not hmac.compare_digest(body.token, secret): raise HTTPException(401, "Invalid token")
    response.set_cookie(COOKIE, store.sign_session(secret), httponly=True, secure=True, samesite="strict", max_age=14 * 86400)
    return {"ok": True}


@public.post("/new-life/logout")
def logout(response: Response):
    response.delete_cookie(COOKIE); return {"ok": True}


@public.get("/new-life", response_class=HTMLResponse)
def command_center():
    from nl_ui import PAGE
    return PAGE


class EngineIn(BaseModel):
    action: str  # START | PAUSE


@api.post("/engine")
def engine_control(body: EngineIn):
    c = new_life.conn()
    try:
        a = body.action.upper()
        if a not in ("START", "PAUSE"): raise HTTPException(400, "action must be START or PAUSE")
        store.set_state(c, "engine", "running" if a == "START" else "paused")
        store.event(c, "engine_" + a.lower(), {})
        return {"engine": store.get_state(c, "engine")}
    finally: c.close()


class ProfileImport(BaseModel):
    content: str  # JSON or YAML with APPLICANT / RESUME / RELOCATION / FIRST_LIVE_TEST sections


@api.put("/private-profile")
def import_profile(body: ProfileImport):
    c = new_life.conn()
    try:
        try:
            store.save_private_profile(c, yaml.safe_load(body.content))
        except (ValueError, yaml.YAMLError) as exc:
            raise HTTPException(400, "Invalid profile: " + str(exc)[:120])
        except RuntimeError as exc:
            raise HTTPException(503, str(exc))
        return {"saved": True, "sections": sorted(store.load_private_profile(c))}
    finally: c.close()


@api.get("/private-profile/status")
def profile_status():
    """Presence and gaps only; never returns personal data."""
    c = new_life.conn()
    try:
        p = store.load_private_profile(c)
        if not p: return {"imported": False, "missing": ["profile not imported"]}
        a, r = p.get("applicant", {}), p.get("resume", {})
        gaps = [k for k in ("references", "exact_employment_dates", "mailing_address") if a.get(k) in (None, "", "requires_owner_input")]
        return {"imported": True, "sections": sorted(p), "missing": gaps,
                "has_resume": bool(r.get("employment_history"))}
    finally: c.close()


class AnswerIn(BaseModel):
    answers: dict[str, str]


@api.post("/applications/{app_id}/answers")
def owner_answers(app_id: int, body: AnswerIn):
    """UPDATE_PROFILE for one application: private answers to missing/sensitive fields; re-populates the form."""
    c = new_life.conn()
    try:
        a = c.execute("SELECT * FROM nl_apps WHERE id=?", (app_id,)).fetchone()
        if not a: raise HTTPException(404, "Application not found")
        if a["status"] in ("submitted", "submitting"): raise HTTPException(409, "Already submitted")
        merged = {**json.loads(a["owner_answers"] or "{}"), **body.answers}
        c.execute("UPDATE nl_apps SET owner_answers=?,status='preparing',updated_at=? WHERE id=?", (json.dumps(merged), store.now(), app_id))
        c.commit()
        return {"queued": bool(store.enqueue(c, "populate", {"app_id": app_id}, dedupe_key="populate:%d" % app_id))}
    finally: c.close()


@api.post("/applications/{app_id}/reject")
def reject_application(app_id: int):
    c = new_life.conn()
    try:
        c.execute("UPDATE nl_apps SET status='rejected',updated_at=? WHERE id=? AND status NOT IN ('submitted')", (store.now(), app_id)); c.commit()
        return {"rejected": True}
    finally: c.close()


@api.post("/opportunities/{job_id}/reject")
def reject_opportunity(job_id: int):
    c = new_life.conn()
    try:
        c.execute("UPDATE nl_jobs SET status='rejected',tier='reject',updated_at=? WHERE id=?", (store.now(), job_id)); c.commit()
        return {"rejected": True}
    finally: c.close()


class FactsIn(BaseModel):
    facts: dict


@api.post("/opportunities/{job_id}/facts")
def set_facts(job_id: int, body: FactsIn):
    """Record owner/employer-verified facts (housing cost, deposit, meals, first paycheck...) and rescore."""
    c = new_life.conn()
    try:
        row = c.execute("SELECT facts FROM nl_jobs WHERE id=?", (job_id,)).fetchone()
        if not row: raise HTTPException(404, "Opportunity not found")
        facts = {**json.loads(row[0] or "{}"), **body.facts}
        c.execute("UPDATE nl_jobs SET facts=? WHERE id=?", (json.dumps(facts), job_id)); c.commit()
        return new_life.rescore(c, job_id)
    finally: c.close()


@api.post("/opportunities/{job_id}/verify")
def verify_job(job_id: int):
    c = new_life.conn()
    try: return {"task_id": store.enqueue(c, "verify", {"job_id": job_id}, dedupe_key="verify:%d" % job_id)}
    finally: c.close()


@api.post("/first-live-test")
def first_live_test():
    """Create the Roche Harbor Resort opportunity (unverified) and queue verification. Pay/housing terms are NOT assumed."""
    c = new_life.conn()
    try:
        p = store.load_private_profile(c) or {}
        ft = p.get("first_live_test") or {}
        url = ft.get("application_url") or "https://www.coolworks.com/roche-harbor-resort/job-app"
        job = new_life.JobIn(external_id="coolworks:roche-harbor-resort:maintenance", title=ft.get("preferred_position") or "Maintenance",
                             company=ft.get("employer") or "Roche Harbor Resort", location="Washington", url=url, source="CoolWorks",
                             employment_type="Full-time", housing=bool(ft.get("employee_housing_required", True)))
    finally: c.close()
    saved = new_life.add_job(job)["opportunity"]
    c = new_life.conn()
    try:
        store.enqueue(c, "verify", {"job_id": saved["id"]}, dedupe_key="verify:%d" % saved["id"])
        return {"job_id": saved["id"], "next": "Verify, then POST /opportunities/{id}/draft to populate the form for review."}
    finally: c.close()


@api.post("/tasks/{task_id}/retry")
def retry(task_id: int):
    c = new_life.conn()
    try: return {"retried": bool(store.retry_task(c, task_id))}
    finally: c.close()


@api.post("/openai/verify")
async def openai_verify():
    return await engine.verify_openai()


@api.get("/dashboard")
def dashboard():
    """Real database records only."""
    c = new_life.conn()
    try:
        q = lambda sql, *a: c.execute(sql, a).fetchone()[0]
        apps = {r[0]: r[1] for r in c.execute("SELECT status,COUNT(*) FROM nl_apps GROUP BY status")}
        tasks = {r[0]: r[1] for r in c.execute("SELECT status,COUNT(*) FROM nl_tasks GROUP BY status")}
        profile = store.load_private_profile(c) if (owner_secret()) else None
        top = [dict(r) for r in c.execute("SELECT id,title,company,location,url,score,tier,housing,missing_verification FROM nl_jobs WHERE status!='rejected' ORDER BY score DESC LIMIT 15")]
        for t in top: t["missing_verification"] = json.loads(t["missing_verification"] or "[]")
        awaiting = [dict(r) for r in c.execute("SELECT a.id,a.status,a.missing,a.blocker,a.screenshot_path,j.title,j.company,j.score FROM nl_apps a JOIN nl_jobs j ON j.id=a.job_id WHERE a.status IN ('pending_approval','needs_info') ORDER BY a.updated_at DESC")]
        for a in awaiting: a["missing"] = json.loads(a["missing"] or "[]")
        return {
            "service_health": "ok", "engine": store.get_state(c, "engine", "paused"), "profile_imported": bool(profile),
            "heartbeats": store.heartbeats(c), "roles": store.ROLES, "tasks": tasks,
            "active_tasks": [dict(r) for r in c.execute("SELECT id,kind,status,attempts,locked_by FROM nl_tasks WHERE status IN ('queued','running') ORDER BY id LIMIT 20")],
            "opportunities": q("SELECT COUNT(*) FROM nl_jobs"), "top_opportunities": top,
            "applications": apps, "awaiting_approval": awaiting,
            "confirmed_submissions": apps.get("submitted", 0),
            "employer_responses": q("SELECT COUNT(*) FROM nl_apps WHERE response IS NOT NULL AND response!=''"),
            "api": {"spent_today_usd": round(store.spent_today(c), 4), "daily_budget_usd": engine.DAILY_BUDGET, "model": engine.MODEL,
                    "calls_today": q("SELECT COUNT(*) FROM nl_api_usage WHERE day=?", store.today())},
            "errors": [dict(r) for r in c.execute("SELECT id,kind,status,error FROM nl_tasks WHERE status IN ('failed','blocked') ORDER BY updated_at DESC LIMIT 10")],
        }
    finally: c.close()
