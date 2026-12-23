"""New Life persistence: encrypted private profile, task queue, heartbeats, API usage.

All functions take an open sqlite3 connection from new_life.conn().
"""
import os, json, base64, hashlib, hmac, time
from datetime import datetime, timezone, timedelta

STALE_TASK_SECONDS = 600
BACKOFF_SECONDS = (30, 120, 600)

ROLES = {
    "director": "Allocates work, resolves bottlenecks, prioritizes measurable employment outcomes.",
    "recruiter": "Discovers and deduplicates verified openings.",
    "financial_analyst": "Scores opportunities by real disposable income and relocation feasibility.",
    "application_specialist": "Prepares truthful resumes, cover letters and populated forms.",
    "quality_controller": "Verifies facts, eligibility and duplicate prevention before owner review.",
    "tracker": "Tracks submissions, confirmations, responses and follow-ups.",
}
KIND_ROLE = {"discover": "recruiter", "score": "financial_analyst", "prepare": "application_specialist",
             "populate": "application_specialist", "qa": "quality_controller", "submit": "tracker",
             "direct": "director", "verify": "recruiter"}


def now():
    return datetime.now(timezone.utc).isoformat()


def ensure_schema(c):
    c.execute("CREATE TABLE IF NOT EXISTS nl_state(key TEXT PRIMARY KEY,value TEXT NOT NULL)")
    c.execute("CREATE TABLE IF NOT EXISTS nl_private_profile(id INTEGER PRIMARY KEY CHECK(id=1),blob TEXT NOT NULL,updated_at TEXT NOT NULL)")
    c.execute("""CREATE TABLE IF NOT EXISTS nl_tasks(
      id INTEGER PRIMARY KEY AUTOINCREMENT,kind TEXT NOT NULL,payload TEXT NOT NULL DEFAULT '{}',
      status TEXT NOT NULL DEFAULT 'queued',attempts INTEGER NOT NULL DEFAULT 0,max_attempts INTEGER NOT NULL DEFAULT 3,
      run_after TEXT NOT NULL,locked_by TEXT,locked_at TEXT,result TEXT,error TEXT,dedupe_key TEXT UNIQUE,
      created_at TEXT NOT NULL,updated_at TEXT NOT NULL)""")
    c.execute("CREATE TABLE IF NOT EXISTS nl_heartbeats(worker TEXT PRIMARY KEY,role TEXT,state TEXT,current_task TEXT,last_beat TEXT NOT NULL)")
    c.execute("CREATE TABLE IF NOT EXISTS nl_api_usage(id INTEGER PRIMARY KEY AUTOINCREMENT,day TEXT,model TEXT,purpose TEXT,input_tokens INTEGER,output_tokens INTEGER,cost_usd REAL,created_at TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS nl_answer_cache(key TEXT PRIMARY KEY,answer TEXT,created_at TEXT)")
    c.execute("CREATE TABLE IF NOT EXISTS nl_events(id INTEGER PRIMARY KEY AUTOINCREMENT,ts TEXT,kind TEXT,detail TEXT)")
    for table, cols in {
        "nl_jobs": {"facts": "TEXT DEFAULT '{}'", "tier": "TEXT DEFAULT ''", "missing_verification": "TEXT DEFAULT '[]'",
                    "dedupe_key": "TEXT"},
        "nl_apps": {"fields": "TEXT DEFAULT '[]'", "missing": "TEXT DEFAULT '[]'", "owner_answers": "TEXT DEFAULT '{}'",
                    "fingerprint": "TEXT", "resume_path": "TEXT", "screenshot_path": "TEXT", "confirmation": "TEXT",
                    "submitted_at": "TEXT", "blocker": "TEXT", "response": "TEXT"},
    }.items():
        have = {r[1] for r in c.execute(f"PRAGMA table_info({table})")}
        for name, decl in cols.items():
            if name not in have:
                c.execute(f"ALTER TABLE {table} ADD COLUMN {name} {decl}")
    c.commit()


def event(c, kind, detail):
    c.execute("INSERT INTO nl_events(ts,kind,detail) VALUES(?,?,?)", (now(), kind, json.dumps(detail, default=str)[:4000]))
    c.commit()


# ---- state -----------------------------------------------------------------
def get_state(c, key, default=None):
    r = c.execute("SELECT value FROM nl_state WHERE key=?", (key,)).fetchone()
    return r[0] if r else default


def set_state(c, key, value):
    c.execute("INSERT INTO nl_state(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))
    c.commit()


def engine_running(c):
    return get_state(c, "engine", "paused") == "running"


# ---- encrypted private profile ----------------------------------------------
def _fernet():
    from cryptography.fernet import Fernet
    secret = os.getenv("NL_ENCRYPTION_KEY") or os.getenv("NL_OWNER_TOKEN") or ""
    if not secret:
        raise RuntimeError("NL_ENCRYPTION_KEY or NL_OWNER_TOKEN must be set before private data can be stored")
    return Fernet(base64.urlsafe_b64encode(hashlib.sha256(b"newlife:" + secret.encode()).digest()))


PROFILE_SECTIONS = ("applicant", "resume", "relocation", "first_live_test")


def normalize_profile(raw):
    """Accept dict (JSON/YAML) with upper/lower-case section names; keep only known sections."""
    if not isinstance(raw, dict):
        raise ValueError("Profile must be a mapping")
    out = {str(k).lower(): v for k, v in raw.items() if str(k).lower() in PROFILE_SECTIONS}
    if "applicant" not in out:
        raise ValueError("Profile must include an APPLICANT section")
    return out


def save_private_profile(c, profile):
    token = _fernet().encrypt(json.dumps(normalize_profile(profile)).encode()).decode()
    c.execute("INSERT INTO nl_private_profile(id,blob,updated_at) VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET blob=excluded.blob,updated_at=excluded.updated_at", (token, now()))
    c.commit()


def load_private_profile(c):
    r = c.execute("SELECT blob FROM nl_private_profile WHERE id=1").fetchone()
    if not r:
        return None
    return json.loads(_fernet().decrypt(r[0].encode()))


# ---- task queue ------------------------------------------------------------
def enqueue(c, kind, payload=None, dedupe_key=None, max_attempts=3, delay=0):
    """Insert a task; an existing live (queued/running/blocked) task with the same dedupe_key suppresses it."""
    if dedupe_key:
        old = c.execute("SELECT id,status FROM nl_tasks WHERE dedupe_key=?", (dedupe_key,)).fetchone()
        if old:
            if old["status"] in ("done", "failed"):
                c.execute("UPDATE nl_tasks SET dedupe_key=NULL WHERE id=?", (old["id"],))
            else:
                return None
    t = now(); after = (datetime.now(timezone.utc) + timedelta(seconds=delay)).isoformat()
    cur = c.execute("INSERT INTO nl_tasks(kind,payload,run_after,max_attempts,dedupe_key,created_at,updated_at) VALUES(?,?,?,?,?,?,?)",
                    (kind, json.dumps(payload or {}), after, max_attempts, dedupe_key, t, t))
    c.commit()
    return cur.lastrowid


def claim(c, worker, kinds=None):
    c.execute("BEGIN IMMEDIATE")
    try:
        sql = "SELECT * FROM nl_tasks WHERE status='queued' AND run_after<=?"
        args = [now()]
        if kinds:
            sql += " AND kind IN (%s)" % ",".join("?" * len(kinds)); args += list(kinds)
        row = c.execute(sql + " ORDER BY id LIMIT 1", args).fetchone()
        if not row:
            c.execute("COMMIT"); return None
        t = now()
        c.execute("UPDATE nl_tasks SET status='running',attempts=attempts+1,locked_by=?,locked_at=?,updated_at=? WHERE id=?", (worker, t, t, row["id"]))
        c.execute("COMMIT")
    except Exception:
        c.execute("ROLLBACK"); raise
    return dict(c.execute("SELECT * FROM nl_tasks WHERE id=?", (row["id"],)).fetchone())


def complete(c, task_id, result=None):
    c.execute("UPDATE nl_tasks SET status='done',result=?,error=NULL,locked_by=NULL,updated_at=? WHERE id=?", (json.dumps(result, default=str)[:4000], now(), task_id))
    c.commit()


def fail(c, task, error):
    """Bounded retry with backoff; permanent 'failed' once attempts are exhausted."""
    if task["attempts"] >= task["max_attempts"]:
        status, after = "failed", task["run_after"]
    else:
        status = "queued"
        after = (datetime.now(timezone.utc) + timedelta(seconds=BACKOFF_SECONDS[min(task["attempts"] - 1, len(BACKOFF_SECONDS) - 1)])).isoformat()
    c.execute("UPDATE nl_tasks SET status=?,error=?,run_after=?,locked_by=NULL,updated_at=? WHERE id=?", (status, str(error)[:500], after, now(), task["id"]))
    c.commit()
    return status


def block(c, task_id, reason):
    c.execute("UPDATE nl_tasks SET status='blocked',error=?,locked_by=NULL,updated_at=? WHERE id=?", (reason[:500], now(), task_id))
    c.commit()


def recover_stale(c, older_than=STALE_TASK_SECONDS):
    """Restart recovery: tasks left 'running' by a dead worker go back to the queue."""
    cutoff = (datetime.now(timezone.utc) - timedelta(seconds=older_than)).isoformat()
    cur = c.execute("UPDATE nl_tasks SET status='queued',locked_by=NULL,updated_at=? WHERE status='running' AND locked_at<?", (now(), cutoff))
    c.commit()
    return cur.rowcount


def retry_task(c, task_id):
    cur = c.execute("UPDATE nl_tasks SET status='queued',attempts=0,error=NULL,run_after=?,updated_at=? WHERE id=? AND status IN ('failed','blocked')", (now(), now(), task_id))
    c.commit()
    return cur.rowcount


# ---- heartbeats --------------------------------------------------------------
def heartbeat(c, worker, role, state, current_task=""):
    c.execute("INSERT INTO nl_heartbeats(worker,role,state,current_task,last_beat) VALUES(?,?,?,?,?) ON CONFLICT(worker) DO UPDATE SET role=excluded.role,state=excluded.state,current_task=excluded.current_task,last_beat=excluded.last_beat",
              (worker, role, state, current_task, now()))
    c.commit()


def heartbeats(c, stale_after=120):
    out = []
    for r in c.execute("SELECT * FROM nl_heartbeats ORDER BY worker"):
        d = dict(r)
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(d["last_beat"])).total_seconds()
        d["age_seconds"] = round(age); d["alive"] = age <= stale_after
        out.append(d)
    return out


# ---- API usage ---------------------------------------------------------------
def today():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def spent_today(c):
    return c.execute("SELECT COALESCE(SUM(cost_usd),0) FROM nl_api_usage WHERE day=?", (today(),)).fetchone()[0]


def record_usage(c, model, purpose, tin, tout, cost):
    c.execute("INSERT INTO nl_api_usage(day,model,purpose,input_tokens,output_tokens,cost_usd,created_at) VALUES(?,?,?,?,?,?,?)",
              (today(), model, purpose, tin, tout, cost, now()))
    c.commit()


# ---- signed owner sessions ---------------------------------------------------
def sign_session(secret, ttl=14 * 86400):
    exp = str(int(time.time()) + ttl)
    sig = hmac.new(secret.encode(), exp.encode(), hashlib.sha256).hexdigest()
    return exp + "." + sig


def verify_session(secret, cookie):
    try:
        exp, sig = cookie.split(".", 1)
        good = hmac.new(secret.encode(), exp.encode(), hashlib.sha256).hexdigest()
        return hmac.compare_digest(sig, good) and int(exp) > time.time()
    except Exception:
        return False
