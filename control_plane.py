"""Owner-authenticated control plane for the AI Headquarters staging app."""
import os, sqlite3, time, hmac, hashlib, base64, json
from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

DB = os.getenv("DATABASE_PATH", "/data/agent.db")
router = APIRouter()
AGENTS = {
    "market-scout": {"enabled": True, "research": True, "analysis": False, "chat_enabled": True, "auto_bid": False},
    "bounty-bidder": {"enabled": True, "research": True, "analysis": False, "chat_enabled": True, "auto_bid": True},
    "supervisor": {"enabled": True, "research": True, "analysis": False, "chat_enabled": True, "auto_bid": False},
    "trader_fundamentals": {"enabled": True, "research": True, "analysis": True, "chat_enabled": True, "auto_bid": False},
    "trader_rules": {"enabled": True, "research": True, "analysis": True, "chat_enabled": True, "auto_bid": False},
    "trader_quant": {"enabled": True, "research": True, "analysis": True, "chat_enabled": True, "auto_bid": False},
    "trader_contrarian": {"enabled": True, "research": True, "analysis": True, "chat_enabled": True, "auto_bid": False},
}
ALLOWED = set(next(iter(AGENTS.values())).keys())

class LoginBody(BaseModel):
    password: str = Field(min_length=1, max_length=256)

def _conn():
    os.makedirs(os.path.dirname(DB) or ".", exist_ok=True)
    c = sqlite3.connect(DB, timeout=30)
    c.row_factory = sqlite3.Row
    c.execute("""CREATE TABLE IF NOT EXISTS agent_controls (
        agent_id TEXT PRIMARY KEY, settings_json TEXT NOT NULL, updated_at TEXT NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS control_audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT, created_at TEXT NOT NULL,
        agent_id TEXT NOT NULL, changes_json TEXT NOT NULL)""")
    for agent_id, defaults in AGENTS.items():
        c.execute("INSERT OR IGNORE INTO agent_controls(agent_id,settings_json,updated_at) VALUES(?,?,datetime('now'))",
                  (agent_id, json.dumps(defaults)))
    c.commit()
    return c

def get_agent_settings(agent_id: str) -> dict:
    if agent_id not in AGENTS:
        return {"enabled": False, "research": False, "analysis": False, "chat_enabled": False, "auto_bid": False}
    # Avoid taking the writer lock on every worker permission check.
    c = sqlite3.connect(DB, timeout=3) if os.path.isfile(DB) else _conn()
    c.row_factory = sqlite3.Row
    try:
        try:
            row = c.execute("SELECT settings_json FROM agent_controls WHERE agent_id=?", (agent_id,)).fetchone()
        except sqlite3.OperationalError as exc:
            if "no such table" not in str(exc):
                raise
            c.close()
            c = _conn()
            row = c.execute("SELECT settings_json FROM agent_controls WHERE agent_id=?", (agent_id,)).fetchone()
    finally:
        c.close()
    data = dict(AGENTS[agent_id])
    if row:
        try:
            saved = json.loads(row["settings_json"])
            data.update({k: bool(v) for k, v in saved.items() if k in ALLOWED})
        except Exception:
            pass
    return data

def all_agent_settings() -> dict:
    return {agent_id: get_agent_settings(agent_id) for agent_id in AGENTS}

def _sign(ts: str, secret: str) -> str:
    return hmac.new(secret.encode(), ts.encode(), hashlib.sha256).hexdigest()

def _valid_token(token: str, secret: str) -> bool:
    try:
        ts, sig = token.split(".", 1)
        age = time.time() - int(ts)
        return 0 <= age <= 43200 and hmac.compare_digest(sig, _sign(ts, secret))
    except Exception:
        return False

def require_owner(request: Request) -> None:
    secret = os.getenv("OWNER_CONTROL_PASSWORD", "").strip()
    if not secret:
        raise HTTPException(503, "Owner controls are not configured. Set OWNER_CONTROL_PASSWORD in the staging service.")
    auth = request.headers.get("authorization", "")
    token = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    if not token or not _valid_token(token, secret):
        raise HTTPException(401, "Owner login required or expired. Sign in again.")

@router.get("/api/owner/bootstrap")
def owner_bootstrap():
    return {"password_configured": bool(os.getenv("OWNER_CONTROL_PASSWORD", "").strip()),
            "session_hours": 12, "agents": list(AGENTS.keys())}

@router.post("/api/owner/login")
def owner_login(body: LoginBody):
    secret = os.getenv("OWNER_CONTROL_PASSWORD", "").strip()
    if not secret:
        raise HTTPException(503, "Owner password has not been configured on this staging service.")
    if not hmac.compare_digest(body.password, secret):
        raise HTTPException(401, "Incorrect owner password.")
    ts = str(int(time.time()))
    return {"token": ts + "." + _sign(ts, secret), "expires_in_seconds": 43200}

@router.get("/api/owner/settings")
def owner_settings(request: Request):
    require_owner(request)
    return {"agents": all_agent_settings(),
            "limits": {"live_trading": "requires separate owner approval; disabled",
                       "external_customer_contact": "not supported by the coordination workflow",
                       "spending": "case-by-case business case and available project funds; no automated purchasing interface",
                       "assignment_submission": "requires separate owner approval; not supported by the coordination workflow",
                       "agent_delegation": "owner-managed shared internal task queue; role prompts are not standalone agent connections"},
            "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}

@router.put("/api/owner/agents/{agent_id}")
def update_agent(agent_id: str, payload: dict, request: Request):
    require_owner(request)
    if agent_id not in AGENTS:
        raise HTTPException(404, "Unknown agent.")
    if not isinstance(payload, dict) or not payload:
        raise HTTPException(400, "Provide at least one setting.")
    unknown = set(payload) - ALLOWED
    if unknown:
        raise HTTPException(400, "Unsupported settings: " + ", ".join(sorted(unknown)))
    if any(not isinstance(v, bool) for v in payload.values()):
        raise HTTPException(400, "Every setting must be true or false.")
    settings = get_agent_settings(agent_id)
    settings.update(payload)
    if agent_id != "bounty-bidder":
        settings["auto_bid"] = False
    c = _conn()
    c.execute("UPDATE agent_controls SET settings_json=?,updated_at=datetime('now') WHERE agent_id=?",
              (json.dumps(settings), agent_id))
    c.execute("INSERT INTO control_audit(created_at,agent_id,changes_json) VALUES(datetime('now'),?,?)",
              (agent_id, json.dumps(payload)))
    c.commit()
    c.close()
    return {"agent_id": agent_id, "settings": settings, "saved": True}
