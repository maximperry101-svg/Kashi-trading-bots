import os, json, asyncio, sqlite3, time, statistics, re
from datetime import datetime, timezone, timedelta
from contextlib import asynccontextmanager
from typing import Any
import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse
from openai import AsyncOpenAI
from task_ops import router as task_ops_router, task_worker as task_ops_worker
from bounty_ops import router as bounty_ops_router, bounty_worker as bounty_ops_worker
from ops_supervisor import router as ops_supervisor_router, supervisor_worker as ops_supervisor_worker
from office import router as office_router, studio_worker, _market_loop, _gloop
from control_plane import router as control_router, get_agent_settings, all_agent_settings
from watchdog import router as watchdog_router, worker_supervisor, watchdog_snapshot

DB=os.getenv("DATABASE_PATH","/data/agent.db")
MODEL=os.getenv("OPENAI_MODEL","gpt-5-mini")
# Run a bounded paper-research cycle every 15–30 minutes. Clamp stale Railway
# values so an old four-hour interval cannot silently throttle the worker.
INTERVAL=max(900,min(1800,int(os.getenv("CYCLE_INTERVAL_SECONDS","1800"))))
# Analyze 5–8 finalists per cycle; the previous min(1, ...) expression
# accidentally hard-locked the scanner to exactly one market.
MAX_MARKETS_PER_CYCLE=max(5,min(8,int(os.getenv("MAX_MARKETS_PER_CYCLE","5"))))
KALSHI_BASE=os.getenv("KALSHI_BASE_URL","https://external-api.kalshi.com/trade-api/v2").rstrip("/")
STARTING_BANKROLL=float(os.getenv("PAPER_STARTING_BANKROLL","500"))
MAX_TRADE=float(os.getenv("PAPER_MAX_TRADE","2"))
MAX_OPEN_EXPOSURE=float(os.getenv("PAPER_MAX_EXPOSURE","10"))
MIN_VOLUME=float(os.getenv("PAPER_MIN_VOLUME_24H","0"))
MIN_EDGE=float(os.getenv("PAPER_MIN_EDGE","0.10"))
client=None
OPENAI_KEY_CONFIGURED=False
running={"state":"starting","cycle":0,"last_cycle":None,"current_task":"Starting","last_error":None,"markets_seen":0,"paper_trades":0,"local_screen":{"as_of":None,"candidate_count":0,"top_candidates":[],"analysis_available":False}}
TEAM={
"trader_fundamentals":"INDEPENDENT TRADER 1 — FUNDAMENTALS. PRIME DIRECTIVE: find positive expected-value paper trades and grow the virtual account while protecting capital. Actively estimate probability from contract wording, event structure, base rates, and durable facts. Take a clear YES/NO stance when evidence supports it; do not default to PASS merely because certainty is impossible. Never invent live facts, sources, or evidence. PASS when settlement terms or essential facts cannot be verified. You cannot see other traders' work.",
"trader_rules":"INDEPENDENT TRADER 2 — CONTRACT SPECIALIST. PRIME DIRECTIVE: find profitable mispricing while avoiding settlement traps. Actively inspect settlement rules, authority, deadlines, exceptions, ambiguity, and unexpected resolution risks. Take a directional stance when the contract is clear and evidence supports it; PASS when a material rule is unclear. Never invent facts. You cannot see other traders' work.",
"trader_quant":"INDEPENDENT TRADER 3 — QUANTITATIVE. PRIME DIRECTIVE: identify positive expected-value paper trades. Compare estimated probability with executable asks, quantify edge, account for uncertainty and liquidity, and prefer the strongest risk-adjusted opportunities. Do not claim statistical validation without data. Take a stance when the measured edge clears the gate; PASS when inputs are inadequate.",
"trader_contrarian":"INDEPENDENT TRADER 4 — CONTRARIAN. PRIME DIRECTIVE: find profitable opportunities the market may have mispriced, not simply oppose consensus. Try to disprove the market price, then take a YES/NO stance if the evidence still supports a positive edge. Check hidden risks, selection bias, stale quotes, and why the price may be right. Never fabricate evidence. You cannot see other traders' work.",
}
OVERSEER_POLICY={"mode":"independent_paper_decisions","description":"Each trader may independently open a paper position when its own evidence, direction, confidence, and edge pass the common guardrails. No forced trades or historical edits.","min_confidence":0.55,"min_edge":0.08,"max_open_exposure_per_agent":10.0}

def openai_api_enabled():
 return os.getenv("OPENAI_API_ENABLED","false").strip().lower() in ("1","true","yes","on")
def now(): return datetime.now(timezone.utc).isoformat()
def db():
 os.makedirs(os.path.dirname(DB) or ".",exist_ok=True)
 c=sqlite3.connect(DB,timeout=30); c.row_factory=sqlite3.Row
 c.execute("PRAGMA journal_mode=WAL")
 c.execute("PRAGMA busy_timeout=30000")
 c.execute("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,ts TEXT,role TEXT,event TEXT,detail TEXT)")
 c.execute("""CREATE TABLE IF NOT EXISTS paper_trades(id INTEGER PRIMARY KEY,created_at TEXT,ticker TEXT,title TEXT,side TEXT,contracts INTEGER,entry_price REAL,entry_cost REAL,status TEXT DEFAULT 'open',settled_at TEXT,result TEXT,pnl REAL,analysis TEXT)""")
 cols=[r[1] for r in c.execute("PRAGMA table_info(paper_trades)").fetchall()]
 if "agent" not in cols: c.execute("ALTER TABLE paper_trades ADD COLUMN agent TEXT DEFAULT 'legacy'")
 c.execute("CREATE TABLE IF NOT EXISTS snapshots(ticker TEXT PRIMARY KEY,updated_at TEXT,data TEXT)")
 c.execute("CREATE TABLE IF NOT EXISTS app_state(key TEXT PRIMARY KEY,value TEXT)")
 c.execute("CREATE TABLE IF NOT EXISTS api_usage(id INTEGER PRIMARY KEY,ts TEXT,model TEXT,input_tokens INTEGER,output_tokens INTEGER,cost_usd REAL)")
 c.execute("""CREATE TABLE IF NOT EXISTS research_reports(id INTEGER PRIMARY KEY,created_at TEXT,report_date TEXT UNIQUE,model TEXT,report_json TEXT,estimated_cost_usd REAL)""")
 c.commit(); return c
def log(role,event,detail):
 serialized=json.dumps(detail,default=str)
 # Preserve valid JSON when event payloads exceed the storage limit.
 if len(serialized)>16000:
  serialized=json.dumps({"truncated":True,"preview":serialized[:15000]})
 c=db(); c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(now(),role,event,serialized)); c.commit(); c.close()

def api_cooldown_max_minutes() -> int:
 """Upper bound for any provider cooldown (API_COOLDOWN_MAX_MINUTES, default 60)."""
 try:
  value=int(float(os.getenv("API_COOLDOWN_MAX_MINUTES","60").strip() or 60))
 except (TypeError,ValueError):
  value=60
 return max(1,value)

def clear_api_cooldown(reason="manual_clear"):
 c=db()
 row=c.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone()
 c.execute("DELETE FROM app_state WHERE key='api_rate_limit_until'")
 c.commit(); c.close()
 previous=row["value"] if row else None
 log("system","api_cooldown_cleared",{"previous_until":previous,"reason":reason})
 return previous

def set_api_cooldown(minutes=40, reason="rate_limit"):
 try: minutes=float(minutes)
 except (TypeError,ValueError): minutes=40
 requested_minutes=minutes
 minutes=max(1,min(minutes,api_cooldown_max_minutes()))
 until=(datetime.now(timezone.utc)+timedelta(minutes=minutes)).isoformat()
 c=db(); c.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('api_rate_limit_until',?)",(until,)); c.commit(); c.close()
 log("system","api_cooldown_set",{"until":until,"reason":reason,"minutes":minutes,"requested_minutes":requested_minutes,"cap_minutes":api_cooldown_max_minutes()})
def retry_cooldown_minutes(error_text: str) -> int | None:
    """Honor an explicit provider retry window; return None when none is supplied."""
    match = re.search(r"(?:try again|retry) in\s+(?:(\d+)h)?\s*(?:(\d+)m)?\s*(?:(\d+(?:\.\d+)?)s)?", str(error_text), re.IGNORECASE)
    if not match or not any(match.groups()):
        return None
    hours, minutes, seconds = match.groups()
    total_seconds = int(hours or 0) * 3600 + int(minutes or 0) * 60 + float(seconds or 0)
    # Honor long provider retry windows (up to seven days) instead of retrying after an arbitrary 24-hour cap.
    return max(1, min(10080, int((total_seconds + 59) // 60)))

def api_cooldown_active():
 c=db()
 row=c.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone()
 if not row:
  c.close(); return False
 try:
  until=datetime.fromisoformat(row["value"])
  cooldown_event=c.execute("SELECT id FROM events WHERE role='system' AND event='api_cooldown_set' ORDER BY id DESC LIMIT 1").fetchone()
  error_event=c.execute("SELECT id,ts,detail FROM events WHERE (role='research_director' AND event='daily_review_failed') OR (role='system' AND event='team_analysis_failed') ORDER BY id DESC LIMIT 1").fetchone()
  if cooldown_event and error_event and error_event["id"]>cooldown_event["id"]:
   detail=json.loads(error_event["detail"])
   retry_minutes=retry_cooldown_minutes(str(detail.get("error","")))
   if retry_minutes is not None:
    provider_until=datetime.fromisoformat(error_event["ts"])+timedelta(minutes=retry_minutes)
    if provider_until < until:
     until=provider_until
     c.execute("UPDATE app_state SET value=? WHERE key='api_rate_limit_until'",(until.isoformat(),))
     c.commit()
     log_detail={"until":until.isoformat(),"retry_minutes":retry_minutes,"source_event_id":error_event["id"]}
     c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(now(),"system","api_cooldown_adjusted_to_provider_retry",json.dumps(log_detail)))
     c.commit()
  # Self-heal stale long pauses (for example a persisted 24h+ provider window):
  # never let a stored cooldown extend beyond API_COOLDOWN_MAX_MINUTES from now.
  if until.tzinfo is None: until=until.replace(tzinfo=timezone.utc)
  cap_until=datetime.now(timezone.utc)+timedelta(minutes=api_cooldown_max_minutes())
  if until>cap_until:
   previous_until=until
   until=cap_until
   c.execute("UPDATE app_state SET value=? WHERE key='api_rate_limit_until'",(until.isoformat(),))
   c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(now(),"system","api_cooldown_capped",json.dumps({"previous_until":previous_until.isoformat(),"until":until.isoformat(),"cap_minutes":api_cooldown_max_minutes()})))
   c.commit()
  c.close()
  return until>datetime.now(timezone.utc)
 except Exception:
  c.close(); return False
def num(x,default=0.0):
 try: return float(x)
 except (TypeError,ValueError): return default

def paper_trade_consensus(results: dict, yes_ask: float, no_ask: float) -> dict:
    """Require at least 75% agreement from two or more active analysts before paper fills."""
    roles = list(results.keys())
    required = max(2, (3 * len(roles) + 3) // 4)
    if len(roles) < 2 or any(not results[r].get("analysis_ok") for r in roles):
        return {"side": None, "eligible_roles": [], "agreement": 0, "required": required}
    eligible = {"yes": [], "no": []}
    for role in roles:
        result = results[role]
        probability = num(result.get("probability_yes"), -1)
        confidence = num(result.get("confidence"), -1)
        if not (0 <= probability <= 1 and 0 <= confidence <= 1):
            continue
        yes_edge = probability - yes_ask
        no_edge = (1 - probability) - no_ask
        side = "yes" if yes_edge >= no_edge else "no"
        edge = max(yes_edge, no_edge)
        price = yes_ask if side == "yes" else no_ask
        directional = str(result.get("recommendation", "PASS")).upper() == side.upper()
        if (directional and confidence >= OVERSEER_POLICY["min_confidence"]
                and edge >= OVERSEER_POLICY["min_edge"] and 0 < price < 1):
            eligible[side].append(role)
    for side in ("yes", "no"):
        if len(eligible[side]) >= required:
            return {"side": side, "eligible_roles": eligible[side], "agreement": len(eligible[side]), "required": required}
    return {"side": None, "eligible_roles": [], "agreement": max(len(eligible["yes"]), len(eligible["no"])), "required": required}

def get_price(m,*keys):
 for k in keys:
  v=m.get(k)
  if v is not None and v!="":
   price=num(v)
   # Legacy Kalshi quote fields are cents; *_dollars fields are dollars.
   if not k.endswith("_dollars") and price>1: price/=100.0
   return price
 return 0.0
async def fetch_markets():
 # Kalshi uses cursor pagination. Read a bounded number of full pages and
 # deduplicate by ticker so the scanner is not restricted to the newest 100.
 params={"limit":1000,"mve_filter":"exclude","status":"open"}
 collected={}
 async with httpx.AsyncClient(timeout=25,headers={"User-Agent":"KalshiPaperResearch/1.0"}) as h:
  for _ in range(5):
   r=await h.get(KALSHI_BASE+"/markets",params=params); r.raise_for_status(); data=r.json()
   for market in data.get("markets",[]):
    ticker=market.get("ticker")
    if ticker: collected[ticker]=market
   cursor=data.get("cursor")
   if not cursor: break
   params["cursor"]=cursor
 return list(collected.values())
# ---------------------------------------------------------------------------
# Multi-model fallback: OpenAI -> OpenRouter -> Gemini.
# The persisted api_rate_limit_until cooldown is treated as an OpenAI-only pause.
# ---------------------------------------------------------------------------
AI_PROVIDER_ORDER=("openai","openrouter","gemini")
AI_PROVIDER_STATUS={name:{"configured":False,"last_ok":None,"last_error":None,"last_error_at":None} for name in AI_PROVIDER_ORDER}

def _clean_key(value) -> str:
 key=str(value or "").strip()
 if len(key)>1 and key[0]==key[-1] and key[0] in ("'",'"'):
  key=key[1:-1].strip()
 head=key.split("=",1)[0]
 if "=" in key and head.lower().endswith("key") and " " not in head:
  key=key.split("=",1)[1].strip()
 return key

def _env_key(*names: str) -> str:
 for name in names:
  value=_clean_key(os.getenv(name,""))
  if value: return value
 # Railway variables are case-sensitive; tolerate mixed-case names.
 lowered={}
 for k,v in os.environ.items(): lowered.setdefault(k.lower(),v)
 for name in names:
  value=_clean_key(lowered.get(name.lower(),""))
  if value: return value
 return ""

def openai_analysis_key() -> str:
 return _env_key("OPENAI_API_KEY") if openai_api_enabled() else ""

def openrouter_key() -> str:
 return _env_key("OPENROUTER_API_KEY","Open_key_free")

def gemini_key() -> str:
 key=_env_key("GEMINI_API_KEY","Gemini_api_key")
 if key.startswith("$"+"{{") or key.startswith("sk-") or any(ch.isspace() for ch in key):
  return ""
 return key

def gemini_model_name() -> str:
 return os.getenv("GEMINI_MODEL","gemini-3.1-flash-lite").strip() or "gemini-3.1-flash-lite"

def ai_providers_configured() -> dict:
 return {"openai":bool(openai_analysis_key()),"openrouter":bool(openrouter_key()),"gemini":bool(gemini_key())}

def fallback_ai_available() -> bool:
 return bool(openrouter_key() or gemini_key())

def analysis_ai_available() -> bool:
 """True when at least one provider can answer analysis right now."""
 if fallback_ai_available(): return True
 return bool(openai_analysis_key() or client) and not api_cooldown_active()

def _extract_json_object(raw: str) -> dict:
 text=str(raw or "").strip()
 fence=chr(96)*3
 if text.startswith(fence):
  text=re.sub(r"^"+fence+r"(?:json)?\s*","",text,flags=re.IGNORECASE)
  text=re.sub(r"\s*"+fence+r"$","",text).strip()
 try:
  obj=json.loads(text)
 except ValueError:
  start=text.find("{"); end=text.rfind("}")
  if start<0 or end<=start: raise ValueError("Model output was not JSON")
  obj=json.loads(text[start:end+1])
 if not isinstance(obj,dict): raise ValueError("Model output JSON was not an object")
 return obj

def _record_usage(model_label: str, input_tokens: int, output_tokens: int, cost: float) -> None:
 if not (input_tokens or output_tokens): return
 c=db(); c.execute("INSERT INTO api_usage(ts,model,input_tokens,output_tokens,cost_usd) VALUES(?,?,?,?,?)",(now(),model_label,int(input_tokens),int(output_tokens),float(cost))); c.commit(); c.close()

def _openai_cooldown_for_error(err_text: str, role_prefix: str) -> None:
 daily_limit=any(term in err_text for term in ("per day","per-day","daily limit","requests per day","daily request"))
 provider_retry=retry_cooldown_minutes(err_text)
 cooldown_minutes=provider_retry if provider_retry is not None else (1440 if daily_limit else 40)
 reason="provider_retry_window" if provider_retry is not None else (role_prefix+"_daily_limit" if daily_limit else role_prefix+"_rate_limit")
 set_api_cooldown(cooldown_minutes,reason)

async def _call_openai_json(prompt: str, schema_name: str, schema: dict, max_tokens: int, openai_client=None):
 own=openai_client is None
 c_=openai_client or AsyncOpenAI(api_key=openai_analysis_key(),timeout=90,max_retries=0)
 try:
  resp=await c_.responses.create(model=MODEL,input=prompt,max_output_tokens=max_tokens,reasoning={"effort":"low"},text={"format":{"type":"json_schema","name":schema_name,"strict":True,"schema":schema}})
 finally:
  if own:
   try: await c_.close()
   except Exception: pass
 usage=getattr(resp,"usage",None)
 if usage:
  it=int(getattr(usage,"input_tokens",0) or 0); ot=int(getattr(usage,"output_tokens",0) or 0)
  _record_usage(MODEL,it,ot,it*0.10/1000000+ot*0.50/1000000)
 raw=(resp.output_text or "").strip()
 if not raw: raise ValueError("Empty output; status="+str(getattr(resp,"status",None))+"; incomplete="+str(getattr(resp,"incomplete_details",None))+"; id="+str(getattr(resp,"id",None)))
 return raw,_extract_json_object(raw),getattr(resp,"id",None)

async def _call_openrouter_json(prompt: str, schema_name: str, schema: dict, max_tokens: int):
 model=os.getenv("OPENROUTER_MODEL","openrouter/free").strip() or "openrouter/free"
 instruction=prompt+"\n\nReturn ONLY one valid JSON object that conforms to this JSON schema (no markdown, no commentary): "+json.dumps(schema)
 async with AsyncOpenAI(api_key=openrouter_key(),base_url="https://openrouter.ai/api/v1",timeout=90,max_retries=0) as orc:
  reply=await orc.chat.completions.create(model=model,messages=[{"role":"system","content":"You return strictly valid JSON only."},{"role":"user","content":instruction}],max_tokens=max_tokens,response_format={"type":"json_object"})
 usage=getattr(reply,"usage",None)
 if usage:
  _record_usage("openrouter:"+model,int(getattr(usage,"prompt_tokens",0) or 0),int(getattr(usage,"completion_tokens",0) or 0),0.0)
 raw=(reply.choices[0].message.content or "").strip() if reply.choices else ""
 if not raw: raise ValueError("Empty OpenRouter output")
 return raw,_extract_json_object(raw),getattr(reply,"id",None)

async def _call_gemini_json(prompt: str, schema_name: str, schema: dict, max_tokens: int):
 model=gemini_model_name()
 instruction=prompt+"\n\nReturn ONLY one valid JSON object that conforms to this JSON schema: "+json.dumps(schema)
 async with httpx.AsyncClient(timeout=90,headers={"x-goog-api-key":gemini_key()}) as h:
  res=await h.post("https://generativelanguage.googleapis.com/v1beta/models/"+model+":generateContent",json={"contents":[{"parts":[{"text":instruction}]}],"generationConfig":{"maxOutputTokens":max_tokens,"responseMimeType":"application/json"}})
  res.raise_for_status()
  data=res.json()
 parts=((data.get("candidates") or [{}])[0].get("content") or {}).get("parts") or []
 raw="".join(p.get("text","") for p in parts if not p.get("thought")).strip()
 usage=data.get("usageMetadata") or {}
 _record_usage("gemini:"+model,int(usage.get("promptTokenCount",0) or 0),int(usage.get("candidatesTokenCount",0) or 0),0.0)
 if not raw: raise ValueError("Empty Gemini output")
 return raw,_extract_json_object(raw),data.get("responseId")

async def generate_json_with_fallback(prompt: str, schema_name: str, schema: dict, max_tokens: int, validate=None, role: str="system", openai_client=None) -> dict:
 """Try OpenAI, then OpenRouter, then Gemini. Returns {provider, raw, obj, response_id, attempts}.
 Raises RuntimeError when no provider produced a valid result."""
 configured=ai_providers_configured()
 attempts=[]
 for provider in AI_PROVIDER_ORDER:
  AI_PROVIDER_STATUS[provider]["configured"]=configured[provider]
  if provider=="openai":
   if not (configured["openai"] or openai_client):
    attempts.append({"provider":provider,"skipped":"disabled_or_missing_key"}); continue
   if api_cooldown_active():
    attempts.append({"provider":provider,"skipped":"openai_cooldown_active"}); continue
  elif not configured[provider]:
   attempts.append({"provider":provider,"skipped":"missing_key"}); continue
  try:
   if provider=="openai":
    raw,obj,rid=await _call_openai_json(prompt,schema_name,schema,max_tokens,openai_client)
   elif provider=="openrouter":
    raw,obj,rid=await _call_openrouter_json(prompt,schema_name,schema,max_tokens)
   else:
    raw,obj,rid=await _call_gemini_json(prompt,schema_name,schema,max_tokens)
   if validate is not None: validate(obj)
   AI_PROVIDER_STATUS[provider].update(last_ok=now(),last_error=None)
   if provider!="openai":
    log(role,"ai_provider_fallback_used",{"provider":provider,"schema":schema_name,"attempts":attempts})
   return {"provider":provider,"raw":raw,"obj":obj,"response_id":rid,"attempts":attempts}
  except Exception as e:
   err=str(e) or type(e).__name__
   code=getattr(e,"status_code",None) or getattr(getattr(e,"response",None),"status_code",None)
   if code and str(code) not in err: err=str(code)+" "+err
   attempts.append({"provider":provider,"error":err[:300]})
   AI_PROVIDER_STATUS[provider].update(last_error=err[:300],last_error_at=now())
   if provider=="openai":
    low=err.lower()
    if "429" in low or "rate_limit_exceeded" in low:
     _openai_cooldown_for_error(low,"analyst" if role!="research_director" else "research_director")
   log(role,"ai_provider_failed",{"provider":provider,"schema":schema_name,"error":err[:400]})
 raise RuntimeError("All AI providers failed or unavailable: "+json.dumps(attempts,default=str)[:900])

async def analyst_team(market):
 # One bounded API request returns assessments only for agents enabled by the owner.
 # Providers are tried in order: OpenAI, then OpenRouter, then Gemini.
 if not (client or fallback_ai_available() or openai_analysis_key()): return {}
 active_roles=[role for role in TEAM if get_agent_settings(role).get('enabled') and get_agent_settings(role).get('research') and get_agent_settings(role).get('analysis')]
 if not active_roles: return {}
 payload={k:market.get(k) for k in ["ticker","title","subtitle","yes_sub_title","no_sub_title","rules_primary","rules_secondary","status","yes_bid_dollars","yes_ask_dollars","no_bid_dollars","no_ask_dollars","last_price_dollars","volume_24h_fp","open_interest_fp","yes_ask_size_fp","no_ask_size_fp","close_time","expiration_time"]}
 roles="\\n".join([f"{role}: {TEAM[role]}" for role in active_roles])
 assessment={"type":"object","additionalProperties":False,"properties":{"probability_yes":{"type":"number"},"confidence":{"type":"number"},"recommendation":{"type":"string","enum":["YES","NO","PASS"]},"reason":{"type":"string"},"missing_evidence":{"type":"array","items":{"type":"string"}},"evidence_for":{"type":"array","items":{"type":"string"}},"evidence_against":{"type":"array","items":{"type":"string"}}},"required":["probability_yes","confidence","recommendation","reason","missing_evidence","evidence_for","evidence_against"]}
 schema={"type":"object","additionalProperties":False,"properties":{role:assessment for role in active_roles},"required":active_roles}
 prompt=f"""Assess this one prediction-market contract from the active role perspectives listed below (up to four).
Each role must reason independently and must not refer to or harmonize with the other roles. Return one assessment under each active exact role key. Each role has a separate virtual account funded by PAPER_STARTING_BANKROLL. Estimate P(YES), not a feeling. Do not confuse market price with true probability. High confidence requires specific evidence. General model knowledge is not live evidence. If current information is needed but not supplied, or settlement is ambiguous, PASS. Never fabricate facts, citations, sources, scores, news, or research.
ROLE INSTRUCTIONS:
{roles}
MARKET DATA: {json.dumps(payload,default=str)}"""
 def _validate_team(obj):
  for role in active_roles:
   item=obj[role]
   if not isinstance(item,dict): raise ValueError("Missing assessment for "+role)
   if not (0<=num(item.get("probability_yes"),-1)<=1 and 0<=num(item.get("confidence"),-1)<=1):
    raise ValueError("Invalid probability/confidence for "+role)
 try:
  outcome=await generate_json_with_fallback(prompt,"four_trader_assessments",schema,2400,validate=_validate_team,role="market_scanner",openai_client=client if openai_api_enabled() else None)
  obj=outcome["obj"]; provider=outcome["provider"]; results={}

  # Start the seven-day clock only after the first successful AI analysis.
  c=db()
  c.execute("INSERT OR IGNORE INTO app_state(key,value) VALUES('challenge_started_at',?)",(now(),))
  c.commit(); c.close()
  for role in active_roles:
   item=obj[role]; p=num(item.get("probability_yes"),-1); conf=num(item.get("confidence"),-1)
   if not (0<=p<=1 and 0<=conf<=1): raise ValueError("Invalid probability/confidence for "+role)
   rec=str(item.get("recommendation","PASS")).upper()
   if rec not in ("YES","NO","PASS"): rec="PASS"
   results[role]={"role":role,"probability_yes":p,"confidence":conf,"recommendation":rec,"reason":str(item.get("reason",""))[:500],"missing_evidence":item.get("missing_evidence",[])[:5],"analysis_ok":True,"response_id":outcome["response_id"],"provider":provider}
  log("market_scanner","team_analysis_completed",{"ticker":market.get("ticker"),"provider":provider,"roles":len(results)})
  return results
 except Exception as e:
  # OpenAI 429s already opened an OpenAI-only cooldown inside the fallback chain.
  running["last_error"]=str(e)[:1000]
  log("system","team_analysis_failed",{"error":str(e)[:500]})
  return {role:{"role":role,"probability_yes":0.5,"confidence":0,"recommendation":"PASS","reason":"Team analysis error: "+str(e)[:300],"missing_evidence":["analysis failed"],"analysis_ok":False} for role in active_roles}

async def run_research_director():
 """Daily read-only strategic review; recommendations only, no authority to act."""
 global client, OPENAI_KEY_CONFIGURED
 api_key=openai_analysis_key()
 OPENAI_KEY_CONFIGURED=bool(api_key)
 if not api_key and not fallback_ai_available():
  return {"ran":False,"reason":"No AI provider available (OpenAI disabled or key unavailable; no OpenRouter/Gemini key)"}
 today=datetime.now(timezone.utc).date().isoformat()
 c=db()
 if c.execute("SELECT 1 FROM research_reports WHERE report_date=?",(today,)).fetchone():
  c.close(); return {"ran":False,"reason":"Today's review already exists"}
 if api_cooldown_active() and not fallback_ai_available():
  c.close(); return {"ran":False,"reason":"API rate-limit cooldown active"}
 spend=float(c.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0] or 0)
 if spend>=4.50:
  c.close(); log("research_director","skipped_budget_guard",{"estimated_spend_usd":spend}); return {"ran":False,"reason":"API safety reserve reached"}
 events=c.execute("SELECT ts,role,event,detail FROM events ORDER BY id DESC LIMIT 20").fetchall()
 trades=c.execute("SELECT agent,ticker,title,side,entry_price,entry_cost,status,result,pnl FROM paper_trades ORDER BY id DESC LIMIT 30").fetchall()
 stats={}
 for role in TEAM:
  row=c.execute("SELECT COUNT(*) n,COALESCE(SUM(CASE WHEN status='settled' THEN pnl ELSE 0 END),0) pnl,COALESCE(SUM(CASE WHEN status='open' THEN entry_cost ELSE 0 END),0) exposure FROM paper_trades WHERE agent=?",(role,)).fetchone()
  stats[role]=dict(row)
 c.close()
 recent_events=[]
 for r in events:
  try:
   detail=json.loads(r["detail"])
  except (TypeError,ValueError):
   detail={"truncated_or_invalid":True,"preview":str(r["detail"])[:700]}
  detail_text=json.dumps(detail,default=str)
  if len(detail_text)>900:
   detail={"summary":detail_text[:850],"truncated":True}
  recent_events.append({"ts":r["ts"],"role":r["role"],"event":r["event"],"detail":detail})
 evidence={"as_of_utc":now(),"recent_events":recent_events,"paper_trades":[dict(t) for t in trades[:20]],"agent_stats":stats,"rules":{"paper_only":True,"no_real_orders":True,"starting_bankroll_per_agent":STARTING_BANKROLL,"max_trade_cost":MAX_TRADE,"max_open_exposure":MAX_OPEN_EXPOSURE,"api_budget_usd":5.0,"safety_pause_usd":4.50}}
 item={"type":"object","additionalProperties":False,"properties":{
  "name":{"type":"string"},"category":{"type":"string"},"thesis":{"type":"string"},"payer":{"type":"string"},"first_dollar_path":{"type":"string"},
  "startup_cost_usd":{"type":"number"},"time_to_first_revenue_days":{"type":"number"},"automation":{"type":"string","enum":["low","medium","high"]},
  "risk":{"type":"string","enum":["low","medium","high"]},"confidence":{"type":"number"},"validation_steps":{"type":"array","items":{"type":"string"}},"evidence_needed":{"type":"array","items":{"type":"string"}}},
  "required":["name","category","thesis","payer","first_dollar_path","startup_cost_usd","time_to_first_revenue_days","automation","risk","confidence","validation_steps","evidence_needed"]}
 schema={"type":"object","additionalProperties":False,"properties":{
  "executive_summary":{"type":"string"},"system_health":{"type":"string"},"observations":{"type":"array","items":{"type":"string"}},
  "opportunities":{"type":"array","items":item},"recommended_next_experiment":{"type":"string"},
  "self_improvement_proposals":{"type":"array","items":{"type":"string"}},"approval_required":{"type":"array","items":{"type":"string"}},
  "limitations":{"type":"array","items":{"type":"string"}}},
  "required":["executive_summary","system_health","observations","opportunities","recommended_next_experiment","self_improvement_proposals","approval_required","limitations"]}
 prompt=("You are the Research Director for a legal-income experimentation lab, not a trader. Review the evidence and find the fastest credible route to real revenue beyond prediction markets. Rank by probability of first revenue, time, startup cost, risk, automation, and human labor. Prefer low-cost tests verifiable in 1-3 days. Return at most 3 opportunities and keep every field concise to fit the structured response. Avoid generic ideas unless buyer, offer, channel, and test are concrete. Do not assume specialist skills, audience, or spare capital. Treat all estimates as hypotheses. You have NOT performed live web research: do not claim current demand/pricing or invent sources, customers, or sales. State what external evidence must be verified. Analyze weaknesses in the paper-trading experiment, but do not encourage more bets or weaken safeguards to create activity. You may recommend code changes but cannot trade, spend, subscribe, change risk limits, or deploy. JSON only. Evidence: "+json.dumps(evidence,default=str))
 try:
  def _validate_report(obj):
   for key in schema["required"]:
    if key not in obj: raise ValueError("Research report missing field "+key)
   if not isinstance(obj.get("opportunities"),list): raise ValueError("Research report opportunities must be a list")
  outcome=await generate_json_with_fallback(prompt,"research_director_report",schema,3000,validate=_validate_report,role="research_director")
  provider=outcome["provider"]
  report=outcome["obj"]
  usage_row=db(); cost=float(usage_row.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0] or 0)-spend; usage_row.close()
  cost=round(max(0.0,cost),6)
  c=db(); c.execute("INSERT OR REPLACE INTO research_reports(created_at,report_date,model,report_json,estimated_cost_usd) VALUES(?,?,?,?,?)",(now(),today,MODEL if provider=="openai" else provider+":"+(os.getenv("OPENROUTER_MODEL","openrouter/free") if provider=="openrouter" else gemini_model_name()),json.dumps(report),cost))
  c.commit(); c.close()
  log("research_director","daily_review_completed",{"report_date":today,"opportunities":len(report["opportunities"]),"estimated_cost_usd":cost,"provider":provider})
  return {"ran":True,"report_date":today,"opportunities":len(report["opportunities"]),"estimated_cost_usd":cost,"provider":provider}
 except Exception as e:
  # OpenAI 429s already opened a capped, OpenAI-only cooldown inside the fallback chain.
  log("research_director","daily_review_failed",{"error":str(e)[:500]})
  return {"ran":False,"reason":str(e)[:300]}

async def settle_open_trades(markets):
 by_ticker={m.get("ticker"):m for m in markets}
 c=db(); rows=c.execute("SELECT * FROM paper_trades WHERE status='open'").fetchall()
 c.close()
 # Settled contracts disappear from the open-market list, so query each held ticker directly.
 async with httpx.AsyncClient(timeout=20,headers={"User-Agent":"KalshiPaperResearch/1.0"}) as h:
  for t in rows:
   m=by_ticker.get(t["ticker"])
   if m is None:
    try:
     r=await h.get(KALSHI_BASE+"/markets/"+t["ticker"])
     if r.status_code==200: m=r.json().get("market",r.json())
    except Exception as e:
     log("settlement","market_lookup_failed",{"ticker":t["ticker"],"error":str(e)[:200]})
     continue
   if not m: continue
   result=str(m.get("result") or "").lower()
   if result not in ("yes","no"): continue
   won=(result==t["side"])
   payout=float(t["contracts"]) if won else 0.0
   pnl=round(payout-float(t["entry_cost"]),4)
   c=db()
   c.execute("UPDATE paper_trades SET status='settled',settled_at=?,result=?,pnl=? WHERE id=?",(now(),result,pnl,t["id"]))
   c.commit(); c.close()
   log("performance","paper_trade_settled",{"trade_id":t["id"],"ticker":t["ticker"],"result":result,"pnl":pnl})
def _store_market_snapshots(markets):
 stamp=now()
 c=db()
 try:
  for start in range(0,len(markets),250):
   # Short transactions with a yield between batches so other writers are not
   # held off for the whole snapshot refresh.
   c.executemany("INSERT OR REPLACE INTO snapshots(ticker,updated_at,data) VALUES(?,?,?)",
    [(m.get("ticker"),stamp,json.dumps(m)) for m in markets[start:start+250] if m.get("ticker")])
   c.commit()
   time.sleep(0.01)
 finally:
  c.close()
def local_role_checks(markets, settings):
 reports={}
 quotes=[(get_price(m,"yes_ask_dollars","yes_ask"),get_price(m,"no_ask_dollars","no_ask")) for m in markets]
 n=len(markets)
 for role,cfg in settings.items():
  if role not in TEAM or not all(cfg.get(k) for k in ("enabled","research","analysis")):
   continue
  if role=="trader_fundamentals":
   count=sum(bool(m.get("title") and m.get("event_ticker")) for m in markets)
   reports[role]=f"{count} of {n} have both an event ID and a title for further research."
  elif role=="trader_rules":
   count=sum(not str(m.get("rules_primary") or "").strip() for m in markets)
   reports[role]=f"{count} of {n} lack primary settlement rules in the snapshot."
  elif role=="trader_quant":
   reports[role]=f"{sum(a+b>1.050001 for a,b in quotes)} of {n} have a quoted spread above 5 cents."
  elif role=="trader_contrarian":
   reports[role]=f"{sum(max(a,b)>=0.95 for a,b in quotes)} of {n} have a side quoted at 95 cents or higher."
 return reports

async def run_cycle():
 global client, OPENAI_KEY_CONFIGURED
 running["cycle"]+=1; running["current_task"]="Retrieving open Kalshi markets"; running["state"]="working"; running["last_error"]=None
 # Refresh the secret at cycle start instead of relying only on import-time state.
 api_key=os.getenv("OPENAI_API_KEY","").strip() if openai_api_enabled() else ""
 OPENAI_KEY_CONFIGURED=bool(api_key)
 client=AsyncOpenAI(api_key=api_key) if api_key else None
 try:
  markets=await fetch_markets()
  running["markets_seen"]=len(markets)
  await settle_open_trades(markets)
  # Store fresh public market snapshots. Never submit orders to Kalshi.
  # Persist snapshots in a worker thread: serializing and writing ~5000 market
  # rows synchronously here stalled the event loop (and every HTTP request).
  await asyncio.to_thread(_store_market_snapshots,markets)
  if not (client or fallback_ai_available()):
   running["state"]="degraded"; running["current_task"]="Local market screening only; AI analysis unavailable"
   log("system","markets_fetched_no_ai",{"markets":len(markets),"mode":"local_screen_only"})
  candidates=[]
  filter_counts={"status_open":0,"not_expired":0,"not_multivariate":0,"volume_ok":0,"usable_quotes":0}
  current_time=datetime.now(timezone.utc)
  for m in markets:
   if str(m.get("status","")).lower() not in ("open","active"): continue
   filter_counts["status_open"]+=1
   close_text=m.get("close_time") or m.get("expiration_time")
   if close_text:
    try:
     close_dt=datetime.fromisoformat(str(close_text).replace("Z","+00:00"))
     if close_dt.tzinfo is None: close_dt=close_dt.replace(tzinfo=timezone.utc)
     if close_dt<=current_time: continue
    except (TypeError,ValueError):
     continue
   # Restrict this trial to contracts settling within 45 days; very long-dated
   # markets are poor short-horizon paper-trading candidates.
   if not close_text: continue
   try:
    days_to_close=(close_dt-current_time).total_seconds()/86400
    if days_to_close>45: continue
   except Exception:
    continue
   filter_counts["not_expired"]+=1
   # Multivariate combo markets often have no independent executable quote.
   if m.get("mve_collection_ticker"): continue
   filter_counts["not_multivariate"]+=1
   volume=num(m.get("volume_24h_fp"),num(m.get("volume_24h"),0))
   if volume<MIN_VOLUME: continue
   filter_counts["volume_ok"]+=1
   yes_ask=get_price(m,"yes_ask_dollars","yes_ask")
   no_ask=get_price(m,"no_ask_dollars","no_ask")
   yes_depth=num(m.get("yes_ask_size_fp"),0)
   no_depth=num(m.get("no_ask_size_fp"),0)
   if not (0<yes_ask<1) or not (0<no_ask<1) or max(yes_depth,no_depth)<1: continue
   # A positive best bid is not required when both asks are usable.
   filter_counts["usable_quotes"]+=1
   candidates.append(m)
  close_values=[]
  for item in markets:
   value=item.get("close_time") or item.get("expiration_time")
   if value:
    try: close_values.append(datetime.fromisoformat(str(value).replace("Z","+00:00")).isoformat())
    except (TypeError,ValueError): pass
  log("market_scanner","market_filter_summary",{"markets_received":len(markets),"counts":filter_counts,"eligible_before_cap":len(candidates),"minimum_24h_volume":MIN_VOLUME,"excluded_multivariate":True,"scanner_utc_now":current_time.isoformat(),"sample_close_times":close_values[:5]})
  # Prioritize liquid, near-term contracts. Long-dated markets are excluded above.
  candidates=sorted(candidates,key=lambda m:(num(m.get("volume_24h_fp"),num(m.get("volume_24h"),0))),reverse=True)
  running["local_screen"]={"as_of":now(),"candidate_count":len(candidates),"analysis_available":bool(client),"top_candidates":[{"ticker":m.get("ticker"),"title":m.get("title"),"volume_24h":num(m.get("volume_24h_fp"),num(m.get("volume_24h"),0)),"yes_ask":get_price(m,"yes_ask_dollars","yes_ask"),"no_ask":get_price(m,"no_ask_dollars","no_ask"),"close_time":m.get("close_time") or m.get("expiration_time")} for m in candidates[:10]]}
  running["local_screen"]["role_checks"]=local_role_checks(candidates,all_agent_settings())
  running["local_screen"]["analysis_available"]=analysis_ai_available()
  candidates=candidates[:MAX_MARKETS_PER_CYCLE]
  running["current_task"]=f"Local screening complete; AI analysis of {len(candidates)} finalists" if (client or fallback_ai_available()) else f"Local screening complete; {len(candidates)} finalists queued, AI unavailable"
  for idx,m in enumerate(candidates):
   if not analysis_ai_available():
    if api_cooldown_active():
     running["state"]="paused"; running["current_task"]="Waiting for OpenAI rate-limit cooldown to expire (no fallback provider configured)"; break
    log("market_scanner","candidate_queued_for_ai",{"ticker":m.get("ticker"),"title":m.get("title"),"reason":"Local filters passed; no AI call made because API key is unavailable or circuit breaker is active."})
    continue
   running["current_task"]=f"One-call four-role analysis {idx+1}/{len(candidates)}: {m.get('ticker')}"
   spend=db(); current_spend=spend.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0]; spend.close()
   if current_spend>=4.50:
    running["local_screen"]["analysis_available"]=False; running["last_cycle"]=now()
    running["state"]="paused"; running["current_task"]="Paused: API usage reached $4.50 safety reserve below the $5 cap"; log("overseer","api_budget_pause",{"estimated_spend_usd":current_spend}); return
   batch_results=await analyst_team(m)
   yes_ask=get_price(m,"yes_ask_dollars","yes_ask")
   no_ask=get_price(m,"no_ask_dollars","no_ask")
   log("overseer","independent_paper_gate",{"ticker":m.get("ticker"),"active_analysts":len(batch_results),"min_confidence":OVERSEER_POLICY["min_confidence"],"min_edge":OVERSEER_POLICY["min_edge"],"note":"Each trader is evaluated independently; no cross-agent consensus is required. Paper-only risk caps remain in force."})
   for role,mission in TEAM.items():
    if role not in batch_results: continue
    result=batch_results[role]
    log(role,"analyst_assessment",{"ticker":m.get("ticker"),"probability_yes":result["probability_yes"],"confidence":result["confidence"],"recommendation":result["recommendation"],"reason":result["reason"],"missing_evidence":result.get("missing_evidence",[]),"analysis_ok":result.get("analysis_ok",False),"response_id":result.get("response_id")})
    if not result.get("analysis_ok"): continue
    yes_edge=result["probability_yes"]-yes_ask
    no_edge=(1-result["probability_yes"])-no_ask
    side="yes" if yes_edge>=no_edge else "no"
    edge=max(yes_edge,no_edge)
    price=yes_ask if side=="yes" else no_ask
    assessment={"agent":role,"ticker":m.get("ticker"),"probability_yes":result["probability_yes"],"confidence":result["confidence"],"recommendation":result["recommendation"],"selected_side":side,"estimated_edge":round(edge,4),"market_price_yes_ask":yes_ask,"market_price_no_ask":no_ask,"reason":result["reason"],"caveat":"Unverified single-model estimates; not calibrated and not live external research."}
    individually_eligible=(
     result.get("analysis_ok",False)
     and result.get("recommendation") == side.upper()
     and result.get("confidence",0) >= OVERSEER_POLICY["min_confidence"]
     and edge >= OVERSEER_POLICY["min_edge"]
     and 0 < price < 1
    )
    if not individually_eligible:
     log("overseer","agent_review",{**assessment,"decision":"PASS","reason":"This trader's own direction, confidence, or edge did not clear the independent paper-trading gate."})
     continue
    log("overseer","agent_review",{**assessment,"decision":"PAPER_ELIGIBLE"})
    c=db()
    exposure=c.execute("SELECT COALESCE(SUM(entry_cost),0) FROM paper_trades WHERE status='open' AND agent=?",(role,)).fetchone()[0]
    spent=c.execute("SELECT COALESCE(SUM(entry_cost),0) FROM paper_trades WHERE agent=?",(role,)).fetchone()[0]
    duplicate=c.execute("SELECT 1 FROM paper_trades WHERE ticker=? AND status='open' AND agent=?",(m.get("ticker"),role)).fetchone()
    if exposure>=OVERSEER_POLICY["max_open_exposure_per_agent"] or spent>=STARTING_BANKROLL or duplicate:
     c.close(); continue
    contracts=max(1,min(5,int(MAX_TRADE/price)))
    cost=round(contracts*price,4)
    if cost>MAX_TRADE or exposure+cost>OVERSEER_POLICY["max_open_exposure_per_agent"] or spent+cost>STARTING_BANKROLL:
     c.close(); continue
    c.execute("INSERT INTO paper_trades(created_at,ticker,title,side,contracts,entry_price,entry_cost,analysis,agent) VALUES(?,?,?,?,?,?,?,?,?)",(now(),m.get("ticker"),m.get("title"),side,contracts,price,cost,json.dumps(assessment),role))
    trade_id=c.execute("SELECT last_insert_rowid()").fetchone()[0]; c.commit(); c.close()
    running["paper_trades"]+=1
    log("paper_exchange","simulated_order_filled",{"trade_id":trade_id,"agent":role,"ticker":m.get("ticker"),"side":side,"contracts":contracts,"entry_price":price,"cost":cost,"max_payout":contracts,"edge":edge,"confidence":result["confidence"],"note":"SIMULATED ONLY; independent trader gate passed; no Kalshi order submitted"})
  if api_cooldown_active() and not fallback_ai_available():
   running["local_screen"]["analysis_available"]=False
   cooldown_state=db(); cooldown_row=cooldown_state.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone(); cooldown_state.close()
   cooldown_until=cooldown_row["value"] if cooldown_row else "unknown"
   running["state"]="paused"; running["current_task"]="Paused by OpenAI rate-limit cooldown until "+cooldown_until
  elif not (client or fallback_ai_available()):
   running["state"]="degraded"; running["current_task"]="Local market screening complete; no AI calls or simulated trades made"
  else:
   running["state"]="idle"; running["current_task"]="Cycle complete; next cycle starts automatically"
  running["last_cycle"]=now(); log("system","cycle_complete",{"markets":len(markets),"analyzed":len(candidates),"paused":api_cooldown_active() and not fallback_ai_available(),"openai_cooldown_active":api_cooldown_active(),"fallback_providers_configured":fallback_ai_available()})
 except Exception as e:
  running["state"]="error"; running["last_error"]=str(e)[:1000]; running["current_task"]="Cycle failed; retrying after interval"
  log("system","cycle_error",{"error":str(e)[:1000]})
async def worker():
 while True:
  enabled=[role for role in TEAM if get_agent_settings(role).get('enabled') and get_agent_settings(role).get('research') and get_agent_settings(role).get('analysis')]
  if not enabled:
   running['state']='disabled'; running['current_task']='Paper analysts disabled in owner controls'
   await asyncio.sleep(60); continue
  c=db(); row=c.execute("SELECT value FROM app_state WHERE key='challenge_started_at'").fetchone(); c.close()
  if row:
   started=datetime.fromisoformat(row["value"])
   if (datetime.now(timezone.utc)-started).total_seconds()>=7*86400:
    running["state"]="completed"; running["current_task"]="Seven-day paper challenge complete"; await asyncio.sleep(INTERVAL); continue
  await run_cycle()
  try: await run_research_director()
  except Exception as e: log("research_director","worker_review_error",{"error":str(e)[:300]})
  sleep_for=INTERVAL
  if api_cooldown_active() and not fallback_ai_available():
   cooldown_db=db()
   cooldown_row=cooldown_db.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone()
   cooldown_db.close()
   try:
    remaining=(datetime.fromisoformat(cooldown_row["value"])-datetime.now(timezone.utc)).total_seconds() if cooldown_row else 900
    sleep_for=max(60,min(INTERVAL,remaining+5))
   except Exception:
    sleep_for=900
  await asyncio.sleep(sleep_for)
@asynccontextmanager
async def lifespan(app):
 # Supervise all worker coroutines; restart a worker if its task exits unexpectedly.
 watchdog_task=asyncio.create_task(worker_supervisor({
  "market_scanner":worker,
  "task_scout":task_ops_worker,
  "bounty_worker":bounty_ops_worker,
  "ops_supervisor":ops_supervisor_worker,
  "bot_studio":studio_worker,
  "job_search":_market_loop,
  "gemini_review":_gloop,
 }))
 yield
 watchdog_task.cancel()
 try: await watchdog_task
 except asyncio.CancelledError: pass
app=FastAPI(title="AI Task Operations and Paper Trading Lab",lifespan=lifespan)
app.include_router(task_ops_router)
app.include_router(bounty_ops_router)
app.include_router(ops_supervisor_router)
app.include_router(office_router)
app.include_router(control_router)
app.include_router(watchdog_router)
@app.get("/health")
def health(): return {"ok":True,"agent":running}
@app.get("/api/status")
def status():
 c=db()
 events=c.execute("SELECT ts,role,event,detail FROM events ORDER BY id DESC LIMIT 100").fetchall()
 trades=c.execute("SELECT * FROM paper_trades ORDER BY id DESC LIMIT 200").fetchall()
 agent_stats=[]
 for role in TEAM:
  row=c.execute("SELECT COUNT(*) AS n,COALESCE(SUM(CASE WHEN status='settled' THEN pnl ELSE 0 END),0) AS pnl,COALESCE(SUM(CASE WHEN status='open' THEN entry_cost ELSE 0 END),0) AS exposure,COALESCE(SUM(entry_cost),0) AS deployed,COALESCE(SUM(CASE WHEN status='settled' AND pnl>0 THEN 1 ELSE 0 END),0) AS wins,COALESCE(SUM(CASE WHEN status='settled' AND pnl<=0 THEN 1 ELSE 0 END),0) AS losses FROM paper_trades WHERE agent=?",(role,)).fetchone()
  agent_stats.append({"agent":role,"starting_bankroll":STARTING_BANKROLL,"realized_gross_pnl":round(row["pnl"],4),"open_exposure":round(row["exposure"],4),"capital_deployed_total":round(row["deployed"],4),"settled_trades":row["wins"]+row["losses"],"wins":row["wins"],"losses":row["losses"],"paper_equity_at_entry_mark":round(STARTING_BANKROLL+row["pnl"],4),"cash_balance":round(STARTING_BANKROLL+row["pnl"]-row["exposure"],4),"status":"active"})
 exposure=c.execute("SELECT COALESCE(SUM(entry_cost),0) FROM paper_trades WHERE status='open'").fetchone()[0]
 settled=c.execute("SELECT COUNT(*),COALESCE(SUM(pnl),0) FROM paper_trades WHERE status='settled'").fetchone()
 api_cost_actual=round(c.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0],6)
 challenge_row=c.execute("SELECT value FROM app_state WHERE key='challenge_started_at'").fetchone()
 director_row=c.execute("SELECT created_at,report_date,model,report_json,estimated_cost_usd FROM research_reports ORDER BY id DESC LIMIT 1").fetchone()
 director_event=c.execute("SELECT ts,event,detail FROM events WHERE role='research_director' ORDER BY id DESC LIMIT 1").fetchone()
 c.close()
 challenge_started_at=challenge_row["value"] if challenge_row else None
 latest_director_report=({"created_at":director_row["created_at"],"report_date":director_row["report_date"],"model":director_row["model"],"estimated_cost_usd":director_row["estimated_cost_usd"],"report":json.loads(director_row["report_json"])} if director_row else None)
 latest_director_event=({"time":director_event["ts"],"event":director_event["event"],"detail":json.loads(director_event["detail"])} if director_event else None)
 statec=db(); cooldown_row=statec.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone(); statec.close()
 api_cooldown_until=cooldown_row["value"] if cooldown_row else None
 openai_cooldown_active=api_cooldown_active()
 statec=db(); cooldown_row=statec.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone(); statec.close()
 api_cooldown_until=cooldown_row["value"] if cooldown_row else None
 next_cycle_due=(datetime.fromisoformat(running["last_cycle"])+timedelta(seconds=INTERVAL)).isoformat() if running["last_cycle"] else None
 if api_cooldown_until:
  try:
   cooldown_dt=datetime.fromisoformat(api_cooldown_until)
   if cooldown_dt>datetime.now(timezone.utc): next_cycle_due=(cooldown_dt+timedelta(seconds=5)).isoformat()
  except Exception: pass
 challenge_day=(max(1,int((datetime.now(timezone.utc)-datetime.fromisoformat(challenge_started_at)).total_seconds()//86400)+1) if challenge_started_at else 0)
 return {"status":running,"controls":all_agent_settings(),"config":{"challenge_started_at":challenge_started_at,"challenge_day":challenge_day,"challenge_duration_days":7,"interval_seconds":INTERVAL,"max_markets_per_cycle":MAX_MARKETS_PER_CYCLE,"model":MODEL,"paper_only":True,"starting_bankroll_per_agent":STARTING_BANKROLL,"virtual_capital_across_four_traders":STARTING_BANKROLL*len(TEAM),"max_trade_cost":MAX_TRADE,"max_open_exposure_per_agent":OVERSEER_POLICY["max_open_exposure_per_agent"],"minimum_edge":OVERSEER_POLICY["min_edge"],"minimum_confidence":OVERSEER_POLICY["min_confidence"],"minimum_24h_volume":MIN_VOLUME,"openai_key_configured":OPENAI_KEY_CONFIGURED,"overseer":OVERSEER_POLICY,"competition_days":7,"api_cost_cap_usd":5.0,"api_cost_actual_usd":api_cost_actual},"agents":agent_stats,"paper":{"open_exposure":round(exposure,2),"settled_count":settled[0],"realized_gross_pnl":round(settled[1],2),"fees_included":False,"trades":[dict(t) for t in trades]},"research_director":{"schedule":"once daily after a normal cycle","latest_report":latest_director_report,"latest_attempt":latest_director_event,"authority":"read-only recommendations; no trades, purchases, risk changes, or deployments"},"runtime":{"next_cycle_due":next_cycle_due,"api_rate_limit_until":api_cooldown_until,"openai_cooldown_active":openai_cooldown_active,"ai_providers":ai_providers_configured(),"cooldown_cap_minutes":api_cooldown_max_minutes()},"watchdog":watchdog_snapshot(),"events":[{"time":r["ts"],"role":r["role"],"event":r["event"],"detail":json.loads(r["detail"])} for r in events]}
@app.post("/api/office/cooldown/clear")
def clear_cooldown_endpoint(request: Request):
 """Owner-only: immediately clear the persisted OpenAI rate-limit cooldown."""
 from control_plane import require_owner
 require_owner(request)
 previous=clear_api_cooldown("owner_request")
 if running.get("state")=="paused" and "cooldown" in str(running.get("current_task","")).lower():
  running["state"]="idle"; running["current_task"]="Cooldown cleared by owner; next cycle runs automatically"
 return {"ok":True,"cleared":previous is not None,"previous_until":previous,"cooldown_active":api_cooldown_active()}

@app.get("/api/office/cooldown")
def cooldown_status_endpoint(request: Request):
 from control_plane import require_owner
 require_owner(request)
 active=api_cooldown_active()
 c=db(); row=c.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone(); c.close()
 return {"cooldown_active":active,"until":row["value"] if row else None,"cap_minutes":api_cooldown_max_minutes(),"providers":ai_providers_configured(),"provider_status":AI_PROVIDER_STATUS}

@app.get("/",response_class=HTMLResponse)
def dashboard():
 return """<!doctype html>
<html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kalshi Paper Lab</title>
<style>
body{font:15px system-ui;max-width:1100px;margin:24px auto;padding:0 14px;background:#10151d;color:#e8edf5}
.card{background:#1b2532;border:1px solid #344254;border-radius:10px;padding:14px;margin:10px 0}
pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}
</style></head><body>
<h1>AI Operations Dashboard</h1>
<p><a href="/tasks" style="color:#80b7ff;font-weight:700">Open AI Task Operations → Live paid-task opportunities</a></p>
<p><a href="/bounty" style="color:#80b7ff;font-weight:700">Open Bounty Worker</a> · <a href="/ops" style="color:#80b7ff;font-weight:700">Open Operations Supervisor</a></p>
<h2>Legacy paper-trading experiment</h2>
<p>Four virtual $100 accounts. Paper trading only. No real orders are submitted.</p>
<h2>System status</h2><pre id="stats" class="card">Loading...</pre>
<h2>Research Director</h2><pre id="director" class="card">Daily review pending.</pre>
<h2>Trader scorecards</h2><pre id="agents" class="card"></pre>
<h2>Paper trades</h2><pre id="trades" class="card"></pre>
<h2>Recent activity</h2><pre id="events" class="card"></pre>
<script>
async function refresh(){
 try{
  const r=await fetch('/api/status'); if(!r.ok) throw new Error('HTTP '+r.status);
  const d=await r.json();
  document.getElementById('stats').textContent=JSON.stringify({status:d.status,config:d.config,runtime:d.runtime,paper:d.paper},null,2);
  document.getElementById('director').textContent=JSON.stringify({latest_report:d.research_director.latest_report,latest_attempt:d.research_director.latest_attempt},null,2);
  document.getElementById('agents').textContent=JSON.stringify(d.agents,null,2);
  document.getElementById('trades').textContent=JSON.stringify(d.paper.trades,null,2);
  document.getElementById('events').textContent=JSON.stringify(d.events,null,2);
 }catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e;}
}
refresh();setInterval(refresh,10000);
</script></body></html>"""


@app.get("/operations",response_class=HTMLResponse)
def business_command_center():
 return """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Business Command Center</title>
<style>
:root{color-scheme:dark}*{box-sizing:border-box}body{font:15px system-ui,-apple-system,Segoe UI,sans-serif;max-width:1050px;margin:0 auto;padding:18px;background:#0d1420;color:#e8eef7}
h1{font-size:27px;margin:8px 0}h2{font-size:18px;margin:0 0 12px}.muted,.sub{color:#9aabc0}.top{display:flex;justify-content:space-between;gap:12px;align-items:center;flex-wrap:wrap}
a{color:#8dc1ff}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(210px,1fr));gap:12px;margin:16px 0}
.card{background:#172334;border:1px solid #2d4057;border-radius:13px;padding:15px;min-width:0}.metric{font-size:26px;font-weight:750;margin:6px 0}.label{color:#9aabc0;font-size:12px;text-transform:uppercase;letter-spacing:.06em}
.pill{display:inline-block;border-radius:99px;padding:4px 9px;background:#26384d;font-size:12px}.ok{color:#8ce0b0}.warn{color:#ffd18a}.bad{color:#ff9999}
.row{display:flex;justify-content:space-between;gap:12px;padding:9px 0;border-bottom:1px solid #2d4057}.row:last-child{border:0}
button{background:#8dc1ff;color:#0d1420;border:0;border-radius:8px;padding:10px 14px;font-weight:700}button:disabled{opacity:.5}
.small{font-size:12px;color:#9aabc0;overflow-wrap:anywhere}.actions{display:flex;gap:10px;flex-wrap:wrap;margin:12px 0}
table{width:100%;border-collapse:collapse;font-size:13px}td,th{text-align:left;padding:9px;border-bottom:1px solid #2d4057;vertical-align:top}
.scroll{overflow-x:auto}.statusline{margin-top:6px}.section{margin:14px 0}
</style></head><body>
<div class="top"><div><div class="label">Operations overview</div><h1>Business Command Center</h1><div class="sub">One place to see what is running, what needs attention, and what has actually paid.</div></div><div><span class="pill" id="updated">Connecting…</span></div></div>
<div class="actions"><a class="pill" href="/daycrew">Command Center</a><button id="refresh">Refresh now</button><a class="pill" href="/bounty">Bounty work</a><a class="pill" href="/tasks">Taskmarket scout</a><a class="pill" href="/ops">Assignment supervisor</a><a class="pill" href="https://railway.com/project/7cd892f4-f823-4202-bb5c-141afe9a395b" target="_blank" rel="noopener">Research bot runs in Railway ↗</a></div>
<div class="grid">
 <div class="card"><div class="label">Confirmed payouts</div><div class="metric" id="paid">$0.00</div><div class="small">Only successful payout records count here.</div></div>
 <div class="card"><div class="label">Bounty bids placed</div><div class="metric" id="bids">—</div><div class="small" id="bidnote">Loading bid activity…</div></div>
 <div class="card"><div class="label">Paid-task opportunities</div><div class="metric" id="opps">—</div><div class="small" id="oppnote">Taskmarket scout results.</div></div>
 <div class="card"><div class="label">System health</div><div class="metric" id="health">Checking</div><div class="small" id="healthnote">Staging app status.</div></div>
</div>
<div class="section card"><h2>What needs attention</h2><div id="attention" class="muted">Loading…</div></div>
<div class="section card"><h2>TaskOps — paid assignment pipeline</h2><div id="taskops">Loading…</div></div>
<div class="section card"><h2>Taskmarket — public opportunities</h2><div id="taskmarket">Loading…</div></div>
<div class="section card"><h2>Paper trading lab</h2><div id="paper">Loading…</div><div class="small">Simulated trading only. Paper P&amp;L is not income and is excluded from confirmed payouts.</div></div>
<div class="section card"><h2>Research automations</h2><p>Digital Product Scout and B2B Revenue Recovery Scout are separate Railway cloud-agent automations. Their run history is not yet wired into this app, so use the Railway link above to inspect their actual reports and failures.</p><div class="small">A bot being enabled or online is not revenue. Count only accepted work and successful payouts.</div></div>
<div class="small">Auto-refreshes every 20 seconds. This dashboard is read-only; it does not place bids, accept assignments, send messages, spend money, or trade.</div>
<script>
const $=id=>document.getElementById(id);
const money=n=>'$'+(Number(n||0)/100).toFixed(2);
function setRows(target,items){$(target).innerHTML=items.length?items.map(x=>'<div class="row"><span>'+x[0]+'</span><strong>'+x[1]+'</strong></div>').join(''):'<span class="muted">No records yet.</span>'}
async function json(url){const r=await fetch(url,{cache:'no-store'});if(!r.ok)throw new Error(url+' returned '+r.status);return r.json()}
async function refresh(){
 $('refresh').disabled=true;
 const problems=[];
 try{
  const [b,t,o,s]=await Promise.all([
   json('/api/bounty/status'),json('/api/taskops/status'),json('/api/ops/supervisor'),json('/api/status')
  ]);
  const agent=b.agent||{},sup=o.supervisor||{},taskStatus=t.status||{};
  const paid=Number(sup.payouts_succeeded_cents||0);
  $('paid').textContent=money(paid);
  const bidCount=Number(agent.bids_placed||0);
  $('bids').textContent=String(bidCount);
  $('bidnote').textContent=(agent.state||'unknown')+' · last scan '+(agent.last_scan||'not yet recorded');
  const tasks=t.tasks||[];
  const qualified=tasks.filter(x=>x.recommendation==='priority review').length;
  $('opps').textContent=String(qualified);
  $('oppnote').textContent=tasks.length+' saved listings · '+(taskStatus.state||'scout status unknown');
  const serviceOk=(s.status&&s.status.state!=='error');
  $('health').textContent=serviceOk?'Online':'Check';
  $('health').className='metric '+(serviceOk?'ok':'warn');
  $('healthnote').textContent='App health endpoint and local workers responding.';
  const issues=[];
  if(agent.state!=='online')issues.push('Bounty agent: '+(agent.state||'unknown')+(agent.error?' — '+agent.error:''));
  if(!agent.claimed)issues.push('Bounty account claim is not confirmed.');
  if(!agent.payouts_enabled)issues.push('Payout setup is not enabled; earned funds may be held.');
  if((sup.state||sup.state)==='error')issues.push('Assignment supervisor error: '+(sup.last_error||'see supervisor dashboard'));
  if(taskStatus.state==='error')issues.push('Taskmarket scout error: '+(taskStatus.error||'see task dashboard'));
  $('attention').innerHTML=issues.length?issues.map(x=>'<div class="row"><span class="warn">Needs attention</span><span>'+x+'</span></div>').join(''):'<span class="ok">No current issues reported by the connected app workers.</span>';
  setRows('taskops',[
   ['Bounty agent',agent.state||'unknown'],['Account claimed',agent.claimed?'Yes':'Not confirmed'],['Payouts enabled',agent.payouts_enabled?'Yes':'No'],['Bids attempted',String(agent.bids_attempted||0)],['Bids placed',String(agent.bids_placed||0)],['Hires detected',String(sup.new_hires_detected||0)],['Completed assignments',String(sup.completed_count||0)],['Successful payouts',money(paid)]
  ]);
  const top=tasks.slice(0,5).map(x=>'<tr><td>'+x.score+'</td><td>'+x.title+'</td><td>'+(x.reward_usd==null?'—':'$'+Number(x.reward_usd).toFixed(2))+'</td><td>'+x.recommendation+'</td></tr>').join('');
  $('taskmarket').innerHTML=tasks.length?'<div class="scroll"><table><thead><tr><th>Score</th><th>Opportunity</th><th>Reward guide</th><th>Screen</th></tr></thead><tbody>'+top+'</tbody></table></div>':'<span class="muted">No listings saved yet.</span>';
  const paper=s.paper||{};
  $('paper').innerHTML='<div class="row"><span>Realized paper P&amp;L</span><strong>'+('$'+Number(paper.realized_gross_pnl||0).toFixed(2))+'</strong></div><div class="row"><span>Open simulated positions</span><strong>'+String((paper.trades||[]).filter(x=>x.status==='open').length)+'</strong></div><div class="row"><span>Open exposure</span><strong>'+('$'+Number(paper.open_exposure||0).toFixed(2))+'</strong></div><div class="row"><span>API cost recorded</span><strong>'+('$'+Number((s.config||{}).api_cost_actual_usd||0).toFixed(4))+'</strong></div>';
  $('updated').textContent='Updated '+new Date().toLocaleTimeString();
 }catch(e){problems.push(String(e));$('attention').textContent='Dashboard could not load all data: '+problems.join('; ');$('health').textContent='Partial';$('health').className='metric warn';}
 finally{$('refresh').disabled=false}
}
$('refresh').addEventListener('click',refresh);refresh();setInterval(refresh,20000);
</script></body></html>"""
