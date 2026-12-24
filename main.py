import os, json, asyncio, sqlite3, time, hashlib
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from new_life import router as new_life_router, discover_public_jobs
from openai import AsyncOpenAI
import httpx

DB=os.getenv("DATABASE_PATH","/data/agent.db")
MODEL=os.getenv("OPENAI_MODEL","gpt-5-mini")
INTERVAL=int(os.getenv("CYCLE_INTERVAL_SECONDS","900"))
DEFAULT_STAGING="https://kalshi-paper-lab-staging-production.up.railway.app"
running={"state":"starting","cycle":0,"last_cycle":None,"current_task":"Starting agent team","last_error":None}
collaboration={"last_run":None,"drafts_generated":0,"drafts_posted":0,"last_post_result":None,"providers":{}}

TEAM={
 "ceo":"Set priorities, allocate work, and select the best risk-adjusted path to legitimate online profit.",
 "market_scout":"Find concrete online demand, customer pain, and monetizable opportunities using evidence.",
 "quant_analyst":"Evaluate probabilistic strategies, including paper-trading hypotheses, with fees, slippage, drawdown and out-of-sample tests.",
 "builder":"Design and implement small software, digital products, or automated services.",
 "growth_operator":"Design ethical acquisition, conversion, retention, and customer-support systems.",
 "risk_controller":"Reject fraud, deception, policy violations, unbounded spending, unauthorized financial activity, and unsupported claims."
}

def utcnow(): return datetime.now(timezone.utc).isoformat()

def db():
 os.makedirs(os.path.dirname(DB) or ".",exist_ok=True)
 c=sqlite3.connect(DB,timeout=30); c.row_factory=sqlite3.Row
 c.execute("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, ts TEXT, role TEXT, event TEXT, detail TEXT)")
 c.execute("CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY,value TEXT)")
 c.execute("""CREATE TABLE IF NOT EXISTS drafts(
  id INTEGER PRIMARY KEY AUTOINCREMENT, bounty_id TEXT NOT NULL, kind TEXT NOT NULL,
  title TEXT, content TEXT NOT NULL, provider TEXT, fingerprint TEXT,
  posted INTEGER DEFAULT 0, post_result TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
  UNIQUE(bounty_id, kind))""")
 c.commit(); return c

def log(role,event,detail):
 c=db(); c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(utcnow(),role,event,json.dumps(detail,default=str)[:12000])); c.commit(); c.close()

# ---------------------------------------------------------------------------
# Environment: accept standard uppercase names and the mixed-case Railway names.
# ---------------------------------------------------------------------------
def _clean(value):
 value=str(value or "").strip()
 if len(value)>1 and value[0]==value[-1] and value[0] in ("'",'"'):
  value=value[1:-1].strip()
 head=value.split("=",1)[0]
 if "=" in value and head.lower().endswith("key") and " " not in head:
  value=value.split("=",1)[1].strip()
 return value

def env_any(*names, default=""):
 for name in names:
  value=_clean(os.getenv(name))
  if value: return value
 lowered={}
 for k,v in os.environ.items(): lowered.setdefault(k.lower(),v)
 for name in names:
  value=_clean(lowered.get(name.lower()))
  if value: return value
 return default

def openai_key():
 enabled=env_any("OPENAI_API_ENABLED","COMPANY_METERED_AI").lower() in ("1","true","yes","on")
 return env_any("OPENAI_API_KEY") if enabled else ""

def openrouter_key(): return env_any("OPENROUTER_API_KEY","Open_key_free","OPEN_KEY_FREE")

def gemini_key():
 key=env_any("GEMINI_API_KEY","Gemini_api_key")
 if key.startswith("$"+"{{") or key.startswith("sk-") or any(ch.isspace() for ch in key): return ""
 return key

def provider_keys():
 return {"openrouter":bool(openrouter_key()),"gemini":bool(gemini_key()),"openai":bool(openai_key())}

def staging_base():
 return env_any("STAGING_BASE_URL", default=DEFAULT_STAGING).rstrip("/")

def collaboration_endpoint():
 base=staging_base()
 return base if base.endswith("/api/bounty/collaborate") else base+"/api/bounty/collaborate"

def collaboration_headers():
 secret=env_any("COLLABORATION_SECRET","STAGING_COLLABORATION_SECRET")
 headers={"Content-Type":"application/json","User-Agent":"AutonomousCompany/1.0"}
 if secret:
  headers["X-Collaboration-Token"]=secret
  headers["Authorization"]="Bearer "+secret
 return headers

def fresh(stamp,seconds=900):
 try:
  age=(datetime.now(timezone.utc)-datetime.fromisoformat(stamp.replace("Z","+00:00"))).total_seconds()
  return -60<=age<=seconds
 except (AttributeError,TypeError,ValueError):
  return False

def review(b,t,o,s):
 a=b.get("agent") or {}
 scan=b.get("bid_scan") or {}
 q=b.get("work_queue") or {}
 scout=t.get("status") or {}
 sup=o.get("supervisor") or {}
 check=s.get("watchdog") or {}
 valid=a.get("state")=="online" and fresh(scan.get("last_at"))
 queued=fresh(q.get("last_sync")) and a.get("state")=="online"
 payout=fresh(sup.get("last_check")) and sup.get("state")=="online"
 scout_ok=fresh(scout.get("last_scan"),2400) and scout.get("state")=="online"
 jobs=q.get("active_assignments") if queued else None
 active=sum(x.get("status")=="active" for x in b.get("bid_history",[])) if valid else None
 if jobs is None or not payout: priority="Verify intake and payout sync before relying on totals"
 elif jobs: priority="Inspect assigned work and owner review flags first"
 elif not valid: priority="Restore the Bounty feed"
 elif scan.get("halt_reason"): priority="Review the bidding hold in Daycrew"
 elif active and not scan.get("placed"): priority="Review outstanding bids and separate remote job leads. Avoid duplicates."
 else: priority="Review fresh listings and unresolved scope questions"
 flags=sum(bool(x.get("review_flags")) for x in q.get("assignments",[])) if queued else None
 workers=check.get("workers",[]) if fresh(check.get("checked_at")) else []
 errors=sum(x.get("health") not in ("online","paused_by_policy") for x in workers) if workers else None
 return {
 "ceo":{"priority":priority,"active_assignments":jobs},
 "market_scout":{"open_tasks":scout.get("open_count") if scout_ok else None,"without_blockers":scout.get("eligible_candidates") if scout_ok else None,"bounties_checked":scan.get("candidate_count") if valid else None},
 "quant_analyst":{"paper_only":True,"local_checks":len((s.get("status",{}).get("local_screen") or {}).get("role_checks",{})) if workers else None,"api_hold":s.get("status",{}).get("state")=="paused" if workers else None},
 "builder":{"workers_checked":len(workers),"workers_needing_attention":errors,"work_packets_flagged":flags},
 "growth_operator":{"recent_active_bid_records":active,"new_bids":scan.get("placed") if valid else None,"recorded_hires":sup.get("new_hires_detected") if payout else None},
 "risk_controller":{"payout_records_cents":sup.get("payouts_succeeded_cents") if payout else None,"intake_current":queued,"bidding_hold":bool(scan.get("halt_reason")) if valid else None}
 }

async def fetch_staging_feeds():
 async with httpx.AsyncClient(timeout=12) as session:
  async def read(path):
   try:
    r=await session.get(staging_base()+"/api/"+path)
    r.raise_for_status()
    result=r.json()
    return result if isinstance(result,dict) else {}
   except Exception:
    return {}
  return list(await asyncio.gather(*(read(p) for p in ("bounty/status","taskops/status","ops/supervisor","status"))))

async def local_review(data=None):
 if data is None: data=await fetch_staging_feeds()
 reports=review(*data)
 failed=sum(not item for item in data)
 summary=json.dumps(reports,sort_keys=True)
 c=db()
 try:
  row=c.execute("SELECT value FROM state WHERE key='last_local_review'").fetchone()
  if not row or row[0]!=summary:
   for role,detail in reports.items():
    c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(utcnow(),role,"local_check",json.dumps(detail)))
   c.execute("INSERT OR REPLACE INTO state(key,value) VALUES('last_local_review',?)",(summary,))
   c.commit()
 finally:
  c.close()
 running.update(state="local_review" if not failed else "partial_data",current_task=reports["ceo"]["priority"],last_cycle=utcnow(),last_error=f"{failed} feeds unavailable" if failed else None)
 print(f"[company-review] roles={len(reports)} feeds={4-failed}",flush=True)
 return reports

# ---------------------------------------------------------------------------
# Active collaboration: draft Bounty proposals and delivery plans for Staging.
# Drafts are suggestions for owner review. Nothing is bid, messaged or submitted.
# ---------------------------------------------------------------------------
def _money(cents):
 try: return round(float(cents)/100,2)
 except (TypeError,ValueError): return None

def select_targets(bounty_status, work, existing_keys, limit=3):
 """Pick highest-value active bids / assignments / open bounties that lack a draft."""
 targets=[]
 seen=set()
 for bid in bounty_status.get("bid_history") or []:
  bid_id=str(bid.get("bounty_id") or "")
  if not bid_id or bid.get("status") not in ("active","pending","placed"): continue
  value=_money(bid.get("payout_cents")) or 0
  targets.append({"bounty_id":bid_id,"kind":"delivery_plan","title":bid.get("title") or "","value":value,"priority":2,"source":bid})
 queue=(bounty_status.get("work_queue") or work or {})
 for item in queue.get("assignments") or []:
  if str(item.get("status") or "").lower()!="claimed": continue
  bid_id=str(item.get("bounty_id") or "")
  packet=item.get("work_packet") or {}
  if not bid_id or (packet.get("internal_draft") if isinstance(packet,dict) else None): continue
  targets.append({"bounty_id":bid_id,"kind":"deliverable_draft","title":item.get("title") or "","value":item.get("payout_usd") or 0,
                  "priority":3,"source":{k:item.get(k) for k in ("bounty_id","title","description","verification","payout_usd","review_flags")}})
 for b in bounty_status.get("bounties") or []:
  bid_id=str(b.get("bounty_id") or "")
  if not bid_id or str(b.get("status") or "open").lower()!="open": continue
  if b.get("recommendation")=="exclude": continue
  targets.append({"bounty_id":bid_id,"kind":"proposal","title":b.get("title") or "","value":b.get("budget_or_payout_usd") or 0,
                  "priority":1,"source":{k:b.get(k) for k in ("bounty_id","title","description","verification","category","budget_or_payout_usd","score","blockers","recommendation","delivery_window_ms")}})
 chosen=[]
 targets.sort(key=lambda t:(t["priority"], float(t["value"] or 0)), reverse=True)
 for t in targets:
  key=t["bounty_id"]+":"+t["kind"]
  if key in seen or key in existing_keys: continue
  seen.add(key); chosen.append(t)
  if len(chosen)>=limit: break
 return chosen

def draft_prompt(target):
 kind=target["kind"]
 if kind=="proposal":
  task=("Write a tailored, high-conversion bid proposal angle for this open Bounty: a concise bid note (under 120 words) the agent could send, "
        "plus 2-3 differentiators and any scope questions the owner should resolve before bidding.")
 elif kind=="delivery_plan":
  task=("Write a concrete execution and delivery plan for this active bid in case the buyer hires the agent: deliverable outline, step-by-step "
        "work plan, acceptance-criteria checklist, estimated effort, and risks.")
 else:
  task=("Write a draft deliverable and delivery plan for this claimed assignment, following the buyer brief and acceptance criteria. "
        "Mark anything that needs external verification as [NEEDS SOURCE].")
 return (task+"\nRules: be specific to the brief; never invent facts, sources, credentials, reviews, or completed work; no spam, deception, "
         "purchases, account creation, or contacting anyone. The owner reviews everything before use. Return plain text.\n\nBOUNTY DATA:\n"
         +json.dumps(target["source"],default=str)[:6000])

async def generate_text(prompt):
 """OpenRouter (free) -> Gemini -> OpenAI (only if enabled). Returns (provider, text, attempts)."""
 attempts=[]
 if openrouter_key():
  try:
   model=env_any("OPENROUTER_MODEL",default="openrouter/free")
   async with AsyncOpenAI(api_key=openrouter_key(),base_url="https://openrouter.ai/api/v1",timeout=90,max_retries=0) as c:
    reply=await c.chat.completions.create(model=model,messages=[{"role":"user","content":prompt}],max_tokens=1500)
   text=(reply.choices[0].message.content or "").strip() if reply.choices else ""
   if text: return "openrouter:"+model,text,attempts
   attempts.append({"provider":"openrouter","error":"empty response"})
  except Exception as exc:
   attempts.append({"provider":"openrouter","error":(str(exc) or type(exc).__name__)[:200]})
 else:
  attempts.append({"provider":"openrouter","skipped":"missing key"})
 if gemini_key():
  try:
   model=env_any("GEMINI_MODEL",default="gemini-3.1-flash-lite")
   async with httpx.AsyncClient(timeout=90,headers={"x-goog-api-key":gemini_key()}) as h:
    res=await h.post("https://generativelanguage.googleapis.com/v1beta/models/"+model+":generateContent",
                     json={"contents":[{"parts":[{"text":prompt}]}],"generationConfig":{"maxOutputTokens":1500}})
    res.raise_for_status()
    parts=((res.json().get("candidates") or [{}])[0].get("content") or {}).get("parts") or []
   text="".join(p.get("text","") for p in parts if not p.get("thought")).strip()
   if text: return "gemini:"+model,text,attempts
   attempts.append({"provider":"gemini","error":"empty response"})
  except Exception as exc:
   attempts.append({"provider":"gemini","error":(str(exc) or type(exc).__name__)[:200]})
 else:
  attempts.append({"provider":"gemini","skipped":"missing key"})
 if openai_key():
  try:
   async with AsyncOpenAI(api_key=openai_key(),timeout=90,max_retries=0) as c:
    resp=await c.responses.create(model=MODEL,input=prompt,max_output_tokens=1500)
   text=(resp.output_text or "").strip()
   if text: return "openai:"+MODEL,text,attempts
   attempts.append({"provider":"openai","error":"empty response"})
  except Exception as exc:
   attempts.append({"provider":"openai","error":(str(exc) or type(exc).__name__)[:200]})
 else:
  attempts.append({"provider":"openai","skipped":"disabled or missing key"})
 raise RuntimeError("No AI provider produced a draft: "+json.dumps(attempts)[:600])

def existing_draft_keys():
 c=db(); rows=c.execute("SELECT bounty_id,kind FROM drafts").fetchall(); c.close()
 return {r["bounty_id"]+":"+r["kind"] for r in rows}

def save_draft(target, provider, content):
 stamp=utcnow()
 fingerprint=hashlib.sha256(content.encode()).hexdigest()[:16]
 c=db()
 c.execute("""INSERT INTO drafts(bounty_id,kind,title,content,provider,fingerprint,posted,post_result,created_at,updated_at)
  VALUES(?,?,?,?,?,?,0,NULL,?,?)
  ON CONFLICT(bounty_id,kind) DO UPDATE SET title=excluded.title,content=excluded.content,provider=excluded.provider,
  fingerprint=excluded.fingerprint,posted=0,post_result=NULL,updated_at=excluded.updated_at""",
  (target["bounty_id"],target["kind"],target["title"][:300],content[:20000],provider,fingerprint,stamp,stamp))
 c.commit(); c.close()

def list_drafts(limit=100):
 c=db()
 rows=c.execute("SELECT id,bounty_id,kind,title,content,provider,posted,post_result,created_at,updated_at FROM drafts ORDER BY updated_at DESC LIMIT ?",(max(1,min(500,limit)),)).fetchall()
 c.close()
 return [dict(r) for r in rows]

async def post_pending_drafts():
 c=db(); rows=c.execute("SELECT id,bounty_id,kind,title,content,provider FROM drafts WHERE posted=0 ORDER BY id LIMIT 20").fetchall(); c.close()
 if not rows: return {"posted":0,"result":"nothing pending"}
 payload={"drafts":[{"bounty_id":r["bounty_id"],"kind":r["kind"],"title":r["title"],"content":r["content"],
                     "provider":r["provider"],"source":"autonomous-company"} for r in rows]}
 try:
  async with httpx.AsyncClient(timeout=20) as session:
   resp=await session.post(collaboration_endpoint(),json=payload,headers=collaboration_headers())
  ok=resp.status_code==200
  result=f"HTTP {resp.status_code}"
  if not ok: result+=" "+resp.text[:160]
 except Exception as exc:
  ok=False; result=type(exc).__name__+": "+str(exc)[:160]
 c=db()
 for r in rows:
  c.execute("UPDATE drafts SET posted=?,post_result=? WHERE id=?",(1 if ok else 0,result,r["id"]))
 c.commit(); c.close()
 collaboration["last_post_result"]=result
 if ok: collaboration["drafts_posted"]+=len(rows)
 return {"posted":len(rows) if ok else 0,"result":result}

async def collaborate(bounty_status, work):
 collaboration["providers"]=provider_keys()
 if env_any("COMPANY_COLLABORATION_ENABLED",default="true").lower() not in ("1","true","yes","on"):
  return {"enabled":False}
 limit=max(1,min(10,int(env_any("COMPANY_DRAFTS_PER_CYCLE",default="3"))))
 generated=0
 if any(provider_keys().values()):
  for target in select_targets(bounty_status or {}, work or {}, existing_draft_keys(), limit):
   try:
    provider,text,attempts=await generate_text(draft_prompt(target))
   except Exception as exc:
    log("growth_operator","draft_failed",{"bounty_id":target["bounty_id"],"kind":target["kind"],"error":str(exc)[:400]})
    break
   if len(text.strip())<20: continue
   save_draft(target,provider,text.strip())
   generated+=1
   log("growth_operator","draft_generated",{"bounty_id":target["bounty_id"],"kind":target["kind"],"title":target["title"][:200],"provider":provider,"chars":len(text)})
 else:
  log("system","collaboration_no_ai_keys",{"providers":provider_keys()})
 collaboration["drafts_generated"]+=generated
 posted=await post_pending_drafts()
 collaboration["last_run"]=utcnow()
 print(f"[company-collab] generated={generated} posted={posted['posted']} post_result={posted['result']}",flush=True)
 return {"enabled":True,"generated":generated,**posted}

async def cycle():
 running["cycle"]+=1; running["current_task"]="Reviewing Staging feeds"
 metered=bool(client) and os.getenv("COMPANY_METERED_AI")=="1"
 if not metered:
  data=await fetch_staging_feeds()
  await local_review(data)
 else:
  data=None
  running["state"]="working"; running["last_error"]=None
  try:
   history=db(); rows=history.execute("SELECT role,event,detail FROM events ORDER BY id DESC LIMIT 25").fetchall(); history.close()
   context=json.dumps([tuple(r) for r in rows])
   for role,mission in TEAM.items():
    running["current_task"]=f"{role}: working"
    prompt=f"""You are the {role} in an autonomous online business company. Mission: {mission}
Company objective: earn real, legal internet revenue with near-zero owner labor. Be evidence-led, cost-conscious and execution-oriented. No fake revenue, spam, deception, unauthorized account creation, financial transactions, paid ads, or purchases. Trading is research/paper-trading only; never place live trades.
Current team context: {context}
Produce one concise work update with: findings, concrete next action the software team can execute, expected cost, risks, and evidence needed. If no verified external data or integration is available, say so and specify the smallest useful next step. Do not claim an action occurred unless a connected tool actually performed it."""
    response=await client.responses.create(model=MODEL,input=prompt)
    output=response.output_text
    log(role,"work_update",{"output":output})
   running["state"]="idle"; running["current_task"]="Cycle complete; waiting for next operating cycle"
   running["last_cycle"]=utcnow()
   data=await fetch_staging_feeds()
  except Exception as e:
   running["state"]="error"; running["last_error"]=str(e)[:1000]; running["current_task"]="Cycle failed; will retry"
   log("system","error",{"error":str(e)[:1000]})
 try:
  if data is None: data=await fetch_staging_feeds()
  result=await collaborate(data[0] if data else {}, {})
  if result.get("generated"):
   running["current_task"]=f"Drafted {result['generated']} Bounty proposal/delivery drafts for owner review"
 except Exception as exc:
  log("system","collaboration_error",{"error":(str(exc) or type(exc).__name__)[:500]})
 try:
  discovery=await discover_public_jobs()
  if discovery.get("inserted_or_updated"):
   log("market_scout","new_life_discovery",discovery)
   running["current_task"]="New Life imported/updated "+str(discovery["inserted_or_updated"])+" job listings"
 except Exception as exc:
  log("market_scout","new_life_discovery_error",{"error":(str(exc) or type(exc).__name__)[:400]})

client=None

async def worker():
 while True:
  try: await cycle()
  except Exception as exc:
   running.update(state="error",last_error=type(exc).__name__,current_task="Review failed. Retrying automatically.")
  await asyncio.sleep(max(300,INTERVAL))

@asynccontextmanager
async def lifespan(app):
 global client
 if openai_key():
  try: client=AsyncOpenAI(api_key=openai_key())
  except Exception: client=None
 task=asyncio.create_task(worker())
 yield
 task.cancel()
 try: await task
 except asyncio.CancelledError: pass

app=FastAPI(title="Autonomous Company",lifespan=lifespan)
app.include_router(new_life_router)

@app.get("/health")
def health(): return {"ok":True,"agent":running}

@app.get("/api/drafts")
def drafts(limit: int = 100):
 items=list_drafts(limit)
 return {"count":len(items),"drafts":items,"collaboration":collaboration,"providers":provider_keys(),
         "staging_intake":collaboration_endpoint(),"mode":"drafts for owner review only; no bids, messages, or submissions"}

@app.get("/api/status")
def status():
 c=db(); rows=c.execute("SELECT ts,role,event,detail FROM events ORDER BY id DESC LIMIT 40").fetchall(); c.close()
 items=list_drafts(10)
 return {"status":running,"team":TEAM,"providers":provider_keys(),
         "collaboration":{**collaboration,"draft_count":len(list_drafts(500)),"recent_drafts":[{k:d[k] for k in ("bounty_id","kind","title","provider","posted","post_result","updated_at")} for d in items]},
         "events":[{"time":r[0],"role":r[1],"event":r[2],"detail":json.loads(r[3])} for r in rows]}

@app.get("/",response_class=HTMLResponse)
def dashboard():
 return """<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Autonomous Company</title><style>body{font:16px system-ui;max-width:900px;margin:30px auto;padding:0 16px;background:#10151d;color:#e8edf5}h1{font-size:28px}.card{background:#1b2532;border:1px solid #344254;border-radius:12px;padding:16px;margin:12px 0}.muted{color:#a8b5c7}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style></head><body><h1>Autonomous Company</h1><p class="muted">Persistent multi-agent operating system · owner controls capital</p><div class="card"><h2 id="state">Loading…</h2><div id="task"></div><div id="cycle" class="muted"></div></div><p>Local checks use Daycrew counts. Bounty proposal and delivery drafts are prepared for owner review and listed at <a href="/api/drafts" style="color:#80b7ff">/api/drafts</a>. No buyer contact or real trades.</p><h2>New Life · Employment</h2><div class="card"><div id="nl-status">Loading employment pipeline…</div><div id="nl-sources" class="muted"></div></div><div id="nl-jobs"></div>
<div class="card"><h3>Application answers — tap to copy</h3><div id="nl-answers">Loading answers…</div></div>
<script>
async function loadAnswers(){
  try{
    const d=await(await fetch("/api/new-life/answers")).json();
    document.getElementById("nl-answers").innerHTML=(d.answers||[]).map((a,i)=>
      '<div style="margin:12px 0"><b>'+nlEsc(a.question)+'</b><p>'+nlEsc(a.answer)+'</p>'+
      '<button onclick="navigator.clipboard.writeText('+JSON.stringify(a.answer)+');this.textContent=\'Copied ✓\'">Copy answer</button></div>'
    ).join("")||"No answers yet.";
  }catch(e){document.getElementById("nl-answers").textContent="Answers unavailable: "+e.message;}
}
loadAnswers();
</script>
<h3>Application drafts</h3><div id="nl-apps"></div><h2>Collaboration drafts</h2><div id="drafts"></div><h2>Agent team</h2><div id="team"></div><h2>Activity log</h2><div id="events"></div><script>async function refresh(){let d=await(await fetch('/api/status')).json();let s=d.status;document.getElementById('state').textContent=s.state;document.getElementById('task').textContent=s.current_task;document.getElementById('cycle').textContent='Cycle '+s.cycle+' · Last cycle '+(s.last_cycle||'not completed')+(s.last_error?' · Error: '+s.last_error:'');document.getElementById('drafts').innerHTML=(d.collaboration.recent_drafts||[]).map(x=>'<div class="card"><b>'+x.kind+' · '+(x.title||x.bounty_id)+'</b><p class="muted">'+x.provider+' · '+(x.posted?'sent to Staging':'not yet accepted by Staging')+'</p></div>').join('')||'<p class="muted">No drafts yet.</p>';document.getElementById('team').innerHTML=Object.entries(d.team).map(([k,v])=>'<div class="card"><b>'+k+'</b><p>'+v+'</p></div>').join('');document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2).replaceAll("&","&amp;").replaceAll("<","&lt;")+'</pre></div>').join('')}refresh();setInterval(refresh,10000)</script><script>
const nlEsc = value => String(value === null || value === undefined ? "" : value).replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;");
async function refreshNewLife(){
  try {
    const results = await Promise.all([
      fetch("/api/new-life/status").then(r=>r.json()),
      fetch("/api/new-life/opportunities?limit=20").then(r=>r.json()),
      fetch("/api/new-life/applications").then(r=>r.json()),
      fetch("/api/new-life/sources").then(r=>r.json())
    ]);
    const s=results[0], jobs=results[1], apps=results[2], sources=results[3];
    document.getElementById("nl-status").textContent=s.opportunities+" opportunities stored · "+Object.entries(s.applications||{}).map(x=>x[0]+": "+x[1]).join(" · ");
    document.getElementById("nl-sources").textContent=(sources.sources||[]).map(x=>x.source+": "+x.last_result+" ("+x.records+" records)").join(" · ");
    document.getElementById("nl-jobs").innerHTML=(jobs.opportunities||[]).map(x=>{
      const link=(x.url||"").startsWith("https://") || (x.url||"").startsWith("http://") ? x.url : "#";
      const pay=x.salary_max ? "$"+Number(x.salary_min||x.salary_max).toLocaleString()+"–$"+Number(x.salary_max).toLocaleString()+" / "+nlEsc(x.salary_period) : "Pay undisclosed";
      return '<div class="card"><b>'+nlEsc(x.title)+'</b> — '+nlEsc(x.company)+'<p class="muted">'+nlEsc(x.location)+' · '+pay+' · Score '+nlEsc(x.score)+'/100</p><p>'+nlEsc((x.reasons||[]).slice(0,3).join(" · "))+'</p><a style="color:#80b7ff" href="'+nlEsc(link)+'" target="_blank" rel="noopener">View original listing</a> · <button onclick="makeNewLifeDraft('+Number(x.id)+')">Prepare application draft</button></div>';
    }).join("") || '<p class="muted">No opportunities imported yet.</p>';
    document.getElementById("nl-apps").innerHTML=(apps.applications||[]).map(x=>'<div class="card"><b>'+nlEsc(x.title)+' · '+nlEsc(x.company)+'</b><p class="muted">'+nlEsc(x.status)+'</p><details><summary>Review draft</summary><pre>'+nlEsc(x.draft)+'</pre></details></div>').join("") || '<p class="muted">No application drafts yet.</p>';
  } catch(error) { document.getElementById("nl-status").textContent="Employment data temporarily unavailable: "+error.message; }
}
async function makeNewLifeDraft(id){
  const response=await fetch("/api/new-life/opportunities/"+id+"/draft",{method:"POST"});
  const result=await response.json();
  alert(result.notice||"Draft prepared");
  await refreshNewLife();
}
refreshNewLife();
setInterval(refreshNewLife,60000);
</script></body></html>"""
