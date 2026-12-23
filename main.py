import os, json, asyncio, sqlite3, time
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from openai import AsyncOpenAI

DB=os.getenv("DATABASE_PATH","/data/agent.db")
PROVIDER=os.getenv("AI_PROVIDER","openai").strip().lower()
if PROVIDER not in {"openai","grok","both"}:
 raise ValueError("AI_PROVIDER must be 'openai', 'grok', or 'both'")
INTERVAL=int(os.getenv("CYCLE_INTERVAL_SECONDS","900"))
PROVIDERS={
 "openai":(os.getenv("OPENAI_API_KEY"),os.getenv("OPENAI_MODEL","gpt-5-mini"),None),
 "grok":(os.getenv("XAI_API_KEY"),os.getenv("GROK_MODEL","grok-4.7"),"https://api.x.ai/v1"),
}
if PROVIDER=="both" and any(not PROVIDERS[name][0] for name in PROVIDERS):
 raise ValueError("AI_PROVIDER=both requires both OPENAI_API_KEY and XAI_API_KEY")
clients={
 name:AsyncOpenAI(api_key=key,**({"base_url":base_url} if base_url else {}))
 for name,(key,_,base_url) in PROVIDERS.items()
 if key and (PROVIDER=="both" or name==PROVIDER)
}
running={"state":"starting","cycle":0,"last_cycle":None,"current_task":"Starting agent team","last_error":None}

TEAM={
 "ceo":"Set priorities, allocate work, and select the best risk-adjusted path to legitimate online profit.",
 "market_scout":"Find concrete online demand, customer pain, and monetizable opportunities using evidence.",
 "quant_analyst":"Evaluate probabilistic strategies, including paper-trading hypotheses, with fees, slippage, drawdown and out-of-sample tests.",
 "builder":"Design and implement small software, digital products, or automated services.",
 "growth_operator":"Design ethical acquisition, conversion, retention, and customer-support systems.",
 "risk_controller":"Reject fraud, deception, policy violations, unbounded spending, unauthorized financial activity, and unsupported claims."
}

def db():
 os.makedirs(os.path.dirname(DB) or ".",exist_ok=True)
 c=sqlite3.connect(DB); c.execute("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, ts TEXT, role TEXT, event TEXT, detail TEXT)")
 c.execute("CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY,value TEXT)")
 c.commit(); return c

def log(role,event,detail):
 c=db(); c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(datetime.now(timezone.utc).isoformat(),role,event,json.dumps(detail)[:12000])); c.commit(); c.close()

import httpx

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

async def local_review():
 async with httpx.AsyncClient(timeout=12) as session:
  async def read(path):
   try:
    r=await session.get("https://kalshi-paper-lab-staging-production.up.railway.app/api/"+path)
    r.raise_for_status()
    result=r.json()
    return result if isinstance(result,dict) else {}
   except Exception:
    return {}
  data=await asyncio.gather(*(read(p) for p in ("bounty/status","taskops/status","ops/supervisor","status")))
 reports=review(*data)
 failed=sum(not item for item in data)
 summary=json.dumps(reports,sort_keys=True)
 c=db()
 try:
  row=c.execute("SELECT value FROM state WHERE key='last_local_review'").fetchone()
  if not row or row[0]!=summary:
   for role,detail in reports.items():
    c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(datetime.now(timezone.utc).isoformat(),role,"local_check",json.dumps(detail)))
   c.execute("INSERT OR REPLACE INTO state(key,value) VALUES('last_local_review',?)",(summary,))
   c.commit()
 finally:
  c.close()
 running.update(state="local_review" if not failed else "partial_data",current_task=reports["ceo"]["priority"],last_cycle=datetime.now(timezone.utc).isoformat(),last_error=f"{failed} feeds unavailable" if failed else None)
 print(f"[company-review] roles={len(reports)} feeds={4-failed}",flush=True)

async def cycle():
 running["cycle"]+=1; running["current_task"]="CEO assigning work"
 if not clients or os.getenv("COMPANY_METERED_AI")!="1":
  await local_review()
  return
 running["state"]="working"; running["last_error"]=None
 try:
  history=db(); rows=history.execute("SELECT role,event,detail FROM events ORDER BY id DESC LIMIT 25").fetchall(); history.close()
  context=json.dumps(rows)
  for role,mission in TEAM.items():
   running["current_task"]=f"{role}: working"
   prompt=f"""You are the {role} in an autonomous online business company. Mission: {mission}
Company objective: earn real, legal internet revenue with near-zero owner labor. Be evidence-led, cost-conscious and execution-oriented. No fake revenue, spam, deception, unauthorized account creation, financial transactions, paid ads, or purchases. Trading is research/paper-trading only; never place live trades.
Current team context: {context}
Produce one concise work update with: findings, concrete next action the software team can execute, expected cost, risks, and evidence needed. If no verified external data or integration is available, say so and specify the smallest useful next step. Do not claim an action occurred unless a connected tool actually performed it."""
   for provider,client in clients.items():
    response=await client.responses.create(model=PROVIDERS[provider][1],input=prompt)
    log(role,"work_update",{"provider":provider,"model":PROVIDERS[provider][1],"output":response.output_text})
  running["state"]="idle"; running["current_task"]="Cycle complete; waiting for next operating cycle"
  running["last_cycle"]=datetime.now(timezone.utc).isoformat()
 except Exception as e:
  running["state"]="error"; running["last_error"]=str(e)[:1000]; running["current_task"]="Cycle failed; will retry"
  log("system","error",{"error":str(e)[:1000]})

async def worker():
 while True:
  try: await cycle()
  except Exception as exc:
   running.update(state="error",last_error=type(exc).__name__,current_task="Review failed. Retrying automatically.")
  await asyncio.sleep(max(300,INTERVAL))

@asynccontextmanager
async def lifespan(app):
 task=asyncio.create_task(worker())
 yield
 task.cancel()
 try: await task
 except asyncio.CancelledError: pass

app=FastAPI(title="Autonomous Company",lifespan=lifespan)

@app.get("/health")
def health(): return {"ok":True,"agent":running}

@app.get("/api/status")
def status():
 c=db(); rows=c.execute("SELECT ts,role,event,detail FROM events ORDER BY id DESC LIMIT 40").fetchall(); c.close()
 return {"status":running,"team":TEAM,"events":[{"time":r[0],"role":r[1],"event":r[2],"detail":json.loads(r[3])} for r in rows]}

@app.get("/",response_class=HTMLResponse)
def dashboard():
 return """<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Autonomous Company</title><style>body{font:16px system-ui;max-width:900px;margin:30px auto;padding:0 16px;background:#10151d;color:#e8edf5}h1{font-size:28px}.card{background:#1b2532;border:1px solid #344254;border-radius:12px;padding:16px;margin:12px 0}.muted{color:#a8b5c7}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style></head><body><h1>Autonomous Company</h1><p class="muted">Persistent multi-agent operating system · owner controls capital</p><div class="card"><h2 id="state">Loading…</h2><div id="task"></div><div id="cycle" class="muted"></div></div><p>Local checks use Daycrew counts. Changes are logged below. No buyer contact or real trades.</p><h2>Agent team</h2><div id="team"></div><h2>Activity log</h2><div id="events"></div><script>async function refresh(){let d=await(await fetch('/api/status')).json();let s=d.status;document.getElementById('state').textContent=s.state;document.getElementById('task').textContent=s.current_task;document.getElementById('cycle').textContent='Cycle '+s.cycle+' · Last cycle '+(s.last_cycle||'not completed')+(s.last_error?' · Error: '+s.last_error:'');document.getElementById('team').innerHTML=Object.entries(d.team).map(([k,v])=>'<div class="card"><b>'+k+'</b><p>'+v+'</p></div>').join('');document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2).replaceAll("&","&amp;").replaceAll("<","&lt;")+'</pre></div>').join('')}refresh();setInterval(refresh,10000)</script></body></html>"""
