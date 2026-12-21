import os, json, asyncio, sqlite3, time
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from openai import AsyncOpenAI

DB=os.getenv("DATABASE_PATH","/data/agent.db")
MODEL=os.getenv("OPENAI_MODEL","gpt-5-mini")
INTERVAL=int(os.getenv("CYCLE_INTERVAL_SECONDS","900"))
client=AsyncOpenAI() if os.getenv("OPENAI_API_KEY") else None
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

async def cycle():
 running["cycle"]+=1; running["current_task"]="CEO assigning work"
 if not client:
  running["state"]="awaiting_configuration"
  running["current_task"]="Needs OPENAI_API_KEY before AI workers can operate"
  log("system","blocked",{"reason":"OPENAI_API_KEY is not configured"})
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
   response=await client.responses.create(model=MODEL,input=prompt)
   output=response.output_text
   log(role,"work_update",{"output":output})
  running["state"]="idle"; running["current_task"]="Cycle complete; waiting for next operating cycle"
  running["last_cycle"]=datetime.now(timezone.utc).isoformat()
 except Exception as e:
  running["state"]="error"; running["last_error"]=str(e)[:1000]; running["current_task"]="Cycle failed; will retry"
  log("system","error",{"error":str(e)[:1000]})

async def worker():
 while True:
  await cycle()
  await asyncio.sleep(INTERVAL)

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
 return """<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Autonomous Company</title><style>body{font:16px system-ui;max-width:900px;margin:30px auto;padding:0 16px;background:#10151d;color:#e8edf5}h1{font-size:28px}.card{background:#1b2532;border:1px solid #344254;border-radius:12px;padding:16px;margin:12px 0}.muted{color:#a8b5c7}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style></head><body><h1>Autonomous Company</h1><p class="muted">Persistent multi-agent operating system · owner controls capital</p><div class="card"><h2 id="state">Loading…</h2><div id="task"></div><div id="cycle" class="muted"></div></div><h2>Agent team</h2><div id="team"></div><h2>Activity log</h2><div id="events"></div><script>async function refresh(){let d=await(await fetch('/api/status')).json();let s=d.status;document.getElementById('state').textContent=s.state;document.getElementById('task').textContent=s.current_task;document.getElementById('cycle').textContent='Cycle '+s.cycle+' · Last cycle '+(s.last_cycle||'not completed')+(s.last_error?' · Error: '+s.last_error:'');document.getElementById('team').innerHTML=Object.entries(d.team).map(([k,v])=>'<div class="card"><b>'+k+'</b><p>'+v+'</p></div>').join('');document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}refresh();setInterval(refresh,10000)</script></body></html>"""
