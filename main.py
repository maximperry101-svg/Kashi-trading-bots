import os, json, asyncio, sqlite3, time, statistics
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from typing import Any
import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from openai import AsyncOpenAI

DB=os.getenv("DATABASE_PATH","/data/agent.db")
MODEL=os.getenv("OPENAI_MODEL","gpt-5-mini")
INTERVAL=max(1800,int(os.getenv("CYCLE_INTERVAL_SECONDS","3600")))
MAX_MARKETS_PER_CYCLE=max(1,min(3,int(os.getenv("MAX_MARKETS_PER_CYCLE","3"))))
KALSHI_BASE=os.getenv("KALSHI_BASE_URL","https://external-api.kalshi.com/trade-api/v2").rstrip("/")
STARTING_BANKROLL=float(os.getenv("PAPER_STARTING_BANKROLL","100"))
MAX_TRADE=float(os.getenv("PAPER_MAX_TRADE","2"))
MAX_OPEN_EXPOSURE=float(os.getenv("PAPER_MAX_EXPOSURE","10"))
MIN_VOLUME=float(os.getenv("PAPER_MIN_VOLUME_24H","100"))
MIN_EDGE=float(os.getenv("PAPER_MIN_EDGE","0.10"))
client=None
OPENAI_KEY_CONFIGURED=False
running={"state":"starting","cycle":0,"last_cycle":None,"current_task":"Starting","last_error":None,"markets_seen":0,"paper_trades":0}
TEAM={
"trader_fundamentals":"INDEPENDENT TRADER 1 — FUNDAMENTALS. Estimate probability from contract wording, event structure, base rates, and durable facts. Do not invent live facts or sources. If current evidence is missing, PASS. You cannot see other traders' work.",
"trader_rules":"INDEPENDENT TRADER 2 — CONTRACT SPECIALIST. Focus on settlement rules, authority, deadlines, exceptions, ambiguity, and unexpected resolution risks. Do not copy other agents. If rules or quotes are unclear, PASS.",
"trader_quant":"INDEPENDENT TRADER 3 — QUANTITATIVE. Focus on price-implied probability, base rates, uncertainty, liquidity, and conservative edge. Do not claim statistical validation without data. PASS when evidence is inadequate.",
"trader_contrarian":"INDEPENDENT TRADER 4 — CONTRARIAN. Try to disprove the opportunity. Look for hidden risks, selection bias, market efficiency, stale quotes, and reasons the price may be right. You cannot see other traders' work.",
}
OVERSEER_POLICY={"mode":"rule_based","description":"Monitors each trader independently; no forecasts, no forced trades, no historical edits.","min_confidence":0.60,"min_edge":0.12,"max_open_exposure_per_agent":10.0}

def now(): return datetime.now(timezone.utc).isoformat()
def db():
 os.makedirs(os.path.dirname(DB) or ".",exist_ok=True)
 c=sqlite3.connect(DB,timeout=30); c.row_factory=sqlite3.Row
 c.execute("PRAGMA journal_mode=WAL")
 c.execute("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY,ts TEXT,role TEXT,event TEXT,detail TEXT)")
 c.execute("""CREATE TABLE IF NOT EXISTS paper_trades(id INTEGER PRIMARY KEY,created_at TEXT,ticker TEXT,title TEXT,side TEXT,contracts INTEGER,entry_price REAL,entry_cost REAL,status TEXT DEFAULT 'open',settled_at TEXT,result TEXT,pnl REAL,analysis TEXT)""")
 cols=[r[1] for r in c.execute("PRAGMA table_info(paper_trades)").fetchall()]
 if "agent" not in cols: c.execute("ALTER TABLE paper_trades ADD COLUMN agent TEXT DEFAULT 'legacy'")
 c.execute("CREATE TABLE IF NOT EXISTS snapshots(ticker TEXT PRIMARY KEY,updated_at TEXT,data TEXT)")
 c.execute("CREATE TABLE IF NOT EXISTS app_state(key TEXT PRIMARY KEY,value TEXT)")
 c.execute("CREATE TABLE IF NOT EXISTS api_usage(id INTEGER PRIMARY KEY,ts TEXT,model TEXT,input_tokens INTEGER,output_tokens INTEGER,cost_usd REAL)")
 c.commit(); return c
def log(role,event,detail):
 c=db(); c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(now(),role,event,json.dumps(detail,default=str)[:16000])); c.commit(); c.close()
def num(x,default=0.0):
 try: return float(x)
 except (TypeError,ValueError): return default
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
 params={"limit":1000,"mve_filter":"exclude","min_close_ts":int(time.time())}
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
async def analyst(role,mission,market):
 if not client: return {"role":role,"probability_yes":0.5,"confidence":0,"recommendation":"PASS","reason":"OPENAI_API_KEY missing","analysis_ok":False}
 payload={k:market.get(k) for k in ["ticker","title","subtitle","yes_sub_title","no_sub_title","rules_primary","rules_secondary","status","yes_bid_dollars","yes_ask_dollars","no_bid_dollars","no_ask_dollars","last_price_dollars","volume_24h_fp","open_interest_fp","close_time","expiration_time"]}
 prompt=f"""You are {role}. {mission}
You are an independent trader with a separate $100 simulated account. Estimate P(YES), not a feeling. Do not confuse market price with true probability. High confidence requires specific evidence. General model knowledge is not live evidence. If current information is needed but not supplied, or settlement is ambiguous, PASS. Never fabricate facts, citations, sources, scores, news, or research.
Market data: {json.dumps(payload,default=str)}"""
 schema={"type":"object","additionalProperties":False,"properties":{"probability_yes":{"type":"number"},"confidence":{"type":"number"},"recommendation":{"type":"string","enum":["YES","NO","PASS"]},"reason":{"type":"string"},"missing_evidence":{"type":"array","items":{"type":"string"}},"evidence_for":{"type":"array","items":{"type":"string"}},"evidence_against":{"type":"array","items":{"type":"string"}}},"required":["probability_yes","confidence","recommendation","reason","missing_evidence","evidence_for","evidence_against"]}
 try:
  resp=await client.responses.create(model=MODEL,input=prompt,max_output_tokens=1200,reasoning={"effort":"low"},text={"format":{"type":"json_schema","name":"trader_assessment","strict":True,"schema":schema}})
  usage=getattr(resp,"usage",None)
  if usage:
   input_tokens=int(getattr(usage,"input_tokens",0) or 0); output_tokens=int(getattr(usage,"output_tokens",0) or 0)
   estimated_cost=input_tokens*0.10/1000000+output_tokens*0.50/1000000
   c=db(); c.execute("INSERT INTO api_usage(ts,model,input_tokens,output_tokens,cost_usd) VALUES(?,?,?,?,?)",(now(),MODEL,input_tokens,output_tokens,estimated_cost)); c.commit(); c.close()
  raw=(resp.output_text or "").strip()
  if not raw: raise ValueError("Empty output; status="+str(getattr(resp,"status",None))+"; incomplete="+str(getattr(resp,"incomplete_details",None))+"; id="+str(getattr(resp,"id",None)))
  obj=json.loads(raw)
  p=num(obj.get("probability_yes"),-1); conf=num(obj.get("confidence"),-1)
  if not (0<=p<=1 and 0<=conf<=1): raise ValueError("Invalid probability/confidence range")
  rec=str(obj.get("recommendation","PASS")).upper()
  if rec not in ("YES","NO","PASS"): rec="PASS"
  return {"role":role,"probability_yes":p,"confidence":conf,"recommendation":rec,"reason":str(obj.get("reason",""))[:500],"missing_evidence":obj.get("missing_evidence",[])[:5],"analysis_ok":True,"response_id":getattr(resp,"id",None)}
 except Exception as e:
  return {"role":role,"probability_yes":0.5,"confidence":0,"recommendation":"PASS","reason":"Analyst error: "+str(e)[:300],"missing_evidence":["analysis failed"],"analysis_ok":False}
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
async def run_cycle():
 global client, OPENAI_KEY_CONFIGURED
 running["cycle"]+=1; running["current_task"]="Retrieving open Kalshi markets"; running["state"]="working"
 # Refresh the secret at cycle start instead of relying only on import-time state.
 api_key=os.getenv("OPENAI_API_KEY","").strip()
 OPENAI_KEY_CONFIGURED=bool(api_key)
 client=AsyncOpenAI(api_key=api_key) if api_key else None
 try:
  markets=await fetch_markets()
  running["markets_seen"]=len(markets)
  await settle_open_trades(markets)
  # Store fresh public market snapshots. Never submit orders to Kalshi.
  c=db()
  for m in markets:
   ticker=m.get("ticker")
   if ticker: c.execute("INSERT OR REPLACE INTO snapshots(ticker,updated_at,data) VALUES(?,?,?)",(ticker,now(),json.dumps(m)))
  c.commit(); c.close()
  if not client:
   running["state"]="blocked"; running["current_task"]="Market feed is live; set OPENAI_API_KEY for agent analysis"
   log("system","markets_fetched_no_ai",{"markets":len(markets)}); return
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
   filter_counts["not_expired"]+=1
   # Multivariate combo markets often have no independent executable quote.
   if m.get("mve_collection_ticker"): continue
   filter_counts["not_multivariate"]+=1
   volume=num(m.get("volume_24h_fp"),num(m.get("volume_24h"),0))
   if volume<MIN_VOLUME: continue
   filter_counts["volume_ok"]+=1
   yes_ask=get_price(m,"yes_ask_dollars","yes_ask")
   no_ask=get_price(m,"no_ask_dollars","no_ask")
   if not (0<yes_ask<1) or not (0<no_ask<1): continue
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
  # Limit LLM spend while scanning; prioritize markets with the most recent volume.
  candidates=sorted(candidates,key=lambda m:num(m.get("volume_24h_fp"),num(m.get("volume_24h"),0)),reverse=True)[:MAX_MARKETS_PER_CYCLE]
  running["current_task"]=f"Independent analysis of {len(candidates)} liquid markets"
  for idx,m in enumerate(candidates):
   running["current_task"]=f"Analyzing {idx+1}/{len(candidates)}: {m.get('ticker')}"
   for role,mission in TEAM.items():
    spend=db(); current_spend=spend.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0]; spend.close()
    if current_spend>=4.50:
     running["state"]="paused"; running["current_task"]="Paused: API usage reached $4.50 safety reserve below the $5 cap"; log("overseer","api_budget_pause",{"estimated_spend_usd":current_spend}); return
    result=await analyst(role,mission,m)
    log(role,"analyst_assessment",{"ticker":m.get("ticker"),"probability_yes":result["probability_yes"],"confidence":result["confidence"],"recommendation":result["recommendation"],"reason":result["reason"],"missing_evidence":result.get("missing_evidence",[]),"analysis_ok":result.get("analysis_ok",False),"response_id":result.get("response_id")})
    if not result.get("analysis_ok"): continue
    yes_ask=get_price(m,"yes_ask_dollars","yes_ask")
    no_ask=get_price(m,"no_ask_dollars","no_ask")
    yes_edge=result["probability_yes"]-yes_ask
    no_edge=(1-result["probability_yes"])-no_ask
    side="yes" if yes_edge>=no_edge else "no"
    edge=max(yes_edge,no_edge)
    price=yes_ask if side=="yes" else no_ask
    directional=result["recommendation"]==("YES" if side=="yes" else "NO")
    assessment={"agent":role,"ticker":m.get("ticker"),"probability_yes":result["probability_yes"],"confidence":result["confidence"],"recommendation":result["recommendation"],"selected_side":side,"estimated_edge":round(edge,4),"market_price_yes_ask":yes_ask,"market_price_no_ask":no_ask,"reason":result["reason"],"caveat":"Unverified single-model estimate; not calibrated and not live external research."}
    log("overseer","agent_review",{**assessment,"decision":"PASS"})
    if result["confidence"]<OVERSEER_POLICY["min_confidence"] or edge<OVERSEER_POLICY["min_edge"] or not directional or not (0<price<1): continue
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
    log("paper_exchange","simulated_order_filled",{"trade_id":trade_id,"agent":role,"ticker":m.get("ticker"),"side":side,"contracts":contracts,"entry_price":price,"cost":cost,"max_payout":contracts,"edge":edge,"note":"SIMULATED ONLY; separate agent ledger; no Kalshi order submitted"})
  running["state"]="idle"; running["current_task"]="Cycle complete; next cycle starts automatically"
  running["last_cycle"]=now(); log("system","cycle_complete",{"markets":len(markets),"analyzed":len(candidates)})
 except Exception as e:
  running["state"]="error"; running["last_error"]=str(e)[:1000]; running["current_task"]="Cycle failed; retrying after interval"
  log("system","cycle_error",{"error":str(e)[:1000]})
async def worker():
 while True:
  await run_cycle()
  await asyncio.sleep(INTERVAL)
@asynccontextmanager
async def lifespan(app):
 task=asyncio.create_task(worker())
 yield
 task.cancel()
 try: await task
 except asyncio.CancelledError: pass
app=FastAPI(title="Kalshi Multi-Agent Paper Trading Lab",lifespan=lifespan)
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
  agent_stats.append({"agent":role,"starting_bankroll":STARTING_BANKROLL,"realized_gross_pnl":round(row["pnl"],4),"open_exposure":round(row["exposure"],4),"capital_deployed_total":round(row["deployed"],4),"settled_trades":row["wins"]+row["losses"],"wins":row["wins"],"losses":row["losses"],"paper_equity_at_entry_mark":round(STARTING_BANKROLL+row["pnl"],4),"cash_balance":round(STARTING_BANKROLL+row["pnl"]-row["deployed"],4),"status":"active"})
 exposure=c.execute("SELECT COALESCE(SUM(entry_cost),0) FROM paper_trades WHERE status='open'").fetchone()[0]
 settled=c.execute("SELECT COUNT(*),COALESCE(SUM(pnl),0) FROM paper_trades WHERE status='settled'").fetchone()
 c.close()
 return {"status":running,"config":{"interval_seconds":INTERVAL,"max_markets_per_cycle":MAX_MARKETS_PER_CYCLE,"model":MODEL,"paper_only":True,"starting_bankroll_per_agent":STARTING_BANKROLL,"virtual_capital_across_four_traders":STARTING_BANKROLL*len(TEAM),"max_trade_cost":MAX_TRADE,"max_open_exposure_per_agent":OVERSEER_POLICY["max_open_exposure_per_agent"],"minimum_edge":OVERSEER_POLICY["min_edge"],"minimum_confidence":OVERSEER_POLICY["min_confidence"],"minimum_24h_volume":MIN_VOLUME,"openai_key_configured":OPENAI_KEY_CONFIGURED,"overseer":OVERSEER_POLICY,"competition_days":7,"api_cost_cap_usd":5.0,"api_cost_actual_usd":round(c.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0],6)},"agents":agent_stats,"paper":{"open_exposure":round(exposure,2),"settled_count":settled[0],"realized_gross_pnl":round(settled[1],2),"fees_included":False,"trades":[dict(t) for t in trades]},"events":[{"time":r["ts"],"role":r["role"],"event":r["event"],"detail":json.loads(r["detail"])} for r in events]}
@app.get("/",response_class=HTMLResponse)
def dashboard():
 return """<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Kalshi Paper Lab</title><style>body{font:15px system-ui;max-width:1100px;margin:24px auto;padding:0 14px;background:#10151d;color:#e8edf5}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(180px,1fr));gap:10px}.card{background:#1b2532;border:1px solid #344254;border-radius:10px;padding:14px;margin:10px 0}.muted{color:#a8b5c7}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}.good{color:#76d7a5}</style></head><body><h1>Four-Trader Paper Competition</h1><p class="muted">Four isolated $100 paper accounts · rule-based overseer · no real orders</p><div class="grid" id="stats"></div><h2>Trader scorecards</h2><div id="agents"></div><h2>Paper trades</h2><div id="trades"></div><h2>Agent activity</h2><div id="events"></div><script>async function refresh(){try{let d=await(await fetch('/api/status')).json(),s=d.status,p=d.paper;document.getElementById('agents').innerHTML=d.agents.map(a=>'<div class="card"><h3>'+a.agent+'</h3><p>Paper equity: .innerHTML=[['State',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],['Paper positions',p.trades.filter(t=>t.status==='open').length],['Open exposure','$'+p.open_exposure],['Realized gross P&L',',['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
+a.paper_equity_at_entry_mark.toFixed(2)+' · Realized gross P&L: .innerHTML=[['State',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],['Paper positions',p.trades.filter(t=>t.status==='open').length],['Open exposure','$'+p.open_exposure],['Realized P&L','$'+p.realized_pnl],['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
+a.realized_gross_pnl.toFixed(2)+'</p><p>Open exposure: .innerHTML=[['State',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],['Paper positions',p.trades.filter(t=>t.status==='open').length],['Open exposure','$'+p.open_exposure],['Realized P&L','$'+p.realized_pnl],['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
+a.open_exposure.toFixed(2)+' · Settled: '+a.settled_trades+' · Wins: '+a.wins+' · Losses: '+a.losses+'</p></div>').join('');document.getElementById('stats').innerHTML=[['State',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],['Paper positions',p.trades.filter(t=>t.status==='open').length],['Open exposure','$'+p.open_exposure],['Realized P&L','$'+p.realized_pnl],['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
+p.realized_gross_pnl],['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
+a.paper_equity.toFixed(2)+' · Realized gross P&L: .innerHTML=[['State',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],['Paper positions',p.trades.filter(t=>t.status==='open').length],['Open exposure','$'+p.open_exposure],['Realized P&L','$'+p.realized_pnl],['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
+a.realized_gross_pnl.toFixed(2)+'</p><p>Open exposure: .innerHTML=[['State',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],['Paper positions',p.trades.filter(t=>t.status==='open').length],['Open exposure','$'+p.open_exposure],['Realized P&L','$'+p.realized_pnl],['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
+a.open_exposure.toFixed(2)+' · Settled: '+a.settled_trades+' · Wins: '+a.wins+' · Losses: '+a.losses+'</p></div>').join('');document.getElementById('stats').innerHTML=[['State',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],['Paper positions',p.trades.filter(t=>t.status==='open').length],['Open exposure','$'+p.open_exposure],['Realized P&L','$'+p.realized_pnl],['Settled trades',p.settled_count],['Last cycle',s.last_cycle||'Not completed']].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>'<div class="card"><b>'+t.ticker+' · '+t.side.toUpperCase()+'</b><p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+' · '+t.status+(t.status==='settled'?' · P&L $'+t.pnl:'')+'</p></div>').join(''):'<p class="muted">No simulated trades yet. The system will only trade when its filters pass.</p>';document.getElementById('events').innerHTML=d.events.map(e=>'<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+JSON.stringify(e.detail,null,2)+'</pre></div>').join('')}catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e}}refresh();setInterval(refresh,10000)</script></body></html>"""
