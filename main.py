import os, json, asyncio, sqlite3, time, statistics
from datetime import datetime, timezone, timedelta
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
MIN_VOLUME=float(os.getenv("PAPER_MIN_VOLUME_24H","0"))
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
 c.execute("""CREATE TABLE IF NOT EXISTS research_reports(id INTEGER PRIMARY KEY,created_at TEXT,report_date TEXT UNIQUE,model TEXT,report_json TEXT,estimated_cost_usd REAL)""")
 c.commit(); return c
def log(role,event,detail):
 c=db(); c.execute("INSERT INTO events(ts,role,event,detail) VALUES(?,?,?,?)",(now(),role,event,json.dumps(detail,default=str)[:16000])); c.commit(); c.close()

def set_api_cooldown(minutes=40, reason="rate_limit"):
 until=(datetime.now(timezone.utc)+timedelta(minutes=minutes)).isoformat()
 c=db(); c.execute("INSERT OR REPLACE INTO app_state(key,value) VALUES('api_rate_limit_until',?)",(until,)); c.commit(); c.close()
 log("system","api_cooldown_set",{"until":until,"reason":reason})
def api_cooldown_active():
 c=db(); row=c.execute("SELECT value FROM app_state WHERE key='api_rate_limit_until'").fetchone(); c.close()
 if not row: return False
 try: return datetime.fromisoformat(row["value"])>datetime.now(timezone.utc)
 except Exception: return False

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
async def analyst_team(market):
 # One API request returns four role-isolated assessments. This reduces request
 # pressure; the perspectives are separated by prompt, but are not four isolated model calls.
 if not client: return {}
 payload={k:market.get(k) for k in ["ticker","title","subtitle","yes_sub_title","no_sub_title","rules_primary","rules_secondary","status","yes_bid_dollars","yes_ask_dollars","no_bid_dollars","no_ask_dollars","last_price_dollars","volume_24h_fp","open_interest_fp","yes_ask_size_fp","no_ask_size_fp","close_time","expiration_time"]}
 roles="\\n".join([f"{role}: {mission}" for role,mission in TEAM.items()])
 assessment={"type":"object","additionalProperties":False,"properties":{"probability_yes":{"type":"number"},"confidence":{"type":"number"},"recommendation":{"type":"string","enum":["YES","NO","PASS"]},"reason":{"type":"string"},"missing_evidence":{"type":"array","items":{"type":"string"}},"evidence_for":{"type":"array","items":{"type":"string"}},"evidence_against":{"type":"array","items":{"type":"string"}}},"required":["probability_yes","confidence","recommendation","reason","missing_evidence","evidence_for","evidence_against"]}
 schema={"type":"object","additionalProperties":False,"properties":{role:assessment for role in TEAM},"required":list(TEAM.keys())}
 prompt=f"""Assess this one prediction-market contract from FOUR SEPARATE ROLE PERSPECTIVES.
Each role must reason independently and must not refer to or harmonize with the other roles. Return one assessment under each exact role key. These are separate virtual $100 accounts. Estimate P(YES), not a feeling. Do not confuse market price with true probability. High confidence requires specific evidence. General model knowledge is not live evidence. If current information is needed but not supplied, or settlement is ambiguous, PASS. Never fabricate facts, citations, sources, scores, news, or research.
ROLE INSTRUCTIONS:
{roles}
MARKET DATA: {json.dumps(payload,default=str)}"""
 try:
  resp=await client.responses.create(model=MODEL,input=prompt,max_output_tokens=2400,reasoning={"effort":"low"},text={"format":{"type":"json_schema","name":"four_trader_assessments","strict":True,"schema":schema}})
  usage=getattr(resp,"usage",None)
  if usage:
   input_tokens=int(getattr(usage,"input_tokens",0) or 0); output_tokens=int(getattr(usage,"output_tokens",0) or 0)
   estimated_cost=input_tokens*0.10/1000000+output_tokens*0.50/1000000
   c=db(); c.execute("INSERT INTO api_usage(ts,model,input_tokens,output_tokens,cost_usd) VALUES(?,?,?,?,?)",(now(),MODEL,input_tokens,output_tokens,estimated_cost)); c.commit(); c.close()
  raw=(resp.output_text or "").strip()
  if not raw: raise ValueError("Empty output; status="+str(getattr(resp,"status",None))+"; incomplete="+str(getattr(resp,"incomplete_details",None))+"; id="+str(getattr(resp,"id",None)))
  obj=json.loads(raw); results={}
  # Start the seven-day clock only after the first successful AI analysis.
  c=db()
  c.execute("INSERT OR IGNORE INTO app_state(key,value) VALUES('challenge_started_at',?)",(now(),))
  c.commit(); c.close()
  for role in TEAM:
   item=obj[role]; p=num(item.get("probability_yes"),-1); conf=num(item.get("confidence"),-1)
   if not (0<=p<=1 and 0<=conf<=1): raise ValueError("Invalid probability/confidence for "+role)
   rec=str(item.get("recommendation","PASS")).upper()
   if rec not in ("YES","NO","PASS"): rec="PASS"
   results[role]={"role":role,"probability_yes":p,"confidence":conf,"recommendation":rec,"reason":str(item.get("reason",""))[:500],"missing_evidence":item.get("missing_evidence",[])[:5],"analysis_ok":True,"response_id":getattr(resp,"id",None)}
  return results
 except Exception as e:
  if "429" in str(e) or "rate_limit_exceeded" in str(e): set_api_cooldown(40,"analyst_rate_limit")
  log("system","team_analysis_failed",{"error":str(e)[:500]})
  return {role:{"role":role,"probability_yes":0.5,"confidence":0,"recommendation":"PASS","reason":"Team analysis error: "+str(e)[:300],"missing_evidence":["analysis failed"],"analysis_ok":False} for role in TEAM}

async def run_research_director():
 """Daily read-only strategic review; recommendations only, no authority to act."""
 global client, OPENAI_KEY_CONFIGURED
 api_key=os.getenv("OPENAI_API_KEY","").strip()
 OPENAI_KEY_CONFIGURED=bool(api_key)
 if not api_key: return {"ran":False,"reason":"OpenAI key unavailable"}
 today=datetime.now(timezone.utc).date().isoformat()
 c=db()
 if c.execute("SELECT 1 FROM research_reports WHERE report_date=?",(today,)).fetchone():
  c.close(); return {"ran":False,"reason":"Today's review already exists"}
 if api_cooldown_active():
  c.close(); return {"ran":False,"reason":"API rate-limit cooldown active"}
 spend=float(c.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0] or 0)
 if spend>=4.50:
  c.close(); log("research_director","skipped_budget_guard",{"estimated_spend_usd":spend}); return {"ran":False,"reason":"API safety reserve reached"}
 events=c.execute("SELECT ts,role,event,detail FROM events ORDER BY id DESC LIMIT 50").fetchall()
 trades=c.execute("SELECT agent,ticker,title,side,entry_price,entry_cost,status,result,pnl FROM paper_trades ORDER BY id DESC LIMIT 30").fetchall()
 stats={}
 for role in TEAM:
  row=c.execute("SELECT COUNT(*) n,COALESCE(SUM(CASE WHEN status='settled' THEN pnl ELSE 0 END),0) pnl,COALESCE(SUM(CASE WHEN status='open' THEN entry_cost ELSE 0 END),0) exposure FROM paper_trades WHERE agent=?",(role,)).fetchone()
  stats[role]=dict(row)
 c.close()
 evidence={"as_of_utc":now(),"recent_events":[{"ts":r["ts"],"role":r["role"],"event":r["event"],"detail":json.loads(r["detail"])} for r in events],"paper_trades":[dict(t) for t in trades],"agent_stats":stats,"rules":{"paper_only":True,"no_real_orders":True,"starting_bankroll_per_agent":STARTING_BANKROLL,"max_trade_cost":MAX_TRADE,"max_open_exposure":MAX_OPEN_EXPOSURE,"api_budget_usd":5.0,"safety_pause_usd":4.50}}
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
 prompt=("You are the Research Director for a legal-income experimentation lab, not a trader. Review the evidence and find the fastest credible route to real revenue beyond prediction markets. Rank by probability of first revenue, time, startup cost, risk, automation, and human labor. Prefer low-cost tests verifiable in 1-3 days. Avoid generic ideas unless buyer, offer, channel, and test are concrete. Do not assume specialist skills, audience, or spare capital. Treat all estimates as hypotheses. You have NOT performed live web research: do not claim current demand/pricing or invent sources, customers, or sales. State what external evidence must be verified. Analyze weaknesses in the paper-trading experiment, but do not encourage more bets or weaken safeguards to create activity. You may recommend code changes but cannot trade, spend, subscribe, change risk limits, or deploy. JSON only. Evidence: "+json.dumps(evidence,default=str))
 try:
  client=AsyncOpenAI(api_key=api_key)
  resp=await client.responses.create(model=MODEL,input=prompt,max_output_tokens=1600,reasoning={"effort":"low"},text={"format":{"type":"json_schema","name":"research_director_report","strict":True,"schema":schema}})
  report=json.loads((resp.output_text or "").strip())
  usage=getattr(resp,"usage",None); it=int(getattr(usage,"input_tokens",0) or 0); ot=int(getattr(usage,"output_tokens",0) or 0)
  cost=it*0.10/1000000+ot*0.50/1000000
  c=db(); c.execute("INSERT OR REPLACE INTO research_reports(created_at,report_date,model,report_json,estimated_cost_usd) VALUES(?,?,?,?,?)",(now(),today,MODEL,json.dumps(report),cost))
  if it or ot: c.execute("INSERT INTO api_usage(ts,model,input_tokens,output_tokens,cost_usd) VALUES(?,?,?,?,?)",(now(),MODEL,it,ot,cost))
  c.commit(); c.close()
  log("research_director","daily_review_completed",{"report_date":today,"opportunities":len(report["opportunities"]),"estimated_cost_usd":cost})
  return {"ran":True,"report_date":today,"opportunities":len(report["opportunities"]),"estimated_cost_usd":cost}
 except Exception as e:
  if "429" in str(e) or "rate_limit_exceeded" in str(e): set_api_cooldown(40,"research_director_rate_limit")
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
  candidates=sorted(candidates,key=lambda m:(num(m.get("volume_24h_fp"),num(m.get("volume_24h"),0))),reverse=True)[:MAX_MARKETS_PER_CYCLE]
  running["current_task"]=f"Independent analysis of {len(candidates)} liquid markets"
  for idx,m in enumerate(candidates):
   if api_cooldown_active():
    running["state"]="paused"; running["current_task"]="Waiting for OpenAI rate-limit cooldown to expire"; break
   running["current_task"]=f"One-call four-role analysis {idx+1}/{len(candidates)}: {m.get('ticker')}"
   spend=db(); current_spend=spend.execute("SELECT COALESCE(SUM(cost_usd),0) FROM api_usage").fetchone()[0]; spend.close()
   if current_spend>=4.50:
    running["state"]="paused"; running["current_task"]="Paused: API usage reached $4.50 safety reserve below the $5 cap"; log("overseer","api_budget_pause",{"estimated_spend_usd":current_spend}); return
   batch_results=await analyst_team(m)
   for role,mission in TEAM.items():
    result=batch_results.get(role,{"role":role,"probability_yes":0.5,"confidence":0,"recommendation":"PASS","reason":"Missing role assessment","analysis_ok":False})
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
  c=db(); row=c.execute("SELECT value FROM app_state WHERE key='challenge_started_at'").fetchone(); c.close()
  if row:
   started=datetime.fromisoformat(row["value"])
   if (datetime.now(timezone.utc)-started).total_seconds()>=7*86400:
    running["state"]="completed"; running["current_task"]="Seven-day paper challenge complete"; return
  await run_cycle()
  try: await run_research_director()
  except Exception as e: log("research_director","worker_review_error",{"error":str(e)[:300]})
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
 next_cycle_due=(datetime.fromisoformat(running["last_cycle"])+timedelta(seconds=INTERVAL)).isoformat() if running["last_cycle"] else None
 challenge_day=(max(1,int((datetime.now(timezone.utc)-datetime.fromisoformat(challenge_started_at)).total_seconds()//86400)+1) if challenge_started_at else 0)
 return {"status":running,"config":{"challenge_started_at":challenge_started_at,"challenge_day":challenge_day,"challenge_duration_days":7,"interval_seconds":INTERVAL,"max_markets_per_cycle":MAX_MARKETS_PER_CYCLE,"model":MODEL,"paper_only":True,"starting_bankroll_per_agent":STARTING_BANKROLL,"virtual_capital_across_four_traders":STARTING_BANKROLL*len(TEAM),"max_trade_cost":MAX_TRADE,"max_open_exposure_per_agent":OVERSEER_POLICY["max_open_exposure_per_agent"],"minimum_edge":OVERSEER_POLICY["min_edge"],"minimum_confidence":OVERSEER_POLICY["min_confidence"],"minimum_24h_volume":MIN_VOLUME,"openai_key_configured":OPENAI_KEY_CONFIGURED,"overseer":OVERSEER_POLICY,"competition_days":7,"api_cost_cap_usd":5.0,"api_cost_actual_usd":api_cost_actual},"agents":agent_stats,"paper":{"open_exposure":round(exposure,2),"settled_count":settled[0],"realized_gross_pnl":round(settled[1],2),"fees_included":False,"trades":[dict(t) for t in trades]},"research_director":{"schedule":"once daily after a normal cycle","latest_report":latest_director_report,"latest_attempt":latest_director_event,"authority":"read-only recommendations; no trades, purchases, risk changes, or deployments"},"runtime":{"next_cycle_due":next_cycle_due,"api_rate_limit_until":api_cooldown_until},"events":[{"time":r["ts"],"role":r["role"],"event":r["event"],"detail":json.loads(r["detail"])} for r in events]}
@app.get("/",response_class=HTMLResponse)
def dashboard():
 return """<!doctype html>
<html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Four-Trader Paper Competition</title>
<style>
body{font:15px system-ui;max-width:1100px;margin:24px auto;padding:0 14px;background:#10151d;color:#e8edf5}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:10px}
.card{background:#1b2532;border:1px solid #344254;border-radius:10px;padding:14px;margin:10px 0}
.muted{color:#a8b5c7}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}
</style></head><body>
<h1>Four-Trader Paper Competition</h1>
<p class="muted">Four isolated $100 virtual accounts · independent strategies · rule-based overseer · no real orders</p>
<div class="grid" id="stats"></div>
<h2>Research Director</h2><pre id="director" class="card">Daily strategy review pending.</pre>
<h2>Trader scorecards</h2><div id="agents"></div>
<h2>Paper trades</h2><div id="trades"></div>
<h2>Recent agent activity</h2><div id="events"></div>
<script>
async function refresh(){
 try{
  const d=await (await fetch('/api/status')).json(), s=d.status, p=d.paper;
  document.getElementById('stats').innerHTML=[
   ['System state',s.state],['Cycle',s.cycle],['Markets fetched',s.markets_seen],
   ['Open positions',p.trades.filter(t=>t.status==='open').length],
   ['Combined open exposure','$'+p.open_exposure],
   ['Realized gross P&L','$'+p.realized_gross_pnl],['Settled trades',p.settled_count],
   ['API spend estimate','
  ].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');
  const dr=d.research_director.latest_report;
  document.getElementById('director').textContent=dr?JSON.stringify(dr.report,null,2):'Daily review has not run yet.';
  document.getElementById('agents').innerHTML=d.agents.map(a=>
   '<div class="card"><h3>'+a.agent+'</h3>'+
   '<p>Virtual equity at entry mark: $'+a.paper_equity_at_entry_mark.toFixed(2)+'</p>'+
   '<p>Cash balance: $'+a.cash_balance.toFixed(2)+' · Open exposure: $'+a.open_exposure.toFixed(2)+'</p>'+
   '<p>Realized gross P&L: $'+a.realized_gross_pnl.toFixed(2)+' · Settled: '+a.settled_trades+
   ' · Wins: '+a.wins+' · Losses: '+a.losses+'</p></div>'
  ).join('');
  document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>
   '<div class="card"><b>'+t.agent+' · '+t.ticker+' · '+t.side.toUpperCase()+'</b>'+
   '<p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+
   ' · '+t.status+(t.status==='settled'?' · gross P&L $'+t.pnl:'')+'</p></div>'
  ).join(''):'<p class="muted">No positions opened. Passing on weak opportunities is allowed.</p>';
  document.getElementById('events').innerHTML=d.events.map(e=>
   '<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+
   JSON.stringify(e.detail,null,2)+'</pre></div>'
  ).join('');
 }catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e;}
}
refresh();setInterval(refresh,10000);
</script></body></html>"""
+d.config.api_cost_actual_usd],['Last cycle',s.last_cycle||'Pending'],['Next cycle due',d.runtime.next_cycle_due||'Starting']
  ].map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><h2>'+x[1]+'</h2></div>').join('');
  const dr=d.research_director.latest_report;
  document.getElementById('director').textContent=dr?JSON.stringify(dr.report,null,2):'Daily review has not run yet.';
  document.getElementById('agents').innerHTML=d.agents.map(a=>
   '<div class="card"><h3>'+a.agent+'</h3>'+
   '<p>Virtual equity at entry mark: $'+a.paper_equity_at_entry_mark.toFixed(2)+'</p>'+
   '<p>Cash balance: $'+a.cash_balance.toFixed(2)+' · Open exposure: $'+a.open_exposure.toFixed(2)+'</p>'+
   '<p>Realized gross P&L: $'+a.realized_gross_pnl.toFixed(2)+' · Settled: '+a.settled_trades+
   ' · Wins: '+a.wins+' · Losses: '+a.losses+'</p></div>'
  ).join('');
  document.getElementById('trades').innerHTML=p.trades.length?p.trades.map(t=>
   '<div class="card"><b>'+t.agent+' · '+t.ticker+' · '+t.side.toUpperCase()+'</b>'+
   '<p>'+t.title+'</p><p>'+t.contracts+' contracts · entry $'+t.entry_price+' · cost $'+t.entry_cost+
   ' · '+t.status+(t.status==='settled'?' · gross P&L $'+t.pnl:'')+'</p></div>'
  ).join(''):'<p class="muted">No positions opened. Passing on weak opportunities is allowed.</p>';
  document.getElementById('events').innerHTML=d.events.map(e=>
   '<div class="card"><b>'+e.role+' · '+e.event+'</b><p class="muted">'+e.time+'</p><pre>'+
   JSON.stringify(e.detail,null,2)+'</pre></div>'
  ).join('');
 }catch(e){document.getElementById('stats').textContent='Dashboard refresh error: '+e;}
}
refresh();setInterval(refresh,10000);
</script></body></html>"""
