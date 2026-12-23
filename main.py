import asyncio, json, os, sqlite3, urllib.request
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

DB_PATH=os.getenv("DATABASE_PATH","/data/crypto_paper.db")
POLL_SECONDS=max(300,int(os.getenv("POLL_SECONDS","900")))
SYMBOLS=["BTC-USD","ETH-USD","SOL-USD"]
FEE=0.006
SLIPPAGE=0.001
STARTING_CASH=1000.0
MODE="PAPER ONLY — LIVE ORDERS DISABLED"

def now(): return datetime.now(timezone.utc).isoformat()
def db():
    os.makedirs(os.path.dirname(DB_PATH) or ".",exist_ok=True)
    c=sqlite3.connect(DB_PATH,timeout=20); c.row_factory=sqlite3.Row; return c

def init_db():
    with db() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS account(id INTEGER PRIMARY KEY CHECK(id=1),cash REAL NOT NULL,starting_cash REAL NOT NULL,created_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS positions(symbol TEXT PRIMARY KEY,qty REAL NOT NULL,cost_basis REAL NOT NULL,entry_price REAL NOT NULL,opened_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS trades(id INTEGER PRIMARY KEY AUTOINCREMENT,ts TEXT NOT NULL,symbol TEXT NOT NULL,side TEXT NOT NULL,qty REAL NOT NULL,price REAL NOT NULL,gross REAL NOT NULL,fee REAL NOT NULL,cash_flow REAL NOT NULL,pnl REAL,reason TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS signals(id INTEGER PRIMARY KEY AUTOINCREMENT,ts TEXT NOT NULL,symbol TEXT NOT NULL,candle_time INTEGER NOT NULL,price REAL NOT NULL,ema20 REAL,ema50 REAL,rsi14 REAL,signal TEXT NOT NULL,UNIQUE(symbol,candle_time));
        CREATE TABLE IF NOT EXISTS prices(symbol TEXT PRIMARY KEY,price REAL NOT NULL,candle_time INTEGER NOT NULL,updated_at TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS equity_snapshots(id INTEGER PRIMARY KEY AUTOINCREMENT,ts TEXT NOT NULL,equity REAL NOT NULL,cash REAL NOT NULL);
        """)
        c.execute("INSERT OR IGNORE INTO account VALUES(1,?,?,?)",(STARTING_CASH,STARTING_CASH,now()))

def get_candles(symbol):
    url=f"https://api.exchange.coinbase.com/products/{symbol}/candles?granularity=3600"
    req=urllib.request.Request(url,headers={"User-Agent":"CryptoPaperResearch/1.0","Accept":"application/json"})
    with urllib.request.urlopen(req,timeout=15) as r: raw=json.loads(r.read().decode())
    rows=sorted(raw,key=lambda x:x[0])
    if len(rows)>1: rows=rows[:-1]  # ignore the still-forming hourly candle
    return [{"t":int(x[0]),"close":float(x[4])} for x in rows]

def ema(v,n):
    out=[None]*len(v)
    if len(v)<n:return out
    p=sum(v[:n])/n;out[n-1]=p;k=2/(n+1)
    for i in range(n,len(v)):p=v[i]*k+p*(1-k);out[i]=p
    return out

def rsi(v,n=14):
    out=[None]*len(v)
    if len(v)<=n:return out
    ds=[v[i]-v[i-1] for i in range(1,n+1)]
    g=sum(max(x,0) for x in ds)/n;l=sum(max(-x,0) for x in ds)/n
    out[n]=100 if l==0 else 100-100/(1+g/l)
    for i in range(n+1,len(v)):
        d=v[i]-v[i-1];g=(g*(n-1)+max(d,0))/n;l=(l*(n-1)+max(-d,0))/n
        out[i]=100 if l==0 else 100-100/(1+g/l)
    return out

def account_values(c):
    a=c.execute("SELECT cash,starting_cash FROM account WHERE id=1").fetchone()
    ps=c.execute("SELECT * FROM positions").fetchall()
    px={x["symbol"]:x["price"] for x in c.execute("SELECT * FROM prices")}
    mv=sum(p["qty"]*px.get(p["symbol"],p["entry_price"]) for p in ps)
    return a["cash"]+mv,mv,a["cash"],a["starting_cash"]

def process_market(symbol,candles):
    if len(candles)<60:return {"symbol":symbol,"status":"insufficient_history"}
    v=[x["close"] for x in candles];f=ema(v,20);s=ema(v,50);rr=rsi(v);i=len(v)-1
    if any(x is None for x in (f[i],s[i],f[i-1],s[i-1],rr[i])):return {"symbol":symbol,"status":"indicators_unavailable"}
    price,t,r=v[i],candles[i]["t"],rr[i]
    buy=f[i-1]<=s[i-1] and f[i]>s[i] and 50<=r<=70
    sell=f[i]<s[i] or r>=78
    label="BUY" if buy else ("SELL" if sell else "HOLD")
    with db() as c:
        c.execute("INSERT OR REPLACE INTO prices VALUES(?,?,?,?)",(symbol,price,t,now()))
        if c.execute("SELECT 1 FROM signals WHERE symbol=? AND candle_time=?",(symbol,t)).fetchone():
            return {"symbol":symbol,"price":price,"rsi14":round(r,2),"signal":label,"status":"already_processed"}
        c.execute("INSERT INTO signals(ts,symbol,candle_time,price,ema20,ema50,rsi14,signal) VALUES(?,?,?,?,?,?,?,?)",(now(),symbol,t,price,f[i],s[i],r,label))
        pos=c.execute("SELECT * FROM positions WHERE symbol=?",(symbol,)).fetchone()
        eq,exposure,cash,_=account_values(c)
        if pos and sell:
            fill=price*(1-SLIPPAGE);gross=pos["qty"]*fill;fee=gross*FEE;net=gross-fee;pnl=net-pos["cost_basis"]
            c.execute("UPDATE account SET cash=cash+? WHERE id=1",(net,))
            c.execute("INSERT INTO trades(ts,symbol,side,qty,price,gross,fee,cash_flow,pnl,reason) VALUES(?,?,?,?,?,?,?,?,?,?)",(now(),symbol,"SELL",pos["qty"],fill,gross,fee,net,pnl,"EMA20 below EMA50 or RSI >= 78"))
            c.execute("DELETE FROM positions WHERE symbol=?",(symbol,));action="PAPER_SELL"
        elif not pos and buy and cash>10 and exposure<eq*0.30:
            budget=min(cash,eq*0.10);notional=budget/(1+FEE);fee=notional*FEE;fill=price*(1+SLIPPAGE);qty=notional/fill;spent=notional+fee
            c.execute("UPDATE account SET cash=cash-? WHERE id=1",(spent,))
            c.execute("INSERT INTO positions VALUES(?,?,?,?,?)",(symbol,qty,spent,fill,now()))
            c.execute("INSERT INTO trades(ts,symbol,side,qty,price,gross,fee,cash_flow,pnl,reason) VALUES(?,?,?,?,?,?,?,?,?,?)",(now(),symbol,"BUY",qty,fill,notional,fee,-spent,None,"EMA20 crossed above EMA50; RSI 50–70"))
            action="PAPER_BUY"
        else:action="HOLD"
        neweq,_,newcash,_=account_values(c);c.execute("INSERT INTO equity_snapshots(ts,equity,cash) VALUES(?,?,?)",(now(),neweq,newcash))
    return {"symbol":symbol,"price":price,"rsi14":round(r,2),"ema20":round(f[i],4),"ema50":round(s[i],4),"signal":label,"action":action}

async def run_cycle():
    out=[]
    for symbol in SYMBOLS:
        try:out.append(await asyncio.to_thread(process_market,symbol,await asyncio.to_thread(get_candles,symbol)))
        except Exception as e:out.append({"symbol":symbol,"status":"data_error","error":str(e)[:200]})
    return {"checked_at":now(),"results":out}

monitor={"state":"starting","symbols":{},"checked_at":None}

async def worker():
    while True:
        try:
            result=await run_cycle()
            flags={x["symbol"]:x.get("status") or x.get("action") or "checked" for x in result["results"]}
            bad=sum(v in ("data_error","insufficient_history","indicators_unavailable") for v in flags.values())
            monitor.update(state="degraded" if bad else "online",symbols=flags,checked_at=result["checked_at"])
            if bad: print("[crypto-paper] incomplete market data",bad,flush=True)
        except Exception as exc:
            monitor.update(state="error",symbols={},checked_at=now())
            print("[crypto-paper] cycle failed",type(exc).__name__,flush=True)
        await asyncio.sleep(POLL_SECONDS)

@asynccontextmanager
async def lifespan(app):
    init_db();task=asyncio.create_task(worker());yield;task.cancel()
    try:await task
    except asyncio.CancelledError:pass

app=FastAPI(title="Crypto Paper Trading Research",version="1.0",lifespan=lifespan)

@app.get("/health")
def health():return {"ok":True,"mode":MODE,"time":now()}

@app.get("/api/status")
def status():
    with db() as c:
        eq,mv,cash,start=account_values(c)
        positions=[dict(x) for x in c.execute("SELECT p.*,COALESCE(pr.price,p.entry_price) mark_price FROM positions p LEFT JOIN prices pr ON p.symbol=pr.symbol")]
        trades=[dict(x) for x in c.execute("SELECT * FROM trades ORDER BY id DESC LIMIT 25")]
        prices=[dict(x) for x in c.execute("SELECT * FROM prices ORDER BY symbol")]
        closed=c.execute("SELECT COUNT(*) n FROM trades WHERE side='SELL'").fetchone()["n"]
        wins=c.execute("SELECT COUNT(*) n FROM trades WHERE side='SELL' AND pnl>0").fetchone()["n"]
        realized=c.execute("SELECT COALESCE(SUM(pnl),0) n FROM trades WHERE side='SELL'").fetchone()["n"]
        signals=[dict(x) for x in c.execute("SELECT * FROM signals ORDER BY id DESC LIMIT 15")]
    unreal=sum(p["qty"]*p["mark_price"]-p["cost_basis"] for p in positions)
    return {"monitor":monitor,"mode":MODE,"starting_cash":round(start,2),"cash":round(cash,2),"equity":round(eq,2),"return_pct":round((eq/start-1)*100,3),"market_exposure":round(mv,2),"realized_pnl":round(realized,2),"unrealized_pnl":round(unreal,2),"closed_trades":closed,"win_rate_pct":round(wins/closed*100,1) if closed else None,"positions":positions,"prices":prices,"recent_trades":trades,"recent_signals":signals,"poll_seconds":POLL_SECONDS,"symbols":SYMBOLS,"fee_per_side_pct":FEE*100,"slippage_per_side_pct":SLIPPAGE*100,"last_updated":now()}

@app.get("/api/markets")
def markets():
    with db() as c:return [dict(x) for x in c.execute("SELECT * FROM prices ORDER BY symbol")]

@app.get("/api/trades")
def trades():
    with db() as c:return [dict(x) for x in c.execute("SELECT * FROM trades ORDER BY id DESC LIMIT 100")]

@app.post("/api/scan")
async def scan():return await run_cycle()

@app.get("/api/backtest")
async def backtest():
    results=[]
    for symbol in SYMBOLS:
        try:
            candles=await asyncio.to_thread(get_candles,symbol);v=[x["close"] for x in candles];f=ema(v,20);s=ema(v,50);rr=rsi(v)
            cash,qty,cost,fills,peak,dd=10000.0,0.0,0.0,[],10000.0,0.0
            for i in range(50,len(v)):
                if any(x is None for x in (f[i],s[i],f[i-1],s[i-1],rr[i])):continue
                up=f[i-1]<=s[i-1] and f[i]>s[i] and 50<=rr[i]<=70;down=f[i]<s[i] or rr[i]>=78
                if qty==0 and up:
                    n=cash/(1+FEE);fee=n*FEE;qty=n/(v[i]*(1+SLIPPAGE));cost=n+fee;cash=0
                elif qty>0 and down:
                    net=qty*v[i]*(1-SLIPPAGE)*(1-FEE);fills.append(net-cost);cash=net;qty=0;cost=0
                value=cash+qty*v[i];peak=max(peak,value);dd=max(dd,(peak-value)/peak if peak else 0)
            final=cash+qty*v[-1];bh=10000*v[-1]/v[50]
            results.append({"symbol":symbol,"bars":len(v),"strategy_return_pct":round((final/10000-1)*100,2),"buy_hold_return_pct":round((bh/10000-1)*100,2),"closed_trades":len(fills),"win_rate_pct":round(sum(x>0 for x in fills)/len(fills)*100,1) if fills else None,"max_drawdown_pct":round(dd*100,2),"ending_equity":round(final,2)})
        except Exception as e:results.append({"symbol":symbol,"error":str(e)[:200]})
    return {"method":"EMA20/EMA50 crossover; RSI14 entry filter; long-only; modeled 0.6% fee and 0.1% slippage each side","results":results,"warning":"Only latest public hourly candles are used. A short backtest is not evidence of a durable edge or a forecast."}

@app.get("/",response_class=HTMLResponse)
def dashboard():
    return HTMLResponse("""<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1"><title>Crypto Paper Lab</title><style>
    body{font:15px system-ui;background:#10151d;color:#e8edf4;margin:0;padding:20px}main{max-width:1000px;margin:auto}h1{margin-bottom:4px}.muted,.small{color:#9eacbd}.banner{background:#382b12;color:#ffd98b;padding:12px;border-radius:10px;margin:16px 0}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px}.card{background:#1b2532;padding:14px;border-radius:10px}.value{font-size:24px;font-weight:700}table{width:100%;border-collapse:collapse;margin-top:12px}td,th{text-align:left;padding:9px;border-bottom:1px solid #344050}button{padding:10px 14px;background:#426caa;color:white;border:0;border-radius:8px}section{margin-top:22px;overflow:auto}</style></head><body><main><h1>Crypto Paper Trading Lab</h1><div class="muted">Independent research bot · Coinbase public hourly data · auto-refresh 60s</div><div class="banner"><b>PAPER MODE ONLY.</b> No exchange account, API key, deposits, leverage, or live orders. Virtual starting balance: $1,000.</div><div class="grid" id="cards"></div><section><h2>Market prices & positions</h2><div id="markets"></div></section><section><h2>Recent simulated trades</h2><div id="trades"></div></section><section><h2>Backtest snapshot</h2><button onclick="bt()">Run backtest</button><pre id="back" class="small"></pre></section><div class="small" id="updated"></div></main><script>
    async function load(){try{let s=await(await fetch('/api/status')).json(),cards=[['Virtual equity','$'+s.equity.toFixed(2)],['Cash','$'+s.cash.toFixed(2)],['Return',s.return_pct.toFixed(2)+'%'],['Realized P/L','$'+s.realized_pnl.toFixed(2)],['Unrealized P/L','$'+s.unrealized_pnl.toFixed(2)],['Closed trades',s.closed_trades],['Win rate',s.win_rate_pct===null?'—':s.win_rate_pct+'%']];document.getElementById('cards').innerHTML=cards.map(x=>'<div class="card"><div class="muted">'+x[0]+'</div><div class="value">'+x[1]+'</div></div>').join('');document.getElementById('markets').innerHTML='<table><tr><th>Symbol</th><th>Price</th><th>Position</th><th>Mark value</th></tr>'+s.prices.map(p=>{let q=s.positions.find(x=>x.symbol===p.symbol);return '<tr><td>'+p.symbol+'</td><td>$'+p.price.toFixed(4)+'</td><td>'+(q?q.qty.toFixed(6):'Flat')+'</td><td>'+(q?'$'+(q.qty*p.price).toFixed(2):'—')+'</td></tr>'}).join('')+'</table>';document.getElementById('trades').innerHTML='<table><tr><th>Time</th><th>Symbol</th><th>Side</th><th>Price</th><th>P/L</th><th>Reason</th></tr>'+s.recent_trades.map(t=>'<tr><td>'+t.ts.slice(0,16)+'</td><td>'+t.symbol+'</td><td>'+t.side+'</td><td>$'+t.price.toFixed(4)+'</td><td>'+(t.pnl===null?'—':'$'+t.pnl.toFixed(2))+'</td><td>'+t.reason+'</td></tr>').join('')+'</table>';document.getElementById('updated').textContent='Scanner '+s.monitor.state+' · Last check '+(s.monitor.checked_at||'pending')+' · '+Object.entries(s.monitor.symbols).map(([k,v])=>k+' '+v).join(' · ')+' · cycle '+s.poll_seconds+'s'}catch(e){document.getElementById('updated').textContent='Waiting for market-data cycle: '+e}}async function bt(){document.getElementById('back').textContent='Running…';let r=await(await fetch('/api/backtest')).json();document.getElementById('back').textContent=JSON.stringify(r,null,2)}load();setInterval(load,60000);</script></body></html>""")
