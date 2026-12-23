"""In-process worker watchdog and crash supervisor.

Tracks task liveness separately from business progress. It never changes
trading, bidding, spending, or owner permissions.
"""
import asyncio
from datetime import datetime, timezone
from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter()
_started_at = datetime.now(timezone.utc)
_tasks = {}
_restart_counts = {}


def _now():
    return datetime.now(timezone.utc).isoformat()


def _age_seconds(value):
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return max(0, (datetime.now(timezone.utc) - dt).total_seconds())
    except (TypeError, ValueError):
        return None


def _safe_error(value):
    return "Worker error; details withheld" if value else None


def watchdog_snapshot():
    try:
        import main
        import task_ops
        import bounty_ops
        import ops_supervisor
        market = main.running
        checks = [
            {
                "worker": "market_scanner",
                "state": "paused" if market.get("state") in ("paused", "disabled", "completed") else market.get("state", "unknown"),
                "last_activity": market.get("last_cycle"),
                "detail": market.get("current_task"),
                "last_error": _safe_error(market.get("last_error")),
                "age_seconds": _age_seconds(market.get("last_cycle")),
                "task_alive": bool(_tasks.get("market_scanner") and not _tasks["market_scanner"].done()),
            }
        ]
        for name, module, state_key, time_key in (
            ("task_scout", task_ops, "scout_state", "last_scan"),
            ("bounty_worker", bounty_ops, "state", "last_scan"),
            ("ops_supervisor", ops_supervisor, "state", "last_check"),
        ):
            state = getattr(module, state_key)
            checks.append({
                "worker": name, "state": state.get("state", "unknown"),
                "last_activity": state.get(time_key), "detail": state.get("mode"),
                "last_error": _safe_error(state.get("error") or state.get("last_error")),
                "age_seconds": _age_seconds(state.get(time_key)),
                "task_alive": bool(_tasks.get(name) and not _tasks[name].done()),
            })
        import office
        for key in ("bot_studio","job_search","gemini_review"):
            beat = office.worker_pulses.get(key,{})
            checks.append({"worker":key,"state":beat.get("state","starting"),"last_activity":beat.get("at"),
                           "age_seconds":_age_seconds(beat.get("at")),"detail":beat.get("detail"),
                           "last_error":_safe_error(beat.get("error")),"task_alive":bool(_tasks.get(key) and not _tasks[key].done())})
        thresholds = {
            "bot_studio":150,"job_search":4000,"gemini_review":2000,
            "market_scanner": main.INTERVAL + 900,
            "task_scout": task_ops.SCAN_INTERVAL * 2 + 300,
            "bounty_worker": bounty_ops.POLL_SECONDS * 3 + 120,
            "ops_supervisor": ops_supervisor.POLL_SECONDS * 3 + 120,
        }
        uptime = (datetime.now(timezone.utc) - _started_at).total_seconds()
        for item in checks:
            name = item["worker"]
            item["stale_after_seconds"] = thresholds[name]
            age = item["age_seconds"]
            if item["state"] in ("paused", "disabled", "completed"):
                item["health"] = "paused_by_policy"
            elif not item["task_alive"]:
                item["health"] = "restarting" if _restart_counts.get(name, 0) else "not_started"
            elif item["state"] in ("error", "failed"):
                item["health"] = "error"
            elif item["state"] == "waiting_for_agent_credentials":
                item["health"] = "blocked_on_credentials"
            elif (age is not None and age > thresholds[name]) or (age is None and uptime > min(thresholds[name], 900) and item["state"] == "starting"):
                item["health"] = "stale"
            else:
                item["health"] = "online"
        alerts = []
        for item in checks:
            if item["health"] in ("error", "blocked_on_credentials", "not_started", "stale"):
                alerts.append({"severity": "warning", "worker": item["worker"],
                               "message": item.get("last_error") or item["health"]})
            elif item["health"] == "paused_by_policy":
                alerts.append({"severity": "info", "worker": item["worker"],
                               "message": item.get("detail") or "Paused by configured policy"})
        state = "attention_required" if any(a["severity"] == "warning" for a in alerts) else "operational_with_pauses" if alerts else "healthy"
        return {
            "state": state, "checked_at": _now(),
            "uptime_seconds": int(uptime), "supervisor_interval_seconds": 15,
            "workers": checks, "restart_counts": dict(_restart_counts),
            "alerts": alerts,
            "authority": "health monitoring and crashed-coroutine restart only; no trades, bids, submissions, spending, or permission changes",
        }
    except Exception as exc:
        return {"state": "watchdog_error", "checked_at": _now(),
                "error": type(exc).__name__,
                "workers": [], "alerts": [{"severity": "critical", "message": "Watchdog snapshot failed"}]}


async def worker_supervisor(worker_factories, poll_seconds=15, backoff_base_seconds=2):
    """Keep one asyncio task alive per worker; restart only tasks that have exited."""
    global _tasks
    for name, factory in worker_factories.items():
        _restart_counts.setdefault(name, 0)
        _tasks[name] = asyncio.create_task(factory(), name=name)
    try:
        while True:
            for name, factory in worker_factories.items():
                task = _tasks.get(name)
                if task is not None and task.done():
                    error = None
                    try:
                        task.result()
                    except asyncio.CancelledError:
                        error = "Child worker cancelled"
                    except Exception as exc:
                        error = type(exc).__name__
                    _restart_counts[name] = _restart_counts.get(name, 0) + 1
                    try:
                        import main
                        main.log("watchdog", "worker_restarted", {
                            "worker": name, "restart_count": _restart_counts[name],
                            "error": error or "Worker exited unexpectedly",
                        })
                    except Exception:
                        pass
                    await asyncio.sleep(min(30, backoff_base_seconds * (2 ** min(_restart_counts[name] - 1, 4))))
                    _tasks[name] = asyncio.create_task(factory(), name=name)
            await asyncio.sleep(poll_seconds)
    finally:
        children = list(_tasks.values())
        for child in children:
            if child and not child.done():
                child.cancel()
        if children:
            await asyncio.gather(*children, return_exceptions=True)
        _tasks = {}


@router.get("/api/watchdog")
def api_watchdog():
    return watchdog_snapshot()


@router.get("/watchdog", response_class=HTMLResponse)
def watchdog_dashboard():
    return HTMLResponse("""<!doctype html><html><head><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AI HQ · Watchdog</title><style>
body{font:15px system-ui;max-width:1050px;margin:24px auto;padding:0 14px;background:#080c1b;color:#f5f4ff}
a{color:#4ce7f3}.card{background:#111a32;border:1px solid #34466c;border-radius:12px;padding:14px;margin:12px 0}
.good{color:#78efb3}.warn{color:#ffd37d}.bad{color:#ff849e}pre{white-space:pre-wrap;overflow-wrap:anywhere}
</style></head><body><h1>Command Center Watchdog</h1><p><a href="/office">← AI Headquarters</a></p>
<div class="card" id="summary">Connecting…</div><div id="workers"></div><script>
async function refresh(){try{const r=await fetch('/api/watchdog',{cache:'no-store'});const d=await r.json();
const s=document.getElementById('summary');s.textContent='Overall: '+d.state+' · Checked: '+d.checked_at+' · Uptime: '+Math.floor((d.uptime_seconds||0)/60)+' min · Auto-restarts: '+JSON.stringify(d.restart_counts||{});
const root=document.getElementById('workers');root.replaceChildren();
for(const w of d.workers||[]){const box=document.createElement('div');box.className='card';const h=document.createElement('h3');h.textContent=w.worker+' — '+w.health;h.className=w.health==='online'?'good':w.health==='paused_by_policy'?'warn':'bad';box.append(h);
const p=document.createElement('pre');p.textContent='State: '+w.state+'\nLast activity: '+(w.last_activity||'not yet recorded')+'\nAge: '+(w.age_seconds===null?'unknown':Math.round(w.age_seconds)+' seconds')+'\nTask alive: '+w.task_alive+'\nDetail: '+(w.detail||'')+'\nError: '+(w.last_error||'none');box.append(p);root.append(box);}
if(!(d.workers||[]).length)root.textContent=JSON.stringify(d,null,2);
}catch(e){document.getElementById('summary').textContent='Watchdog unavailable: '+e;}}
refresh();setInterval(refresh,15000);
</script></body></html>""")
