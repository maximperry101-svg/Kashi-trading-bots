from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter()

@router.get("/office", response_class=HTMLResponse)
def ai_headquarters():
    return r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>AI Headquarters</title>
<style>
:root{color-scheme:dark;--bg:#0a101b;--panel:#151f30;--line:#2a3b52;--text:#edf3fb;--muted:#9aacc2;--green:#73dfaa;--amber:#ffd17d;--red:#ff8d94;--blue:#8bc4ff}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(ellipse at 50% 0,#1a2d43 0,#0a101b 62%);color:var(--text);font:14px system-ui,-apple-system,Segoe UI,sans-serif}
header{max-width:1200px;margin:auto;padding:18px 18px 8px;display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
h1{font-size:25px;margin:2px 0}.muted{color:var(--muted)}.eyebrow{font-size:11px;letter-spacing:.14em;text-transform:uppercase;color:var(--blue)}
a{color:var(--blue)}button{border:1px solid var(--line);background:#20334b;color:var(--text);border-radius:9px;padding:9px 12px;font-weight:650}
.wrap{max-width:1200px;margin:auto;padding:10px 18px 28px}.stats{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin:10px 0 16px}
.stat,.panel,.agent{background:linear-gradient(145deg,#19283b,#111b2a);border:1px solid var(--line);border-radius:13px;padding:13px}.stat b{display:block;font-size:22px;margin-top:4px}
.office{position:relative;overflow:hidden;border:1px solid #38516c;border-radius:18px;min-height:450px;background-color:#17283a;background-image:linear-gradient(rgba(130,170,210,.06) 1px,transparent 1px),linear-gradient(90deg,rgba(130,170,210,.06) 1px,transparent 1px);background-size:28px 28px;box-shadow:inset 0 0 70px #07101d}
.officebar{display:flex;justify-content:space-between;gap:10px;padding:13px 16px;border-bottom:1px solid #30465e;background:#101b2a}
.floor{padding:24px;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:18px}
.desk{min-height:155px;border:1px solid #38516b;border-radius:12px;background:rgba(9,18,30,.48);padding:12px;position:relative}
.desk:after{content:"";position:absolute;bottom:15px;left:18%;right:18%;height:9px;border-radius:3px;background:#526a83;box-shadow:0 7px 0 #263c53}
.employee{display:flex;align-items:center;gap:12px;cursor:pointer;position:relative;z-index:1}
.avatar{width:52px;height:58px;position:relative;flex:none;image-rendering:pixelated;animation:bob 2.3s ease-in-out infinite}
.avatar .head{position:absolute;top:2px;left:11px;width:30px;height:27px;background:#e9b98c;border:4px solid #26374a;box-shadow:inset 0 -5px #c98e68}
.avatar .hair{position:absolute;top:0;left:10px;width:32px;height:10px;background:#273447;z-index:2}
.avatar .body{position:absolute;top:29px;left:8px;width:36px;height:26px;background:var(--shirt,#4b9bba);border:4px solid #26374a}
.avatar .legs{position:absolute;bottom:0;left:13px;width:26px;height:8px;background:#34445a}
.avatar.busy .body{animation:typing .22s steps(2) infinite alternate}
.avatar.idle{filter:saturate(.65);animation:none}
@keyframes bob{50%{transform:translateY(-4px)}}@keyframes typing{to{transform:translateY(2px)}}
.agentname{font-weight:750}.role{font-size:12px;color:var(--muted);margin-top:2px}.state{font-size:11px;margin-top:7px;color:var(--green)}
.desklabel{position:absolute;bottom:30px;left:12px;font-size:10px;color:#9aafc4;letter-spacing:.1em;text-transform:uppercase}
.agentgrid{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin-top:14px}
.agent{cursor:pointer;text-align:left;color:var(--text);width:100%}.agent:hover{border-color:var(--blue)}.agenttop{display:flex;align-items:center;gap:10px}.mini{width:33px;height:38px;transform:scale(.72);transform-origin:top left;margin-right:-8px}
.feed{max-height:250px;overflow:auto}.event{padding:9px 0;border-bottom:1px solid var(--line);font-size:13px}.event:last-child{border:0}
.badge{display:inline-block;padding:3px 7px;border-radius:20px;background:#26384d;font-size:11px;color:var(--muted)}.green{color:var(--green)}.amber{color:var(--amber)}.red{color:var(--red)}
.detail{position:fixed;inset:0;background:#0009;display:none;align-items:center;justify-content:center;padding:18px;z-index:5}.detail.open{display:flex}.dialog{max-width:520px;width:100%;background:#142033;border:1px solid #45617f;border-radius:16px;padding:20px;box-shadow:0 20px 70px #000b}.dialog h2{margin-top:0}
.bottom{display:grid;grid-template-columns:1.2fr 1fr;gap:12px;margin-top:14px}
@media(max-width:760px){.stats{grid-template-columns:repeat(2,minmax(0,1fr))}.floor{grid-template-columns:repeat(2,minmax(0,1fr));padding:12px;gap:10px}.desk{min-height:145px}.agentgrid{grid-template-columns:repeat(2,minmax(0,1fr))}.bottom{grid-template-columns:1fr}.office{min-height:500px}}
@media(max-width:430px){.floor{grid-template-columns:1fr}.desk{min-height:115px}.agentgrid{grid-template-columns:1fr 1fr}}
</style></head><body>
<header><div><div class="eyebrow">Live operations · connected agents</div><h1>AI Headquarters</h1><div class="muted">A live visual view of the systems actually running.</div></div><div><a href="/command">Business Command Center ↗</a> &nbsp; <button id="refresh">Refresh</button></div></header>
<main class="wrap">
<div class="stats">
<div class="stat"><span class="muted">Confirmed payouts</span><b id="paid">$0.00</b></div>
<div class="stat"><span class="muted">Active workers</span><b id="active">—</b></div>
<div class="stat"><span class="muted">Paper trades</span><b id="trades">—</b></div>
<div class="stat"><span class="muted">Last update</span><b id="updated" style="font-size:15px">Connecting…</b></div>
</div>
<section class="office">
<div class="officebar"><strong>THE OPERATIONS FLOOR</strong><span class="badge" id="connection">Connecting to Railway…</span></div>
<div class="floor" id="floor"></div>
</section>
<section class="agentgrid" id="cards"></section>
<div class="bottom">
<section class="panel"><h3>Shared activity feed</h3><div class="feed" id="feed"><span class="muted">Loading real system events…</span></div></section>
<section class="panel"><h3>Operations note</h3><p class="muted">Characters reflect connected system roles and their reported status. Animation is decorative; it is not evidence that work is occurring. Click any employee to inspect the latest available details.</p><div class="event"><span class="green">Green</span> · active/online</div><div class="event"><span class="amber">Amber</span> · waiting, starting, or blocked</div><div class="event"><span class="red">Red</span> · error or failed state</div></section>
</div>
</main>
<div class="detail" id="detail"><div class="dialog"><button id="close" style="float:right">Close</button><h2 id="dname">Agent</h2><div class="muted" id="drole"></div><p id="dstate"></p><pre id="ddata" style="white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px;color:#c4d2e3"></pre></div></div>
<script>
const $=id=>document.getElementById(id);let roster=[];
const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const money=n=>'$'+Number(n||0).toFixed(2);
function person(a){return '<div class="avatar '+(a.active?'busy':'idle')+'" style="--shirt:'+a.shirt+'"><i class="hair"></i><i class="head"></i><i class="body"></i><i class="legs"></i></div>'}
function show(a){$('dname').textContent=a.name;$('drole').textContent=a.role;$('dstate').textContent='Current status: '+a.state;$('ddata').textContent=JSON.stringify(a.data,null,2);$('detail').classList.add('open')}
function render(){ $('floor').innerHTML=roster.map(a=>'<div class="desk"><div class="employee" data-id="'+a.id+'">'+person(a)+'<div><div class="agentname">'+esc(a.name)+'</div><div class="role">'+esc(a.role)+'</div><div class="state">'+esc(a.state)+'</div></div></div><div class="desklabel">'+esc(a.desk)+'</div></div>').join('');
$('cards').innerHTML=roster.map(a=>'<button class="agent" data-id="'+a.id+'"><div class="agenttop">'+person(a)+'<div><div class="agentname">'+esc(a.name)+'</div><div class="role">'+esc(a.role)+'</div></div></div><p class="role">'+esc(a.summary)+'</p><span class="badge">'+esc(a.state)+'</span></button>').join('');
document.querySelectorAll('[data-id]').forEach(el=>el.addEventListener('click',()=>show(roster.find(a=>a.id===el.dataset.id))));
}
async function get(url){const r=await fetch(url,{cache:'no-store'});if(!r.ok)throw Error(url+' '+r.status);return r.json()}
async function refresh(){try{
const [status,bounty,task,supervisor]=await Promise.all([get('/api/status'),get('/api/bounty/status'),get('/api/taskops/status'),get('/api/ops/supervisor')]);
const bountyAgent=bounty.agent||{}, taskState=task.status||{}, sup=supervisor.supervisor||{};
const traderAgents=(status.agents||[]).map((a,i)=>({id:a.agent,name:['Avery','Blake','Cameron','Devon'][i]||a.agent,role:'Paper Trading · '+a.agent.replace('trader_',''),desk:'MARKET ANALYSIS',shirt:['#397eac','#9a6cbd','#4f9d82','#b17b47'][i],active:a.status==='active'&&status.status?.state==='working',state:status.status?.state||a.status,summary:a.settled_trades+' settled · '+a.wins+' wins / '+a.losses+' losses',data:a}));
roster=[
{id:'market-scout',name:'Morgan',role:'Taskmarket Scout',desk:'OPPORTUNITY SCANNING',shirt:'#4c9b9a',active:taskState.state==='online'||taskState.state==='scanning',state:taskState.state||'unknown',summary:(task.tasks||[]).length+' saved opportunities',data:task},
{id:'bounty-bidder',name:'Jordan',role:'Bounty Bidder',desk:'BID DESK',shirt:'#b47b51',active:bountyAgent.state==='online',state:bountyAgent.state||'unknown',summary:(bountyAgent.bids_placed||0)+' bids placed',data:bounty},
{id:'supervisor',name:'Taylor',role:'Assignment Supervisor',desk:'OPERATIONS CONTROL',shirt:'#8a77bd',active:sup.state==='online'||sup.state==='monitoring',state:sup.state||'unknown',summary:(sup.new_hires_detected||0)+' hires detected',data:sup},
...traderAgents
];
const paid=Number(sup.payouts_succeeded_cents||0)/100;$('paid').textContent=money(paid);$('active').textContent=roster.filter(a=>a.active).length+' / '+roster.length;$('trades').textContent=String(status.paper?.trades?.length||0);$('updated').textContent=new Date().toLocaleTimeString();$('connection').textContent='Live data connected';$('connection').className='badge green';
const events=status.events||[];$('feed').innerHTML=events.length?events.slice(0,14).map(e=>'<div class="event"><strong>'+esc(e.role)+'</strong> · '+esc(e.event)+'<div class="role">'+esc(e.time)+'</div></div>').join(''):'<span class="muted">No recorded events yet.</span>';render();
}catch(e){$('connection').textContent='Data connection issue';$('connection').className='badge red';$('feed').textContent='Could not load all agent data: '+e.message}
}
$('refresh').onclick=refresh;$('close').onclick=()=>$('detail').classList.remove('open');$('detail').onclick=e=>{if(e.target===$('detail'))$('detail').classList.remove('open')};refresh();setInterval(refresh,10000);
</script></body></html>"""
