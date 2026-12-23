PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>New Life</title><style>
:root{color-scheme:dark}body{font:15px system-ui;margin:0;background:#0e131b;color:#e8edf5}
header{position:sticky;top:0;background:#151c27;padding:10px 14px;display:flex;gap:8px;align-items:center;flex-wrap:wrap;border-bottom:1px solid #2b3647}
h1{font-size:18px;margin:0 auto 0 0}main{max-width:880px;margin:0 auto;padding:12px}
.card{background:#182131;border:1px solid #2b3647;border-radius:10px;padding:12px;margin:10px 0}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(130px,1fr));gap:8px}.m b{display:block;font-size:22px}
.muted{color:#93a3b8;font-size:13px}button{background:#2f6fed;color:#fff;border:0;border-radius:8px;padding:10px 14px;font-size:14px}
button.g{background:#2b3647}button.r{background:#b4443c}button.ok{background:#238a4f}textarea,input{width:100%;box-sizing:border-box;background:#0e131b;color:#e8edf5;border:1px solid #2b3647;border-radius:8px;padding:8px}
.tag{display:inline-block;background:#2b3647;border-radius:6px;padding:2px 6px;margin:2px;font-size:12px}.bad{color:#ff8b82}.good{color:#6fd39a}
a{color:#80b7ff}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style></head><body>
<header><h1>New Life</h1><button onclick="act('START')" class="ok">START</button><button onclick="act('PAUSE')" class="g">PAUSE</button><button class="g" onclick="logout()">Sign out</button></header>
<main><div id="login" class="card" hidden><b>Owner sign-in</b><p class="muted">Enter your owner token.</p><input id="tok" type="password" autocomplete="current-password"><p><button onclick="login()">Sign in</button></p></div>
<div id="app" hidden>
<div id="metrics" class="grid"></div>
<div class="card"><b>Review &amp; apply</b><div id="review"></div></div>
<div class="card"><b>Top opportunities</b><div id="jobs"></div></div>
<div class="card"><b>Workers &amp; roles</b><div id="workers"></div></div>
<div class="card"><b>Active tasks</b><div id="tasks"></div></div>
<div class="card"><b>Errors &amp; blockers</b><div id="errors"></div></div>
<div class="card"><b>Update profile</b><p class="muted">Paste your private profile (YAML or JSON with APPLICANT, RESUME, RELOCATION, FIRST_LIVE_TEST). Stored encrypted on the server; never in the repository.</p>
<div id="pstatus" class="muted"></div><textarea id="prof" rows="6"></textarea><p><button onclick="saveProfile()">UPDATE_PROFILE</button> <button class="g" onclick="firstTest()">Create first live test</button> <button class="g" onclick="verifyAI()">Verify OpenAI</button></p><div id="msg" class="muted"></div></div>
</div></main><script>
const $=id=>document.getElementById(id);const esc=s=>String(s??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function call(m,u,b){const r=await fetch(u,{method:m,headers:{'content-type':'application/json'},body:b?JSON.stringify(b):undefined});
 if(r.status==401){$('login').hidden=false;$('app').hidden=true;throw 'auth'}let j={};try{j=await r.json()}catch(e){}if(!r.ok)throw (j.detail||r.status);return j}
async function login(){try{await call('POST','/new-life/login',{token:$('tok').value});$('tok').value='';load()}catch(e){alert(e)}}
async function logout(){await fetch('/new-life/logout',{method:'POST'});location.reload()}
async function act(a){await call('POST','/api/new-life/engine',{action:a});load()}
async function saveProfile(){try{const r=await call('PUT','/api/new-life/private-profile',{content:$('prof').value});$('prof').value='';$('msg').textContent='Saved sections: '+r.sections.join(', ');load()}catch(e){$('msg').textContent='Error: '+e}}
async function firstTest(){try{const r=await call('POST','/api/new-life/first-live-test');$('msg').textContent='Created opportunity #'+r.job_id+'; verification queued. Press START.';load()}catch(e){$('msg').textContent='Error: '+e}}
async function verifyAI(){const r=await call('POST','/api/new-life/openai/verify');$('msg').textContent=r.ok?'OpenAI authenticated ('+r.model+')':'OpenAI: '+r.error}
async function approve(id){if(!confirm('Authorize submission of this application?'))return;try{await call('POST','/api/new-life/applications/'+id+'/approve',{confirm:true})}catch(e){alert(e)}load()}
async function rejectApp(id){await call('POST','/api/new-life/applications/'+id+'/reject');load()}
async function rejectJob(id){await call('POST','/api/new-life/opportunities/'+id+'/reject');load()}
async function prepare(id){await call('POST','/api/new-life/opportunities/'+id+'/draft');load()}
async function verify(id){await call('POST','/api/new-life/opportunities/'+id+'/verify');load()}
async function retry(id){await call('POST','/api/new-life/tasks/'+id+'/retry');load()}
async function answer(id){const l=prompt('Field label to answer');if(!l)return;const v=prompt('Answer for: '+l);if(v==null)return;await call('POST','/api/new-life/applications/'+id+'/answers',{answers:{[l]:v}});load()}
async function load(){try{const d=await call('GET','/api/new-life/dashboard');$('login').hidden=true;$('app').hidden=false;
 const m=(k,v)=>'<div class="card m"><span class="muted">'+k+'</span><b>'+esc(v)+'</b></div>';
 $('metrics').innerHTML=m('Engine',d.engine)+m('Health',d.service_health)+m('Opportunities',d.opportunities)+m('Awaiting approval',d.awaiting_approval.length)+m('Submitted',d.confirmed_submissions)+m('Responses',d.employer_responses)+m('API today','$'+d.api.spent_today_usd+' / $'+d.api.daily_budget_usd);
 $('review').innerHTML=d.awaiting_approval.map(a=>'<div class="card"><b>'+esc(a.title)+'</b> · '+esc(a.company)+' <span class="tag">'+esc(a.status)+'</span>'+(a.blocker?'<div class="bad">'+esc(a.blocker)+'</div>':'')+
  (a.missing.length?'<div>Needs you: '+a.missing.map(x=>'<span class="tag bad">'+esc(x.label)+'</span>').join('')+'</div>':'<div class="good">All fields resolved</div>')+
  '<p><button class="ok" onclick="approve('+a.id+')">APPROVE_SUBMISSION</button> <button class="g" onclick="answer('+a.id+')">Answer</button> <button class="r" onclick="rejectApp('+a.id+')">REJECT</button></p></div>').join('')||'<p class="muted">Nothing awaiting review.</p>';
 $('jobs').innerHTML=d.top_opportunities.map(j=>'<div class="card"><b>'+esc(j.title)+'</b> · '+esc(j.company)+' <span class="tag">'+j.score+' '+esc(j.tier)+'</span>'+(j.housing?'<span class="tag good">housing</span>':'')+
  '<div class="muted">Unverified: '+esc(j.missing_verification.join(', ')||'none')+'</div><p><a href="'+esc(j.url)+'" target="_blank" rel="noopener noreferrer">Source</a> <button class="g" onclick="verify('+j.id+')">Verify</button> <button onclick="prepare('+j.id+')">REVIEW_AND_APPLY</button> <button class="r" onclick="rejectJob('+j.id+')">REJECT_OPPORTUNITY</button></p></div>').join('')||'<p class="muted">No opportunities yet.</p>';
 $('workers').innerHTML=d.heartbeats.map(h=>'<div>'+esc(h.worker)+' · '+esc(h.role)+' · <span class="'+(h.alive?'good':'bad')+'">'+(h.alive?'alive':'stale')+'</span> · '+esc(h.state)+' '+esc(h.current_task)+' <span class="muted">'+h.age_seconds+'s</span></div>').join('')||'<p class="muted">No worker heartbeats yet.</p>';
 $('tasks').innerHTML=d.active_tasks.map(t=>'<div>#'+t.id+' '+esc(t.kind)+' · '+esc(t.status)+' · attempt '+t.attempts+'</div>').join('')||'<p class="muted">None.</p>';
 $('errors').innerHTML=d.errors.map(t=>'<div class="bad">#'+t.id+' '+esc(t.kind)+' '+esc(t.status)+': '+esc(t.error)+' <button class="g" onclick="retry('+t.id+')">RETRY_FAILED_TASK</button></div>').join('')||'<p class="muted">No errors.</p>';
 const p=await call('GET','/api/new-life/private-profile/status');$('pstatus').textContent=p.imported?'Profile imported. Still needed from you: '+(p.missing.join(', ')||'nothing'):'Profile not imported yet.'}catch(e){if(e!=='auth')console.log(e)}}
load();setInterval(load,10000)</script></body></html>"""
