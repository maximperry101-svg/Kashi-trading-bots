"""Public vacancy sync and private New Life workspace on the existing volume."""
import asyncio
import hashlib
import hmac
import json
import os
import re
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx
from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

import new_life as nl
import nl_store as store

FINDER = "https://new-life-finder-production.up.railway.app/"
FILLER = "https://newlifefiller-production.up.railway.app"
FEED = "https://raw.githubusercontent.com/maximperry101-svg/New-life-finder/regional-feed/openings.json"
REGIONS = {"MW", "TX", "SE", "NE", "RM", "PAC", "AK"}
PUBLIC_FIELDS = set(("id region title employer location url source checked state pay annual_pay housing terms requirements lodging_mode payroll "
                     "full_time permanent training payroll_rent specialty hours rent fees parking start deadline end housing_url").split())
router = APIRouter()
private = APIRouter(prefix="/api/new-life/owner", dependencies=[Depends(nl.require_owner)])
sync_lock = asyncio.Lock()
# Version keys ensure the first import and authenticated packet check run on upgrade.
CLOCKS = {"regional":"run_regional_lodging","filler":"run_filler_travel"}


def db():
    c=nl.conn()
    c.execute("""CREATE TABLE IF NOT EXISTS nl_saved (
        k TEXT PRIMARY KEY, decision TEXT, job TEXT, packet TEXT, updated TEXT,
        submitted TEXT, receipt TEXT, prepared TEXT)""")
    c.commit()
    return c


def seal(data):
    return store._fernet().encrypt(json.dumps(data).encode()).decode()


def unseal(data):
    return json.loads(store._fernet().decrypt(data.encode())) if data else None


def follow_up(submitted):
    if not submitted:return None
    day=datetime.fromisoformat(submitted).astimezone(ZoneInfo("America/Indiana/Indianapolis")).date()
    count=0
    while count<3:
        day+=timedelta(days=1)
        if day.weekday()<5:count+=1
    return day.isoformat()


def import_tracking(c, raw):
    """Idempotent import of owner records. Never put private tracking in nl_jobs."""
    if not raw:return 0
    key="tracker_import:"+hashlib.sha256(raw.encode()).hexdigest()
    if store.get_state(c,key):return 0
    items=json.loads(raw)
    if not isinstance(items,list) or len(items)>100:raise ValueError("invalid tracker import")
    saved=0
    with c:
        for r in items:
            j={k:str(r.get(k) or "").strip()[:300] for k in ("title","company","location")}
            if not j["title"] or not j["company"]:raise ValueError("missing role")
            status=r["status"]
            if status not in ("Draft","Applied"):raise ValueError("invalid status")
            at=datetime.fromisoformat(r["at"])
            if not at.tzinfo or at>datetime.now(timezone.utc)+timedelta(minutes=5):
                raise ValueError("bad receipt date")
            ts=at.astimezone(timezone.utc).isoformat()
            confirmed=status=="Applied"
            if confirmed and not str(r.get("receipt") or "").strip():raise ValueError("receipt required")
            job_key="|".join(v.lower() for v in j.values())[:590]
            j.update(key=job_key,external="receipt" if confirmed else "email draft")
            if not confirmed:j["draft_subject"]=str(r["subject"])[:200]
            prev=c.execute("SELECT * FROM nl_saved WHERE k=?",(job_key,)).fetchone()
            if prev and (not confirmed or prev["submitted"]):continue
            if prev and prev["decision"] in ("Interview","Offer","Rejected"):status=prev["decision"]
            c.execute("""INSERT INTO nl_saved(k,decision,job,updated,submitted,receipt,prepared)
                VALUES(?,?,?,?,?,?,?) ON CONFLICT(k) DO UPDATE SET decision=excluded.decision,
                submitted=excluded.submitted,receipt=excluded.receipt,updated=excluded.updated""",
                (job_key,status,seal(j),ts,ts if confirmed else None,
                 seal(str(r["receipt"])[:300]) if confirmed else None,None if confirmed else ts))
            saved+=1
        c.execute("INSERT OR IGNORE INTO nl_state VALUES(?,?)",(key,store.now()))
    return saved


async def filler(method, path, data=None):
    key = os.getenv("NL_FILL_TOKEN")
    if not key:
        raise HTTPException(503, "Filler connection is not configured.")
    try:
        async with httpx.AsyncClient(timeout=12, follow_redirects=False) as client:
            response = await client.request(method, FILLER+"/internal/"+path,
                headers={"Authorization":"Bearer "+key}, json=data)
            response.raise_for_status()
            return response.json()
    except (httpx.HTTPError, ValueError):
        raise HTTPException(503, "Filler unavailable. Your saved drafts are still here.")


async def current_profile(c):
    p=store.load_private_profile(c)
    if not p:
        p=await filler("GET","profile")
        if not p.get("applicant") or not p.get("resume"):
            raise HTTPException(503,"Private profile is not loaded.")
        if not store.load_private_profile(c):
            store.save_private_profile(c,p)
        p=store.load_private_profile(c)
    return p


def public_snapshot(data):
    if data.get("version")!=1 or not isinstance(data.get("jobs"),list) or len(data["jobs"])>120:
        raise ValueError("invalid feed")
    ts=datetime.fromisoformat(data["as_of"].replace("Z","+00:00"))
    if ts.tzinfo is None or ts > datetime.now(timezone.utc)+timedelta(minutes=10):
        raise ValueError("bad timestamp")
    if not isinstance(data.get("regions"),list) or not set(data["regions"])<=REGIONS:
        raise ValueError("invalid region")
    rows={}
    for item in data["jobs"]:
        if not isinstance(item,dict) or not re.fullmatch("[a-z0-9-]{1,100}",str(item.get("id") or "")):
            raise ValueError("invalid record")
        if item.get("state") not in ("listed","check","closed") or item.get("region") not in REGIONS:
            raise ValueError("invalid listing")
        if not all(isinstance(item.get(k),str) and item[k].strip() for k in ("title","employer","location","checked","url")):
            raise ValueError("incomplete listing")
        if not item["url"].startswith("https://") or item["id"] in rows:
            raise ValueError("bad url or duplicate")
        rows[item["id"]]={k:item[k] for k in PUBLIC_FIELDS if k in item}
    return {"version":1,"regions":list(dict.fromkeys(data["regions"])),"as_of":data["as_of"],"jobs":list(rows.values())}


def ingest(c, payload, versions=None):
    feed=public_snapshot(payload)
    old=store.get_state(c,"public_feed")
    if old and datetime.fromisoformat(json.loads(old)["as_of"])>datetime.fromisoformat(feed["as_of"]):
        raise ValueError("older snapshot")
    now=store.now()
    with c:
        c.execute("UPDATE nl_jobs SET status='expired' WHERE external_id LIKE 'regional:%' AND status='new'")
        for j in feed["jobs"]:
            pay=j.get("pay") or [None,None]
            if len(pay)!=2: raise ValueError("invalid pay")
            status="closed" if j["state"]=="closed" else "new"
            desc=" ".join(str(j.get(k) or "") for k in ("terms","requirements","housing"))
            c.execute("""INSERT INTO nl_jobs(external_id,title,company,location,url,source,description,salary_min,
                     salary_max,salary_period,housing,employment_type,created_at,updated_at,status)
                     VALUES(?,?,?,?,?,'Regional scout',?,?,?,'hour',?,?,?,?,?)
                     ON CONFLICT(external_id) DO UPDATE SET title=excluded.title,company=excluded.company,
                     location=excluded.location,url=excluded.url,description=excluded.description,
                     salary_min=excluded.salary_min,salary_max=excluded.salary_max,housing=excluded.housing,
                     employment_type=excluded.employment_type,updated_at=excluded.updated_at,
                     status=CASE WHEN nl_jobs.status IN ('expired','new','closed') THEN excluded.status ELSE nl_jobs.status END""",
                     ("regional:"+j["id"],j["title"],j["employer"],j["location"],j["url"],desc,
                      pay[0],pay[1],int(bool(j.get("housing"))), "full-time" if j.get("full_time") else "",now,now,status))
        c.execute("INSERT OR REPLACE INTO nl_state VALUES('public_feed',?)",(json.dumps(feed),))
        if versions is not None:
            c.execute("INSERT OR REPLACE INTO nl_state VALUES('feed_versions',?)",(json.dumps(versions),))
        c.execute("INSERT OR REPLACE INTO nl_state VALUES('last_sync',?)",(now,))
    return len(feed["jobs"])


def merge_updates(c, reports):
    """Keep the combined result across runs. Review edits never imply a regional search."""
    previous=json.loads(store.get_state(c,"public_feed","null"))
    versions=json.loads(store.get_state(c,"feed_versions","{}"))
    rows={j["id"]:j for j in (previous or {}).get("jobs",[])}
    coverage=previous
    stamps={k:datetime.fromisoformat(v) for k,v in versions.items()}
    for source,report in reports.items():
        report=public_snapshot(report)
        ts=datetime.fromisoformat(report["as_of"])
        if source!="review" and (not coverage or ts>datetime.fromisoformat(coverage["as_of"])):
            coverage=report
        for item in report["jobs"]:
            key=item["id"]
            if key in stamps and stamps[key]>=ts:continue
            if key in rows and rows[key]["checked"]>item["checked"]:continue
            rows[key]=item
            stamps[key]=ts
            versions[key]=report["as_of"]
    if not coverage:raise ValueError("no scout report")
    # Keep recent open results first. Remember retired IDs to prevent old snapshots
    # from bringing them back the next time the baseline is read.
    order=sorted(rows.values(),key=lambda j:(j["state"]!="closed",j["checked"],stamps.get(j["id"],datetime.min.replace(tzinfo=timezone.utc))),reverse=True)
    baseline={j["id"] for payload in reports.values() for j in payload["jobs"]}
    keep=baseline | {j["id"] for j in order[:120]}
    return ingest(c,{**coverage,"jobs":order[:120]},{k:v for k,v in versions.items() if k in keep})


async def fetch_feed():
    async with httpx.AsyncClient(timeout=15,headers={"User-Agent":"NewLifeBoard/4"}) as client:
        async def read(name):
            r=await client.get(FEED.rsplit("/",1)[0]+"/"+name+".json")
            r.raise_for_status()
            if len(r.content)>2_000_000: raise ValueError("oversize")
            report=public_snapshot(r.json())
            for item in report["jobs"]:
                pay=item.get("pay")
                if pay is not None and (not isinstance(pay,list) or len(pay)!=2 or
                        not all(type(n) in (int,float) and 0<n<10000 for n in pay) or pay[0]>pay[1]):
                    raise ValueError("invalid pay")
                datetime.strptime(item["checked"],"%Y-%m-%d")
            return report
        names=("openings","scout","review")
        results=await asyncio.gather(*(read(name) for name in names),return_exceptions=True)
        return dict(zip(names,results))


async def check_filler(c):
    # Validate the authenticated path, including the renderer, without recording an application.
    p=await current_profile(c)
    probe=await filler("POST","packet",{"title":"Connectivity check","company":"Local preview","profile":p})
    if not probe.get("resume") or not probe.get("letter") or probe.get("status")!="draft":
        raise ValueError("packet")
    store.set_state(c,"filler_ok",store.now())


async def sync_once():
    async with sync_lock:
        with closing(db()) as c:
            if store.get_state(c,"engine","running")!="running":
                return
            store.recover_stale(c)
            for kind,seconds in (("regional",600),("filler",1800)):
                clock=CLOCKS[kind]
                last=store.get_state(c,clock,"0")
                if time.time()-float(last)>=seconds:
                    if store.enqueue(c,kind,dedupe_key="board:"+kind):
                        store.set_state(c,clock,str(time.time()))
            for _ in range(2):
                task=store.claim(c,"newlife",["regional","filler"])
                if not task: break
                kind=task["kind"]
                try:
                    n=0
                    if kind=="regional":
                        reports=await fetch_feed()
                        valid={k:v for k,v in reports.items() if isinstance(v,dict)}
                        if valid:
                            n=merge_updates(c,valid)
                        if len(valid)!=len(reports) or not valid:
                            raise ValueError("incomplete feed")
                    else:
                        await check_filler(c)
                    nl._source_record(c,kind,"ok",n)
                    store.complete(c,task["id"],{"records":n})
                except Exception as exc:
                    c.rollback()
                    err=type(exc).__name__
                    nl._source_record(c,kind,"error",0,err)
                    if store.fail(c,task,err)=="failed":
                        # Back off for five minutes after an exhausted check.
                        clock=CLOCKS[kind]
                        store.set_state(c,clock,str(time.time()-(300 if kind=="regional" else 1500)))
            # This optional queue does not use the general-purpose AI worker.
            selected=os.getenv("NL_PREPARE_IDS","").strip()
            if selected:
                try:
                    created=await prepare_selected(c,selected)
                    if created:print("New Life private form drafts prepared",created,flush=True)
                except Exception as exc:
                    c.rollback()
                    print("New Life private form draft error",type(exc).__name__,flush=True)
            store.heartbeat(c,"newlife","recruiter","waiting")
            c.execute("DELETE FROM nl_tasks WHERE kind IN ('regional','filler') AND status IN ('done','failed') AND updated_at<?",
                      ((datetime.now(timezone.utc)-timedelta(days=14)).isoformat(),))
            c.commit()


async def loop():
    # Deliberately independent of company AI, trading and collaboration cycles.
    try:
        with closing(db()) as c:
            count=import_tracking(c,os.getenv("NL_TRACKER_IMPORT"))
            if count:print("New Life tracker imported",count,flush=True)
    except Exception as exc:
        print("New Life tracker import failed:",type(exc).__name__,flush=True)
    while True:
        try:
            await sync_once()
        except Exception as exc:
            print("New Life sync:", type(exc).__name__,flush=True)
        await asyncio.sleep(60)


@router.get("/new-life")
def redirect():
    return RedirectResponse(FINDER)


@router.get("/api/new-life/board")
def board():
    with closing(db()) as c:
        feed=json.loads(store.get_state(c,"public_feed","null"))
        # No private application state, profile, reasons, manual entries or credentials.
        sources=[dict(r) for r in c.execute("SELECT source,last_result,last_run,records FROM nl_source_runs WHERE source IN ('regional','jobicy','remotive','filler')")]
        rows=c.execute("""SELECT title,company,location,url,source,substr(description,1,1800) description,
                           salary_min,salary_max,salary_period,employment_type,updated_at
                       FROM nl_jobs WHERE (external_id LIKE 'jobicy:%' OR external_id LIKE 'remotive:%')
                       AND remote=1 AND status NOT IN ('expired','closed') AND updated_at>=?
                       ORDER BY updated_at DESC LIMIT 500""",((datetime.now(timezone.utc)-timedelta(days=2)).isoformat(),))
        remote=[dict(r) for r in rows if re.match(r"^https://(?:www\.)?(jobicy|remotive)\.com/",r["url"] or "")]
        return {"version":2,"regional":feed, "remote":remote, "sources":sources,
                "synced_at":store.get_state(c,"last_sync"),"filler_checked":store.get_state(c,"filler_ok"),
                "engine":store.get_state(c,"engine","running")}


class Login(BaseModel):
    code: str=Field(min_length=1,max_length=512)


@router.post("/api/new-life/login")
async def login(body: Login):
    secret=nl.owner_secret()
    if not secret: raise HTTPException(503,"Sign-in not configured")
    await asyncio.sleep(.4)
    code=body.code.strip()
    digest=hashlib.sha256(code.encode()).hexdigest()
    allowed=False
    if hmac.compare_digest(digest, os.getenv("NL_PAIR_HASH","")) and time.time()<int(os.getenv("NL_PAIR_UNTIL","0")):
        with closing(db()) as c:
            cur=c.execute("INSERT OR IGNORE INTO nl_state VALUES(?,?)", ("paired:"+digest,store.now()))
            c.commit()
            allowed=cur.rowcount==1
    elif 8<=len(code)<=256:
        allowed=(await filler("POST","check",{"code":code})).get("ok") is True
    if not allowed: raise HTTPException(401,"Invalid or already used. Use your Filler worker token to sign in again.")
    return {"session":store.sign_session(secret,ttl=30*86400)}


@private.get("/workspace")
def workspace():
    with closing(db()) as c:
        saved=[]
        for r in c.execute("SELECT * FROM nl_saved ORDER BY updated DESC"):
            saved.append({"key":r["k"],"status":r["decision"],"date":r["updated"],"job":unseal(r["job"]),
                          "follow_up":follow_up(r["submitted"]) if r["decision"]=="Applied" else None,
                          "has_packet":bool(r["packet"]), "submitted":r["submitted"]})
        previous=[dict(r) for r in c.execute("""SELECT j.title,j.company,j.location,j.url,a.draft,a.status FROM nl_apps a
                                  JOIN nl_jobs j ON j.id=a.job_id ORDER BY a.updated_at DESC LIMIT 50""")]
        return {"saved":saved,"legacy":previous,"answers":nl.ANSWERS,"engine":store.get_state(c,"engine","running"),
                "budget":json.loads(os.getenv("NL_BUDGET_JSON") or "{}")}


@private.get("/profile")
async def read_profile():
    with closing(db()) as c:
        return await current_profile(c)


@private.put("/profile")
async def edit_profile(body: dict):
    with closing(db()) as c:
        p=await current_profile(c)
        for k,val in body.items():
            if k in ("first_name","last_name","email","phone","current_city","current_state","education"):
                p["applicant"][k]=str(val).strip()[:200]
            if k=="professional_summary": p["resume"][k]=str(val).strip()[:2000]
        store.save_private_profile(c,p)
        return {"saved":True}


@private.post("/engine")
def control(body: dict):
    if body.get("action") not in ("running","paused"):
        raise HTTPException(400,"Choose running or paused")
    with closing(db()) as c:
        store.set_state(c,"engine",body["action"])
        if body["action"]=="running": store.set_state(c,CLOCKS["regional"],"0")
    return {"engine":body["action"]}


class Choice(BaseModel):
    key: str=Field(min_length=1,max_length=600)
    job: dict=Field(default_factory=dict)
    status: str=""
    confirmation: str=Field(default="",max_length=500)


def valid_job(b):
    if len(json.dumps(b.job))>60000 or not all(isinstance(b.job.get(k),str) and 0<len(b.job[k].strip())<=300 for k in ("title","company")):
        raise HTTPException(422,"Enter a job title and employer.")
    if b.job.get("url") and not str(b.job["url"]).startswith("https://"):
        raise HTTPException(422,"Use an HTTPS employer link.")


def save(c, b, packet=None):
    valid_job(b)
    if b.status not in ("Maybe","No","Saved","Draft","Applied","Interview","Rejected","Offer","New"):
        raise HTTPException(422,"Unknown decision")
    t=store.now()
    c.execute("BEGIN IMMEDIATE")
    row=c.execute("SELECT * FROM nl_saved WHERE k=?",(b.key,)).fetchone()
    submitted=row["submitted"] if row else None
    receipt=row["receipt"] if row else None
    if b.status=="Applied" and not submitted:
        if not b.confirmation.strip(): raise HTTPException(422,"Enter the employer confirmation first.")
        day,week=[(datetime.now(timezone.utc)-timedelta(days=n)).isoformat() for n in (1,7)]
        if any(c.execute("SELECT count(*) FROM nl_saved WHERE submitted>=?",(since,)).fetchone()[0]>=cap
               for since,cap in ((day,10),(week,50))):
            raise HTTPException(409,"Application limit reached. Review existing applications first.")
        submitted,receipt=t,seal(b.confirmation.strip())
    status=row["decision"] if packet and row and (submitted or row["decision"] in ("Interview","Offer","Rejected")) else b.status
    if submitted and status in ("New","Saved","Draft","Maybe"):status="Applied"
    if row and not submitted:
        old=unseal(row["job"])
        if old.get("draft_subject"):
            b.job.update(external="email draft",draft_subject=old["draft_subject"])
    c.execute("""INSERT INTO nl_saved VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(k) DO UPDATE SET
          decision=excluded.decision,job=excluded.job,packet=coalesce(excluded.packet,nl_saved.packet),
          updated=excluded.updated,submitted=excluded.submitted,receipt=excluded.receipt,prepared=coalesce(excluded.prepared,nl_saved.prepared)""",
          (b.key,status,seal(b.job),seal(packet) if packet else None,t,submitted,receipt,t if packet else None))
    c.commit()
    return {"status":status,"key":b.key}


@private.post("/decision")
def decision(body: Choice):
    with closing(db()) as c:
        return save(c,body)


async def render_private(c,job):
    profile=await current_profile(c)
    fields={k:str(job.get(k) or "")[:300] for k in ("title","company","location")}
    fields["description"]=str(job.get("description") or "")[:16000]
    fields["remote"]=job.get("remote") is True
    packet=await filler("POST","packet",{**fields,"profile":profile})
    if not packet.get("resume") or not packet.get("letter") or packet.get("status")!="draft":
        raise HTTPException(502,"Incomplete Filler response.")
    return packet


async def prepare_selected(c,selection):
    """Prepare private packets once for explicitly selected regional listing IDs."""
    ids=list(dict.fromkeys(i.strip() for i in selection.split(",") if i.strip()))
    if not ids or len(ids)>10 or any(not re.fullmatch(r"[a-z0-9-]{1,100}",i) for i in ids):
        return 0
    snapshot=json.loads(store.get_state(c,"public_feed","{}"))
    rows={j["id"]:j for j in snapshot.get("jobs",[])}
    today=datetime.now(ZoneInfo("America/Indiana/Indianapolis")).date()
    total=0
    for job_id in ids:
        entry=rows.get(job_id)
        if not entry or entry.get("state") not in ("listed","check"):continue
        try:
            checked=datetime.fromisoformat(entry["checked"]).date()
            if not 0<=(today-checked).days<=7:continue
            if any(entry.get(k) and datetime.fromisoformat(entry[k]).date()<today for k in ("deadline","end")):continue
        except (ValueError,TypeError):continue
        marker="prepared_regional:"+job_id
        if store.get_state(c,marker):continue
        job={k:entry[k].strip()[:300] for k in ("title","location")}
        job["company"]=entry["employer"].strip()[:300]
        key="|".join(job[k].lower() for k in ("title","company","location"))[:590]
        if c.execute("SELECT 1 FROM nl_saved WHERE k=?",(key,)).fetchone():continue
        # Keep archived drafts usable without keeping a stale application link or pay estimate.
        job.update(key=key,id=job_id,external="form draft",checked=entry["checked"],
                   description=" ".join(str(entry.get(k) or "") for k in ("terms","requirements"))[:4000])
        packet=await render_private(c,job)
        t=store.now()
        with c:
            # A user action during the network call always takes priority.
            changed=c.execute("""INSERT OR IGNORE INTO nl_saved(k,decision,job,packet,updated,prepared)
                              VALUES(?,?,?,?,?,?)""",(key,"Draft",seal(job),seal(packet),t,t)).rowcount
            if changed:
                c.execute("INSERT OR IGNORE INTO nl_state(key,value) VALUES(?,?)",(marker,t))
                total+=1
    return total


@private.post("/packet")
async def prepare(body: Choice):
    with closing(db()) as c:
        if not body.job:
            row=c.execute("SELECT packet FROM nl_saved WHERE k=?",(body.key,)).fetchone()
            if not row or not row["packet"]: raise HTTPException(404,"Draft not found.")
            return unseal(row["packet"])
        valid_job(body)
        packet=await render_private(c,body.job)
        body.status="Draft"
        save(c,body,packet)
        return packet


class AnswerChoice(BaseModel):
    job: dict
    question: str = Field(min_length=1, max_length=500)


@private.post("/answer")
async def answer_question(body: AnswerChoice):
    # The typed field stays private; do not record it or contact the employer.
    with closing(db()) as c:
        valid_job(body)
        profile = await current_profile(c)
        fields = {k: str(body.job.get(k) or "")[:300] for k in ("title", "company", "location")}
        fields["description"] = str(body.job.get("description") or "")[:16000]
        fields["remote"] = body.job.get("remote") is True
        response = await filler("POST", "answer", {**fields, "profile": profile, "question": body.question})
        if not isinstance(response, dict) or response.get("status") not in ("matched", "unknown", "sensitive"):
            raise HTTPException(502, "Invalid Filler answer.")
        status = response["status"]
        value = response.get("value")
        if status == "matched" and (not isinstance(value, str) or not value.strip() or len(value)>5000):
            raise HTTPException(502, "Invalid Filler answer.")
        return {"status": status, "value": value if status == "matched" else None}
