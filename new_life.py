"""New Life employment intake, scoring and application-draft API."""
import os, json, sqlite3, httpx, re
from datetime import datetime, timezone
from fastapi import APIRouter, HTTPException, Request, Depends
import nl_store as store
from pydantic import BaseModel, Field

DB=os.getenv("DATABASE_PATH","/data/agent.db")
def owner_secret():
    return os.getenv("NL_OWNER_TOKEN","")

def require_owner(request:Request):
    secret=owner_secret()
    token=request.headers.get("authorization","").removeprefix("Bearer ")
    if not secret or not store.verify_session(secret, token):
        raise HTTPException(401,"Sign in to New Life first.")

router=APIRouter(prefix="/api/new-life",tags=["New Life"],dependencies=[Depends(require_owner)])
def stamp(): return datetime.now(timezone.utc).isoformat()
def conn():
    os.makedirs(os.path.dirname(DB) or ".",exist_ok=True)
    c=sqlite3.connect(DB,timeout=30); c.row_factory=sqlite3.Row
    c.execute("CREATE TABLE IF NOT EXISTS nl_profile(id INTEGER PRIMARY KEY CHECK(id=1),data TEXT NOT NULL,updated_at TEXT NOT NULL)")
    c.execute("""CREATE TABLE IF NOT EXISTS nl_jobs(
      id INTEGER PRIMARY KEY AUTOINCREMENT,external_id TEXT UNIQUE,title TEXT NOT NULL,company TEXT NOT NULL,
      location TEXT DEFAULT '',url TEXT DEFAULT '',source TEXT DEFAULT 'manual',description TEXT DEFAULT '',
      salary_min REAL,salary_max REAL,salary_period TEXT DEFAULT 'year',housing INTEGER DEFAULT 0,
      relocation INTEGER DEFAULT 0,remote INTEGER DEFAULT 0,employment_type TEXT DEFAULT '',
      status TEXT DEFAULT 'new',score REAL DEFAULT 0,reasons TEXT DEFAULT '[]',
      created_at TEXT NOT NULL,updated_at TEXT NOT NULL)""")
    c.execute("""CREATE TABLE IF NOT EXISTS nl_source_runs(source TEXT PRIMARY KEY,last_run TEXT NOT NULL,last_result TEXT,records INTEGER DEFAULT 0,error TEXT)""")
    c.execute("""CREATE TABLE IF NOT EXISTS nl_apps(
      id INTEGER PRIMARY KEY AUTOINCREMENT,job_id INTEGER NOT NULL UNIQUE,status TEXT NOT NULL,
      draft TEXT NOT NULL,approved_at TEXT,created_at TEXT NOT NULL,updated_at TEXT NOT NULL)""")
    if not c.execute("SELECT 1 FROM nl_profile WHERE id=1").fetchone():
      p={"headline":"Experienced field-services and operations professional",
      "summary":"Approximately 16 years of residential and commercial painting experience, including lead-painter responsibilities, high-end residential work, surface preparation, drywall repair, staining, coatings, crew coordination, jobsite sequencing and estimating exposure. Open to paid training and new industries.",
      "skills":["painting","commercial painting","residential painting","lead painter","drywall repair","surface preparation","staining","coatings","crew leadership","jobsite coordination","estimating","customer service","power washing","handyman","quality control","project coordination"],
      "target_roles":["painting estimator","estimating assistant","takeoff assistant","project coordinator","production coordinator","facilities technician","maintenance technician","operations associate","customer support","paid trainee"],
      "location_preference":"United States nationwide; relocation considered","housing_preferred":True,"remote_preferred":True,"minimum_annual_salary_usd":None,"resume_text":"","full_name":"","email":"","phone":"","city":"","state":"","work_history":"","education":"","drivers_license":"","authorized_to_work_us":""}
      c.execute("INSERT INTO nl_profile VALUES(1,?,?)",(json.dumps(p),stamp()))
    c.commit(); store.ensure_schema(c); return c
def profile(c):
    return json.loads(c.execute("SELECT data FROM nl_profile WHERE id=1").fetchone()["data"])
def annual(j):
    v=j.get("salary_max") or j.get("salary_min")
    if v is None:return None
    multiplier={"hour":2080,"hourly":2080,"week":52,"month":12,"year":1}.get((j.get("salary_period") or "unknown").lower())
    return float(v)*multiplier if multiplier is not None else None
def rank(j,p):
    score=35.0; why=["Baseline relevance score"]
    text=(j.get("title","")+" "+j.get("description","")).lower()
    hits=[s for s in p.get("skills",[]) if s.lower() in text]
    if hits: score+=min(30,5+4*len(hits)); why.append("Skill matches: "+", ".join(hits[:6]))
    pay=annual(j); floor=float(p.get("minimum_annual_salary_usd") or 0)
    if pay is not None:
      if pay>=floor: score+=15; why.append("Pay meets target: $"+format(pay,",.0f")+" annualized")
      else: score-=min(15,(floor-pay)/max(floor,1)*20); why.append("Pay below target")
    else: why.append("Pay undisclosed; verify")
    if j.get("housing"): score+=15; why.append("Housing listed")
    if j.get("relocation"): score+=8; why.append("Relocation assistance listed")
    if j.get("remote"): score+=8; why.append("Remote role listed")
    if "full-time" in str(j.get("employment_type") or "").lower() or "full time" in str(j.get("employment_type") or "").lower() or "permanent" in str(j.get("employment_type") or "").lower(): score+=5; why.append("Full-time/permanent")
    if any(x in text for x in ["maintenance","facilities","handyman","property maintenance","unit turn"]): score+=12; why.append("Maintenance/facilities match")
    if any(x in text for x in ["painting estimator","paint estimator","estimating","takeoff"]): score+=12; why.append("Estimating match")
    if any(x in text for x in ["housing provided","free housing","employee housing","staff housing","on-site housing","onsite housing","room and board"]): score+=10; why.append("Housing mentioned in listing")
    if any(x in text for x in ["paid training","will train","training provided","no experience"]): score+=6; why.append("Training offered")
    return round(max(0,min(100,score)),1),why

class JobIn(BaseModel):
    external_id:str|None=None
    title:str=Field(min_length=2,max_length=300)
    company:str=Field(min_length=1,max_length=300)
    location:str=""
    url:str=""
    source:str="manual"
    description:str=""
    salary_min:float|None=None
    salary_max:float|None=None
    salary_period:str="year"
    housing:bool=False
    relocation:bool=False
    remote:bool=False
    employment_type:str=""

class ProfileIn(BaseModel):
    headline:str|None=None
    summary:str|None=None
    skills:list[str]|None=None
    target_roles:list[str]|None=None
    location_preference:str|None=None
    housing_preferred:bool|None=None
    remote_preferred:bool|None=None
    minimum_annual_salary_usd:float|None=None
    resume_text:str|None=None
    authorized_to_work_us:str|None=None
    drivers_license:str|None=None
    education:str|None=None
    work_history:str|None=None
    state:str|None=None
    city:str|None=None
    phone:str|None=None
    email:str|None=None
    full_name:str|None=None


ANSWERS=[
 {"question":"Tell us about yourself","answer":"I have approximately 16 years of residential and commercial painting experience, including lead-painter responsibilities and high-end residential work. My experience includes surface preparation, drywall repair, staining, coatings, power washing, handyman work, quality control, crew coordination, jobsite sequencing, and estimating exposure. I am dependable, detail-oriented, comfortable working with customers and crews, and open to paid training and applying my field-services and operations experience in a new industry."},
 {"question":"Why do you want this job?","answer":"I am looking for a stable opportunity where I can use my field-services, operations, and customer-service experience while continuing to learn and grow. I am especially interested in roles involving coordination, maintenance, estimating, production, or hands-on problem solving, and I welcome paid training."},
 {"question":"Why are you a good fit for this role?","answer":"I bring approximately 16 years of hands-on experience, lead-painter responsibility, strong attention to quality, and experience coordinating people, materials, and jobsite sequencing. I understand preparation, repair, coatings, estimating exposure, customer expectations, and what it takes to finish work correctly and on schedule."},
 {"question":"Describe a challenge you solved at work","answer":"On painting and repair jobs, unexpected surface damage or preparation problems can threaten the schedule and final quality. I assess the issue, explain the options, resequence the work, coordinate the crew and materials, and make sure repairs and preparation are completed correctly before coatings are applied. That approach protects quality while keeping the job moving."},
 {"question":"What is your greatest strength?","answer":"My greatest strength is combining hands-on skill with jobsite coordination. I notice preparation and quality issues early, organize the sequence of work, communicate clearly, and follow through until the finished result meets a high standard."},
 {"question":"What is an area you are working to improve?","answer":"I am working to expand my estimating, project-coordination, and computer-based skills so I can move into broader operations, facilities, maintenance, or estimating roles. I learn quickly through hands-on training and real work."},
 {"question":"Why are you looking for a new role?","answer":"I am looking for a more stable long-term opportunity with room to grow. I want to use my experience in field services and operations in a role that offers consistent work, training, and a future."},
 {"question":"What are your salary expectations?","answer":"I am flexible and open to discussing compensation based on the responsibilities, schedule, housing or relocation support, training, and long-term growth opportunity offered with the role."},
 {"question":"When can you start?","answer":"I can start as soon as possible, subject to completing any required hiring steps and arranging travel or relocation if needed."},
 {"question":"Anything else we should know?","answer":"I am open to relocation nationwide and to paid training in a new industry. Employer-provided housing, relocation assistance, and long-term career growth are strong positives for me. I bring a strong work ethic, hands-on problem-solving ability, and experience coordinating crews and jobsites."},
]

@router.get("/answers")
def get_answers():
    return {"answers":ANSWERS,"count":len(ANSWERS)}

@router.get("/status")
def status():
    c=conn()
    try:
      jobs=c.execute("SELECT COUNT(*) FROM nl_jobs").fetchone()[0]
      apps={r["status"]:r["n"] for r in c.execute("SELECT status,COUNT(*) n FROM nl_apps GROUP BY status")}
      return {"division":"New Life Employment Acquisition","ready":True,"opportunities":jobs,"applications":apps,
      "job_ingestion":"Regional scout and separate Jobicy and Remotive feeds. Use /new-life for ranked matches.",
      "safety":"Application drafts require owner review; no automatic submission"}
    finally:c.close()

@router.get("/profile")
def get_profile():
    c=conn()
    try:return profile(c)
    finally:c.close()

@router.put("/profile")
def put_profile(data:ProfileIn):
    c=conn()
    try:
      p=profile(c); p.update(data.model_dump(exclude_none=True))
      c.execute("UPDATE nl_profile SET data=?,updated_at=? WHERE id=1",(json.dumps(p),stamp()));c.commit()
      return {"saved":True,"profile":p}
    finally:c.close()

@router.post("/opportunities")
def add_job(data:JobIn):
    j=data.model_dump(); c=conn()
    try:
      score,reasons=rank(j,profile(c)); t=stamp()
      c.execute("""INSERT INTO nl_jobs(external_id,title,company,location,url,source,description,salary_min,salary_max,salary_period,housing,relocation,remote,employment_type,status,score,reasons,created_at,updated_at)
      VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'new',?,?,?,?)
      ON CONFLICT(external_id) DO UPDATE SET title=excluded.title,company=excluded.company,location=excluded.location,url=excluded.url,source=excluded.source,description=excluded.description,salary_min=excluded.salary_min,salary_max=excluded.salary_max,salary_period=excluded.salary_period,housing=excluded.housing,relocation=excluded.relocation,remote=excluded.remote,employment_type=excluded.employment_type,score=excluded.score,reasons=excluded.reasons,updated_at=excluded.updated_at""",
      (j["external_id"],j["title"],j["company"],j["location"],j["url"],j["source"],j["description"],j["salary_min"],j["salary_max"],j["salary_period"],int(j["housing"]),int(j["relocation"]),int(j["remote"]),j["employment_type"],score,json.dumps(reasons),t,t))
      c.commit()
      row=c.execute("SELECT * FROM nl_jobs WHERE external_id IS ?",(j["external_id"],)).fetchone() if j["external_id"] else c.execute("SELECT * FROM nl_jobs WHERE id=last_insert_rowid()").fetchone()
      return {"saved":True,"opportunity":dict(row)}
    finally:c.close()

@router.get("/opportunities")
def jobs(limit:int=50,status_filter:str|None=None):
    c=conn()
    try:
      sql="SELECT * FROM nl_jobs"; args=[]
      if status_filter: sql+=" WHERE status=?";args.append(status_filter)
      sql+=" ORDER BY score DESC,updated_at DESC LIMIT ?";args.append(max(1,min(200,limit)))
      rows=[dict(x) for x in c.execute(sql,args)]
      for x in rows:x["reasons"]=json.loads(x["reasons"])
      return {"count":len(rows),"opportunities":rows}
    finally:c.close()

@router.post("/opportunities/{job_id}/draft")
def make_draft(job_id:int):
    c=conn()
    try:
      j=c.execute("SELECT * FROM nl_jobs WHERE id=?",(job_id,)).fetchone()
      if not j:raise HTTPException(404,"Opportunity not found")
      p=profile(c)
      draft=("APPLICATION DRAFT — REVIEW BEFORE USE\n\nRole: "+j["title"]+"\nEmployer: "+j["company"]+
      "\n\nDear Hiring Team,\n\nI am interested in the "+j["title"]+" position with "+j["company"]+
      ". "+p.get("summary","")+"\n\nRelevant capabilities include: "+", ".join(p.get("skills",[])[:12])+
      ". I would welcome the opportunity to discuss how my experience and willingness to learn could contribute to your team."+
      "\n\nSincerely,\n[Applicant name and contact details]\n\nREVIEW REQUIRED: Verify every statement, contact detail, qualification, work authorization and employer requirement.")
      t=stamp()
      c.execute("""INSERT INTO nl_apps(job_id,status,draft,created_at,updated_at) VALUES(?,'pending_approval',?,?,?)
      ON CONFLICT(job_id) DO UPDATE SET status='pending_approval',draft=excluded.draft,updated_at=excluded.updated_at""",(job_id,draft,t,t))
      c.execute("UPDATE nl_jobs SET status='application_draft',updated_at=? WHERE id=?",(t,job_id));c.commit()
      a=c.execute("SELECT * FROM nl_apps WHERE job_id=?",(job_id,)).fetchone()
      return {"created":True,"application":dict(a),"notice":"Draft only; not submitted."}
    finally:c.close()

@router.get("/applications")
def applications():
    c=conn()
    try:
      rows=c.execute("SELECT a.*,j.title,j.company,j.url FROM nl_apps a JOIN nl_jobs j ON j.id=a.job_id ORDER BY a.updated_at DESC").fetchall()
      return {"count":len(rows),"applications":[dict(x) for x in rows]}
    finally:c.close()

@router.post("/applications/{application_id}/approve")
def approve(application_id:int):
    c=conn()
    try:
      a=c.execute("SELECT * FROM nl_apps WHERE id=?",(application_id,)).fetchone()
      if not a:raise HTTPException(404,"Application draft not found")
      if a["status"]!="pending_approval":raise HTTPException(409,"Only pending drafts can be approved")
      t=stamp();c.execute("UPDATE nl_apps SET status='approved',approved_at=?,updated_at=? WHERE id=?",(t,t,application_id));c.commit()
      return {"approved":True,"notice":"Approval recorded only. This does not submit the application."}
    finally:c.close()


# --- Scheduled public job-feed discovery ---
# Jobicy: public USA remote feed, max one sync/hour per provider guidance.
# Remotive: public remote feed, conservative six-hour refresh and mandatory attribution.
def _salary_number(value):
    if value is None: return None
    match=re.search(r"(\d[\d,]*(?:\.\d+)?)",str(value))
    return float(match.group(1).replace(",","")) if match else None

def _jobicy_record(item):
    title=item.get("jobTitle") or item.get("title") or ""
    company=item.get("companyName") or item.get("company") or "Employer not listed"
    desc=item.get("jobDescription") or item.get("description") or ""
    return {
      "external_id":"jobicy:"+str(item.get("id") or item.get("url") or title+company),
      "title":title,"company":company,"location":", ".join(str(x) for x in item.get("jobGeo",[])) if isinstance(item.get("jobGeo"),list) else str(item.get("jobGeo") or "USA / remote"),
      "url":item.get("url") or "https://jobicy.com","source":"Jobicy",
      "description":re.sub("<[^>]+>"," ",str(desc))[:12000],
      "salary_min":_salary_number(item.get("annualSalaryMin") or item.get("salaryMin")),
      "salary_max":_salary_number(item.get("annualSalaryMax") or item.get("salaryMax")),
      "salary_period":"year","housing":any(x in str(desc).lower() for x in ["employee housing","staff housing","housing provided","accommodation provided","company housing","on-site housing"]),"relocation":any(x in str(desc).lower() for x in ["relocation assistance","relocation package","relocation support","relocation provided"]),"remote":True,
      "employment_type":", ".join(str(x) for x in item.get("jobType",[])) if isinstance(item.get("jobType"),list) else str(item.get("jobType") or "remote")
    }

def _remotive_record(item):
    title=item.get("title") or ""
    company=item.get("company_name") or "Employer not listed"
    desc=item.get("description") or ""
    salary=item.get("salary") or ""
    nums=re.findall(r"\d[\d,]*(?:\.\d+)?",str(salary))
    values=[float(x.replace(",","")) for x in nums]
    if re.search(r"\d\s*[kK]\b|[€£]|\b(?:GBP|EUR|CAD)\b",str(salary)): values=[]
    return {
      "external_id":"remotive:"+str(item.get("id") or item.get("url") or title+company),
      "title":title,"company":company,
      "location":str(item.get("candidate_required_location") or "Remote; USA eligibility unverified"),
      "url":item.get("url") or "https://remotive.com","source":"Remotive",
      "description":re.sub("<[^>]+>"," ",str(desc))[:12000],
      "salary_min":min(values) if values else None,"salary_max":max(values) if values else None,
      "salary_period":"hour" if any(x in str(salary).lower() for x in ["per hour","hourly","/hour","/hr"]) else "week" if any(x in str(salary).lower() for x in ["per week","weekly","/week"]) else "month" if any(x in str(salary).lower() for x in ["per month","monthly","/month"]) else "year" if any(x in str(salary).lower() for x in ["per year","annually","annual salary","yearly","/year"]) else "unknown","housing":any(x in str(desc).lower() for x in ["employee housing","staff housing","housing provided","accommodation provided","company housing","on-site housing"]),"relocation":any(x in str(desc).lower() for x in ["relocation assistance","relocation package","relocation support","relocation provided"]),"remote":any(x in str(item.get("candidate_required_location") or "").lower() for x in ["usa","united states","north america","worldwide","anywhere","global"]),
      "employment_type":str(item.get("job_type") or "remote")
    }

def _source_due(c, source, hours):
    row=c.execute("SELECT last_run,last_result FROM nl_source_runs WHERE source=?",(source,)).fetchone()
    if not row:return True
    try:
      last=datetime.fromisoformat(row["last_run"])
      retry_hours=0.25 if row["last_result"]=="error" else hours
      return (datetime.now(timezone.utc)-last).total_seconds() >= retry_hours*3600
    except Exception:return True

def _source_record(c, source, result, count, error=None):
    c.execute("""INSERT INTO nl_source_runs(source,last_run,last_result,records,error)
      VALUES(?,?,?,?,?) ON CONFLICT(source) DO UPDATE SET last_run=excluded.last_run,
      last_result=excluded.last_result,records=excluded.records,error=excluded.error""",
      (source,stamp(),result,count,error))
    c.commit()

async def discover_public_jobs(force=False):
    c=conn()
    c.execute("""CREATE TABLE IF NOT EXISTS nl_source_runs(
      source TEXT PRIMARY KEY,last_run TEXT NOT NULL,last_result TEXT,records INTEGER DEFAULT 0,error TEXT)""")
    c.commit()
    if store.get_state(c,"engine","running")=="paused":
        c.close()
        return {"inserted_or_updated":0,"sources":{},"paused":True}
    p=profile(c)
    summary={"inserted_or_updated":0,"sources":{}}
    async with httpx.AsyncClient(timeout=25,headers={"User-Agent":"NewLifeEmploymentScout/1.0"}) as client:
      # Jobicy allows public API access without a key; retain the original listing URL/source.
      if force or _source_due(c,"jobicy",1):
        try:
          resp=await client.get("https://jobicy.com/api/jobs",params={"count":100,"geo":"usa"})
          resp.raise_for_status()
          items=resp.json().get("jobs",[])
          n=0
          for item in items:
            j=_jobicy_record(item)
            if len(j["title"])<2:continue
            score,reasons=rank(j,p); t=stamp()
            c.execute("""INSERT INTO nl_jobs(external_id,title,company,location,url,source,description,salary_min,salary_max,salary_period,housing,relocation,remote,employment_type,status,score,reasons,created_at,updated_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'new',?,?,?,?)
            ON CONFLICT(external_id) DO UPDATE SET title=excluded.title,company=excluded.company,
            location=excluded.location,url=excluded.url,description=excluded.description,
            salary_min=excluded.salary_min,salary_max=excluded.salary_max,salary_period=excluded.salary_period,housing=excluded.housing,relocation=excluded.relocation,remote=excluded.remote,employment_type=excluded.employment_type,score=excluded.score,
            reasons=excluded.reasons,updated_at=excluded.updated_at""",
            (j["external_id"],j["title"],j["company"],j["location"],j["url"],j["source"],j["description"],
             j["salary_min"],j["salary_max"],j["salary_period"],int(j["housing"]),int(j["relocation"]),int(j["remote"]),j["employment_type"],score,json.dumps(reasons),t,t))
            n+=1
          _source_record(c,"jobicy","ok",n); summary["sources"]["jobicy"]={"status":"ok","records":n}
          summary["inserted_or_updated"]+=n
        except Exception as exc:
          _source_record(c,"jobicy","error",0,str(exc)[:300]); summary["sources"]["jobicy"]={"status":"error","error":str(exc)[:200]}
      else: summary["sources"]["jobicy"]={"status":"skipped","reason":"hourly rate limit"}

      # Remotive recommends no more than four API pulls/day. Keep a six-hour interval.
      if force or _source_due(c,"remotive",6):
        try:
          resp=await client.get("https://remotive.com/api/remote-jobs",params={"limit":100})
          resp.raise_for_status()
          items=resp.json().get("jobs",[])
          n=0
          for item in items:
            j=_remotive_record(item)
            if len(j["title"])<2 or not j["remote"]:continue
            score,reasons=rank(j,p); t=stamp()
            c.execute("""INSERT INTO nl_jobs(external_id,title,company,location,url,source,description,salary_min,salary_max,salary_period,housing,relocation,remote,employment_type,status,score,reasons,created_at,updated_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,'new',?,?,?,?)
            ON CONFLICT(external_id) DO UPDATE SET title=excluded.title,company=excluded.company,
            location=excluded.location,url=excluded.url,description=excluded.description,
            salary_min=excluded.salary_min,salary_max=excluded.salary_max,salary_period=excluded.salary_period,housing=excluded.housing,relocation=excluded.relocation,remote=excluded.remote,employment_type=excluded.employment_type,score=excluded.score,
            reasons=excluded.reasons,updated_at=excluded.updated_at""",
            (j["external_id"],j["title"],j["company"],j["location"],j["url"],j["source"],j["description"],
             j["salary_min"],j["salary_max"],j["salary_period"],int(j["housing"]),int(j["relocation"]),int(j["remote"]),j["employment_type"],score,json.dumps(reasons),t,t))
            n+=1
          _source_record(c,"remotive","ok",n); summary["sources"]["remotive"]={"status":"ok","records":n}
          summary["inserted_or_updated"]+=n
        except Exception as exc:
          _source_record(c,"remotive","error",0,str(exc)[:300]); summary["sources"]["remotive"]={"status":"error","error":str(exc)[:200]}
      else: summary["sources"]["remotive"]={"status":"skipped","reason":"six-hour refresh interval"}
    c.close()
    return summary

@router.post("/scan")
async def scan_jobs():
    """Run due public job-feed scans. provider polling windows are always enforced."""
    return await discover_public_jobs(force=False)

@router.get("/sources")
def source_status():
    c=conn()
    try:
      c.execute("""CREATE TABLE IF NOT EXISTS nl_source_runs(
        source TEXT PRIMARY KEY,last_run TEXT NOT NULL,last_result TEXT,records INTEGER DEFAULT 0,error TEXT)""")
      rows=[dict(r) for r in c.execute("SELECT * FROM nl_source_runs ORDER BY source")]
      return {"sources":rows,"available_connectors":["Regional scout","Jobicy public USA remote jobs","Remotive public remote jobs"],
              "limits":{"jobicy":"No more than one sync per hour; source attribution/link preserved","remotive":"At most four API pulls per day; source attribution/link preserved"},
              "not_connected":["USAJOBS (requires free API key and registered email)","Adzuna (requires app ID and API key)"]}
    finally:c.close()
