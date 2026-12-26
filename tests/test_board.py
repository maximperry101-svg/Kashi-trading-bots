import asyncio
import hashlib
import json
import os
import tempfile
import time
import unittest
from unittest.mock import patch, AsyncMock
from fastapi.testclient import TestClient
import new_life as nl
import nl_board as b
import nl_store as store
from main import app

JOB={"id":"sample","employer":"Lodge","title":"Crew","location":"A, UT","url":"https://example.org/job",
     "state":"listed","checked":"2026-12-24","region":"RM","pay":[20,22],"housing":"Bunkhouse","email":"never"}
FEED={"version":1,"regions":["RM"],"as_of":"2026-12-24T22:23:54Z","jobs":[JOB]}

class Board(unittest.TestCase):
    def setUp(self):
        d=tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        env=patch.dict(os.environ,NL_OWNER_TOKEN="session-test",NL_ENCRYPTION_KEY="storage-test",
                      NL_PAIR_HASH=hashlib.sha256(b"single-use").hexdigest(),NL_PAIR_UNTIL=str(int(time.time())+60))
        env.start();self.addCleanup(env.stop)
        path=patch.object(nl,"DB",d.name+"/new.db");path.start();self.addCleanup(path.stop)
        self.client=TestClient(app)
        self.auth={"Authorization":"Bearer "+store.sign_session(nl.owner_secret())}
        self.c=b.db(); self.addCleanup(self.c.close)
    def test_import_and_closed(self):
        b.ingest(self.c,FEED)
        b.ingest(self.c,FEED)
        row=self.c.execute("SELECT * FROM nl_jobs").fetchall()
        self.assertEqual(len(row),1)
        self.assertEqual(row[0]["salary_period"],"hour")
        self.assertNotIn("never",json.dumps(b.board()))
        with self.assertRaises(ValueError): b.ingest(self.c,{**FEED,"jobs":[JOB,JOB]})
        self.assertEqual(len(b.board()["regional"]["jobs"]),1)
        b.ingest(self.c,{**FEED,"jobs":[]})
        self.assertEqual(self.c.execute("SELECT status FROM nl_jobs").fetchone()[0],"expired")
    def test_pair_once(self):
        for path in ("applications","profile","opportunities","owner/workspace","owner/profile"):
            self.assertEqual(self.client.get("/api/new-life/"+path).status_code,401)
        for code in (200,401):
            r=self.client.post("/api/new-life/login",json={"code":"single-use"})
            self.assertEqual(r.status_code,code)
            if code==200:self.assertTrue(store.verify_session(nl.owner_secret(),r.json()["session"]))
    def test_draft_tracker(self):
        p={"applicant":{"first_name":"PrivatePerson"},"resume":{"skills":["Painting"]}}
        store.save_private_profile(self.c,p)
        job={"key":"1","job":{"title":"Crew","company":"Camp","url":"https://example.org"}}
        prefix="/api/new-life/owner/"
        with patch.object(b,"filler",AsyncMock(return_value={"resume":"PrivatePerson","letter":"Hi","status":"draft"})):
            r=self.client.post(prefix+"packet",json=job,headers=self.auth)
            self.assertEqual(r.json()["status"],"draft")
        self.assertNotIn("PrivatePerson",self.c.execute("SELECT packet FROM nl_saved").fetchone()[0])
        self.assertNotIn("PrivatePerson",self.client.get("/api/new-life/board").text)
        self.assertEqual(self.client.post(prefix+"decision",headers=self.auth,json={**job,"status":"Applied"}).status_code,422)
        self.assertEqual(self.client.post(prefix+"decision",headers=self.auth,json={**job,"status":"Maybe"}).status_code,200)
        self.assertEqual(self.client.get(prefix+"workspace",headers=self.auth).json()["saved"][0]["status"],"Maybe")
        self.assertEqual(self.client.post(prefix+"packet",headers=self.auth,json={"key":"1"}).json()["resume"],"PrivatePerson")
    def test_stalled_feed_retained(self):
        b.ingest(self.c,FEED)
        with patch.object(b,"fetch_feed",AsyncMock(side_effect=ValueError())),patch.object(b,"check_filler",AsyncMock()):
            asyncio.run(b.sync_once())
        self.assertTrue(b.board()["regional"]["jobs"])
        self.assertEqual(self.c.execute("SELECT status FROM nl_tasks WHERE kind='regional'").fetchone()[0],"queued")
    def test_partial_sync_and_independent_finance_updates(self):
        scout={**FEED,"as_of":"2026-12-25T04:00:00Z","jobs":[{**JOB,"id":"second"}]}
        review={**FEED,"as_of":"2026-12-25T05:00:00Z","regions":[],"jobs":[{**JOB,"state":"closed"}]}
        self.assertEqual(2,b.merge_updates(self.c,{"openings":FEED,"scout":scout,"review":review}))
        b.merge_updates(self.c,{"openings":FEED})
        d=b.board()["regional"]
        self.assertEqual(d["as_of"],scout["as_of"])
        self.assertEqual(d["regions"],scout["regions"])
        self.assertEqual({j["id"]:j["state"] for j in d["jobs"]},{"second":"listed","sample":"closed"})
        next_run={**scout,"as_of":"2026-12-25T06:00:00Z","jobs":[]}
        self.assertEqual(2,b.merge_updates(self.c,{"scout":next_run}))
        self.assertEqual(b.board()["regional"]["as_of"],next_run["as_of"])
    def test_delta_replay(self):
        new={**FEED,"as_of":"2026-12-25T04:00:00Z","jobs":[{**JOB,"pay":[24,24]}]}
        b.merge_updates(self.c,{"scout":new})
        b.merge_updates(self.c,{"scout":FEED})
        self.assertEqual(b.board()["regional"]["jobs"][0]["pay"],[24,24])
    def test_one_bad_file(self):
        d={"openings":FEED,"scout":ValueError(),"review":ValueError()}
        with patch.object(b,"fetch_feed",AsyncMock(return_value=d)),patch.object(b,"check_filler",AsyncMock()):
            asyncio.run(b.sync_once())
        self.assertEqual(len(b.board()["regional"]["jobs"]),1)
        self.assertEqual(self.c.execute("SELECT status FROM nl_tasks WHERE kind='regional'").fetchone()[0],"queued")
    def test_resume_refetches_before_cadence(self):
        store.set_state(self.c,b.CLOCKS["regional"],str(time.time()))
        path="/api/new-life/owner/engine"
        with patch.object(b,"fetch_feed",AsyncMock(return_value={"openings":FEED})) as fetch,patch.object(b,"check_filler",AsyncMock()):
            self.client.post(path,json={"action":"paused"},headers=self.auth)
            asyncio.run(b.sync_once())
            self.assertEqual(fetch.await_count,0)
            self.client.post(path,json={"action":"running"},headers=self.auth)
            asyncio.run(b.sync_once())
            asyncio.run(b.sync_once())
            self.assertEqual(fetch.await_count,1)
    def test_private_tracking_does_not_leak_or_reset(self):
        receipt={"company":"Example Hotel","location":"Town, OH","title":"Stocker","at":"2025-07-05T13:45:00Z","status":"Applied","receipt":"Private email"}
        draft={**receipt,"title":"Guide","status":"Draft","subject":"Guide application"}
        data=json.dumps([receipt,draft])
        self.assertEqual(b.import_tracking(self.c,data),2)
        self.assertEqual(b.import_tracking(self.c,data),0)
        self.assertNotIn("Example Hotel",json.dumps(b.board()))
        self.assertNotIn("Private email",str(self.c.execute("SELECT receipt FROM nl_saved").fetchall()))
        records={r["status"]:r for r in b.workspace()["saved"]}
        self.assertEqual(records["Applied"]["follow_up"],"2025-07-09")
        self.assertIsNone(records["Draft"]["submitted"])
        self.assertEqual(records["Draft"]["job"]["draft_subject"],"Guide application")
        b.save(self.c,b.Choice(job=receipt,key=records["Applied"]["key"],status="Maybe"))
        self.assertEqual(b.workspace()["saved"][0]["status"],"Applied")
        self.assertEqual(b.import_tracking(self.c,json.dumps([receipt])),0)
    def test_bad_import_rolls_back(self):
        d={"title":"Crew","company":"Example","location":"City","at":"2025-05-01T12:23:32Z","status":"Applied","receipt":"Received"}
        with self.assertRaises(ValueError):
            b.import_tracking(self.c,json.dumps([d,{**d,"title":"Crew 2","receipt":""}]))
        self.assertFalse(b.workspace()["saved"])

    def test_prepare_selected_is_private_and_idempotent(self):
        from datetime import datetime
        day=datetime.now(b.ZoneInfo("America/Indiana/Indianapolis")).date().isoformat()
        b.ingest(self.c,{**FEED,"jobs":[{**JOB,"checked":day}]})
        store.save_private_profile(self.c,{"applicant":{"first_name":"Demo"},"resume":{"skills":["Painting"]}})
        draft={"status":"draft","resume":"Private resume","letter":"Private letter"}
        with patch.object(b,"filler",AsyncMock(return_value=draft)) as render:
            self.assertEqual(asyncio.run(b.prepare_selected(self.c,"missing")),0)
            self.assertEqual(asyncio.run(b.prepare_selected(self.c,"sample,sample")),1)
            self.assertEqual(asyncio.run(b.prepare_selected(self.c,"sample")),0)
            self.assertEqual(render.await_count,1)
        row=b.workspace()["saved"][0]
        self.assertIsNone(row["submitted"])
        self.assertTrue(row["has_packet"])
        self.assertEqual(row["status"],"Draft")
        self.assertEqual(row["key"],"crew|lodge|a, ut")
        self.assertNotIn("Private resume",json.dumps(b.board()))
        self.assertNotIn("Private resume",self.c.execute("SELECT packet FROM nl_saved").fetchone()[0])
        self.assertEqual(asyncio.run(b.prepare(b.Choice(key=row["key"]))),draft)

    def test_private_batch_skips_expired_and_adheres_to_user_choices(self):
        day=b.datetime.now(b.ZoneInfo("America/Indiana/Indianapolis")).date()
        recent={**JOB,"checked":str(day)}
        b.ingest(self.c,{**FEED,"jobs":[recent,{**recent,"state":"closed","id":"closed","title":"Other"},
                     {**recent,"id":"old","title":"Old","checked":str(day-b.timedelta(days=8))},
                     {**recent,"id":"past","title":"Past","deadline":str(day-b.timedelta(days=1))}]})
        b.save(self.c,b.Choice(key="crew|lodge|a, ut",job={"title":"Crew","company":"Lodge"},status="No"))
        with patch.object(b,"filler",AsyncMock()) as render:
            self.assertEqual(asyncio.run(b.prepare_selected(self.c,"past,sample,closed,old")),0)
            render.assert_not_called()
            self.assertEqual(b.workspace()["saved"][0]["status"],"No")

    def test_private_question_helper_does_not_store_or_leak_answers(self):
        p={'applicant':{'first_name':'PrivateExample'},'resume':{'skills':['Painting']}}
        store.save_private_profile(self.c,p)
        path='/api/new-life/owner/answer'
        body={'job':{'title':'Painter','company':'Example'},'question':'First name'}
        self.assertEqual(self.client.post(path,json=body).status_code,401)
        with patch.object(b,'filler',AsyncMock(return_value={'status':'matched','value':'PrivateExample'})) as call:
            r=self.client.post(path,headers=self.auth,json=body)
            self.assertEqual(r.json(),{'status':'matched','value':'PrivateExample'})
            self.assertEqual(call.await_args.args[:2],('POST','answer'))
            self.assertEqual(call.await_args.args[2]['profile'],p)
        with patch.object(b,'filler',AsyncMock(return_value={'status':'sensitive','value':'must not expose'})):
            self.assertEqual(self.client.post(path,headers=self.auth,json=body).json(),{'status':'sensitive','value':None})
        self.assertEqual(self.c.execute('SELECT count(*) FROM nl_saved').fetchone()[0],0)
        self.assertNotIn('PrivateExample',self.client.get('/api/new-life/board').text)
