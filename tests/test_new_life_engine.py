import asyncio, json, os, sys, tempfile, threading, unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

TMP = tempfile.mkdtemp()
os.environ.update(DATABASE_PATH=os.path.join(TMP, "t.db"), NL_OWNER_TOKEN="test-owner-token", NL_DATA_DIR=os.path.join(TMP, "data"),
                  NL_WORKERS="0")
os.environ.pop("OPENAI_API_KEY", None)

import new_life, nl_store as store, nl_scoring as scoring, nl_forms as forms, nl_engine as engine

PROFILE = {
    "APPLICANT": {"first_name": "Test", "last_name": "Person", "email": "t@example.com", "phone": "555-0100", "current_city": "Town",
                  "current_state": "IN", "country": "United States", "drivers_license": "valid", "relocation": "nationwide",
                  "availability": "immediate", "weekends": "available", "overtime": "available", "education": "GED"},
    "RESUME": {"headline": "Maintenance Pro", "professional_summary": "About 16 years of painting and construction.",
               "skills": ["Painting", "Drywall repair"], "excluded_employers": ["Bad Co"],
               "employment_history": [{"employer": "Good Co", "location": "IN", "position": "Lead", "approximate_duration": "2 years",
                                       "responsibilities": ["Painted things."]}]},
    "FIRST_LIVE_TEST": {"employer": "Roche Harbor Resort", "motivation": "Motivated.", "employee_housing_required": True},
}


def fresh():
    c = new_life.conn()
    for t in ("nl_jobs", "nl_apps", "nl_tasks", "nl_private_profile", "nl_state", "nl_heartbeats", "nl_api_usage"):
        c.execute("DELETE FROM " + t)
    c.commit()
    return c


class StoreTests(unittest.TestCase):
    def setUp(self): self.c = fresh()

    def test_profile_is_encrypted_at_rest(self):
        store.save_private_profile(self.c, PROFILE)
        raw = self.c.execute("SELECT blob FROM nl_private_profile").fetchone()[0]
        self.assertNotIn("t@example.com", raw)
        self.assertEqual(store.load_private_profile(self.c)["applicant"]["first_name"], "Test")

    def test_retries_are_bounded_and_recoverable(self):
        tid = store.enqueue(self.c, "score", {}, max_attempts=2)
        for expected in ("queued", "failed"):
            self.c.execute("UPDATE nl_tasks SET run_after='2000-01-01' WHERE id=?", (tid,)); self.c.commit()
            task = store.claim(self.c, "w")
            self.assertEqual(store.fail(self.c, task, "boom"), expected)
        self.assertIsNone(store.claim(self.c, "w"))
        self.assertEqual(store.retry_task(self.c, tid), 1)

    def test_restart_recovery_and_dedupe(self):
        tid = store.enqueue(self.c, "score", {}, dedupe_key="k")
        self.assertIsNone(store.enqueue(self.c, "score", {}, dedupe_key="k"))
        store.claim(self.c, "dead")
        self.assertEqual(store.recover_stale(self.c, older_than=-1), 1)
        self.assertEqual(self.c.execute("SELECT status FROM nl_tasks WHERE id=?", (tid,)).fetchone()[0], "queued")

    def test_session_signature(self):
        self.assertTrue(store.verify_session("s", store.sign_session("s")))
        self.assertFalse(store.verify_session("other", store.sign_session("s")))
        self.assertFalse(store.verify_session("s", store.sign_session("s", ttl=-5)))


class ScoringTests(unittest.TestCase):
    JOB = {"title": "Maintenance", "company": "Resort", "url": "https://x", "housing": True, "salary_max": 28, "salary_period": "hour"}
    FACTS = dict(opening_verified=True, url_verified=True, housing_cost_monthly=0, deposit_usd=0, meals_provided=True,
                 transportation="own", start_date="now", first_paycheck_days=10, eligibility="ok")

    def test_unverified_opening_cannot_reach_application_tiers(self):
        score, _, d = scoring.score_job(self.JOB, {}, {"housing_cost_monthly": 0})
        self.assertLessEqual(score, 74)
        self.assertIn("opening", d["missing"])

    def test_verified_housing_job_is_priority(self):
        job = {**self.JOB, "description": "Paid training and apprenticeship", "employment_type": "full-time"}
        score, _, d = scoring.score_job(job, {"skills": ["maintenance"]}, self.FACTS)
        self.assertGreaterEqual(score, 85); self.assertEqual(d["tier"], "priority_application")

    def test_low_pay_no_housing_rejected(self):
        _, _, d = scoring.score_job({"title": "Clerk", "company": "X", "salary_max": 15, "salary_period": "hour"}, {}, {})
        self.assertEqual(d["tier"], "reject")


class FormTests(unittest.TestCase):
    def setUp(self):
        self.profile = {k.lower(): v for k, v in PROFILE.items()}
        self.job = {"title": "Maintenance", "company": "Roche Harbor Resort"}
        self.answers = forms.build_answers(self.profile, self.job)

    def test_matching(self):
        self.assertEqual(forms.match_field("Email address", self.answers), ("matched", "t@example.com"))
        self.assertEqual(forms.match_field("Why do you want to work here?", self.answers)[1], "Motivated.")
        self.assertEqual(forms.match_field("Do you have a felony conviction?", self.answers)[0], "sensitive")
        self.assertEqual(forms.match_field("Mailing street address", self.answers)[0], "unknown")
        self.assertEqual(forms.match_field("Professional references", self.answers)[0], "unknown")

    def test_resume_is_truthful_and_qc_catches_injection(self):
        text = forms.build_resume_text(self.profile, self.job)
        self.assertIn("Good Co", text); self.assertNotIn("Bad Co", text)
        self.assertEqual(forms.qc_check(self.profile, self.job, text, []), [])
        self.assertTrue(forms.qc_check(self.profile, self.job, text + "\nBoss - Invented Inc, NY (5 years)", []))
        self.assertTrue(forms.qc_check(self.profile, self.job, text + "\nBad Co", []))


class _Form(BaseHTTPRequestHandler):
    def do_GET(self):
        body = (b"<form><label for=a>First name</label><input id=a required>"
                b"<label for=b>Do you have a felony conviction?</label><input id=b required>"
                b"<label for=c>Resume</label><input id=c type=file><button type=submit>Submit</button></form>")
        self.send_response(200); self.send_header("content-type", "text/html"); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.c = fresh(); store.save_private_profile(self.c, PROFILE)
        self.srv = HTTPServer(("127.0.0.1", 0), _Form)
        threading.Thread(target=self.srv.serve_forever, daemon=True).start()
        self.url = "http://127.0.0.1:%d/" % self.srv.server_port

    def tearDown(self): self.srv.shutdown()

    def _job(self, title="Maintenance"):
        self.c.execute("INSERT INTO nl_jobs(title,company,url,source,housing,status,tier,created_at,updated_at) VALUES(?,?,?,?,1,'new','prepare_for_review','n','n')",
                       (title, "Roche Harbor Resort", self.url, "t"))
        self.c.commit()
        return self.c.execute("SELECT MAX(id) FROM nl_jobs").fetchone()[0]

    def test_prepare_populates_flags_sensitive_and_dedupes(self):
        jid = self._job()
        run = lambda: asyncio.run(engine.run_one(self.c, "w"))
        store.enqueue(self.c, "prepare", {"job_id": jid}); run(); run()
        app = self.c.execute("SELECT * FROM nl_apps WHERE job_id=?", (jid,)).fetchone()
        self.assertEqual(app["status"], "needs_info")
        labels = {f["label"]: f for f in json.loads(app["fields"])}
        self.assertEqual(labels["First name"]["value"], "Test")
        self.assertEqual(labels["Do you have a felony conviction?"]["status"], "sensitive")
        self.assertTrue(os.path.exists(app["resume_path"]))
        # Same employer/title/url on a second job record is a duplicate.
        jid2 = self._job()
        store.enqueue(self.c, "prepare", {"job_id": jid2}); run()
        self.assertEqual(self.c.execute("SELECT COUNT(*) FROM nl_apps").fetchone()[0], 1)

    def test_approved_application_submits_with_confirmation(self):
        jid = self._job()
        run = lambda: asyncio.run(engine.run_one(self.c, "w"))
        store.enqueue(self.c, "prepare", {"job_id": jid}); run(); run()
        self.c.execute("UPDATE nl_apps SET status='approved',approved_at='n',owner_answers=?", (json.dumps({"Do you have a felony conviction?": "No"}),))
        self.c.commit(); store.enqueue(self.c, "submit", {"app_id": self.c.execute("SELECT id FROM nl_apps").fetchone()[0]}); run()
        row = self.c.execute("SELECT status,confirmation,submitted_at FROM nl_apps").fetchone()
        self.assertEqual(row["status"], "submitted"); self.assertTrue(row["submitted_at"])

    def test_submit_requires_approval(self):
        jid = self._job()
        self.c.execute("INSERT INTO nl_apps(job_id,status,draft,created_at,updated_at) VALUES(?,'pending_approval','',?,?)", (jid, "n", "n")); self.c.commit()
        app_id = self.c.execute("SELECT id FROM nl_apps").fetchone()[0]
        store.enqueue(self.c, "submit", {"app_id": app_id}, max_attempts=1)
        asyncio.run(engine.run_one(self.c, "w"))
        self.assertEqual(self.c.execute("SELECT status FROM nl_apps").fetchone()[0], "pending_approval")
        self.assertEqual(self.c.execute("SELECT status FROM nl_tasks").fetchone()[0], "failed")


class ApiTests(unittest.TestCase):
    def setUp(self):
        from fastapi.testclient import TestClient
        import nl_routes
        from fastapi import FastAPI
        app = FastAPI(); app.include_router(new_life.router); app.include_router(nl_routes.api); app.include_router(nl_routes.public)
        self.http = TestClient(app, base_url="https://testserver"); self.c = fresh()
        self.h = {"Authorization": "Bearer test-owner-token"}

    def test_requires_authentication(self):
        for path in ("/api/new-life/dashboard", "/api/new-life/profile", "/api/new-life/status", "/api/new-life/applications"):
            self.assertEqual(self.http.get(path).status_code, 401)
        self.assertEqual(self.http.get("/api/new-life/dashboard", headers={"Authorization": "Bearer wrong"}).status_code, 401)
        self.assertEqual(self.http.get("/api/new-life/dashboard", headers=self.h).status_code, 200)

    def test_cookie_login(self):
        self.assertEqual(self.http.post("/new-life/login", json={"token": "nope"}).status_code, 401)
        self.assertEqual(self.http.post("/new-life/login", json={"token": "test-owner-token"}).status_code, 200)
        self.assertEqual(self.http.get("/api/new-life/dashboard").status_code, 200)

    def test_profile_import_never_echoes_data(self):
        r = self.http.put("/api/new-life/private-profile", headers=self.h, json={"content": json.dumps(PROFILE)})
        self.assertEqual(r.status_code, 200); self.assertNotIn("t@example.com", r.text)
        st = self.http.get("/api/new-life/private-profile/status", headers=self.h).json()
        self.assertTrue(st["imported"]); self.assertIn("references", st["missing"])
        self.assertNotIn("t@example.com", json.dumps(st))

    def test_approval_flow(self):
        self.c.execute("INSERT INTO nl_jobs(title,company,url,source,status,created_at,updated_at) VALUES('T','C','u','s','new','n','n')")
        jid = self.c.execute("SELECT MAX(id) FROM nl_jobs").fetchone()[0]
        self.c.execute("INSERT INTO nl_apps(job_id,status,draft,missing,created_at,updated_at) VALUES(?,'pending_approval','',?,'n','n')", (jid, '[{"label":"References"}]')); self.c.commit()
        aid = self.c.execute("SELECT MAX(id) FROM nl_apps").fetchone()[0]
        url = "/api/new-life/applications/%d/approve" % aid
        self.assertEqual(self.http.post(url, headers=self.h, json={}).status_code, 400)
        self.assertEqual(self.http.post(url, headers=self.h, json={"confirm": True}).status_code, 409)
        self.c.execute("UPDATE nl_apps SET missing='[]'"); self.c.commit()
        self.assertEqual(self.http.post(url, headers=self.h, json={"confirm": True}).json()["approved"], True)
        self.assertEqual(self.c.execute("SELECT kind FROM nl_tasks").fetchone()[0], "submit")

    def test_dashboard_reports_only_real_records(self):
        d = self.http.get("/api/new-life/dashboard", headers=self.h).json()
        self.assertEqual((d["opportunities"], d["confirmed_submissions"], d["heartbeats"]), (0, 0, []))

    def test_ui_page_served(self):
        self.assertIn("APPROVE_SUBMISSION", self.http.get("/new-life").text)


if __name__ == "__main__":
    unittest.main()
