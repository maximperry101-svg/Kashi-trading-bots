from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import control_plane
import office


@pytest.fixture
def owner_client(tmp_path, monkeypatch):
    database = str(tmp_path / "coordination.db")
    monkeypatch.setattr(control_plane, "DB", database)
    monkeypatch.setenv("DATABASE_PATH", database)
    monkeypatch.setenv("OWNER_CONTROL_PASSWORD", "test-owner-password")
    app = FastAPI()
    app.include_router(control_plane.router)
    app.include_router(office.router)
    with TestClient(app) as client:
        login = client.post("/api/owner/login", json={"password": "test-owner-password"})
        assert login.status_code == 200
        client.headers.update({"Authorization": "Bearer " + login.json()["token"]})
        yield client


def test_shared_task_can_be_claimed_completed_and_seen_by_other_roles(owner_client):
    created = owner_client.post("/api/office/tasks", json={
        "title": "Check a customer problem",
        "description": "Summarize public evidence and list what remains unverified.",
        "assigned_to": "market-scout",
    })
    assert created.status_code == 200
    task_id = created.json()["task_id"]

    claimed = owner_client.post(
        f"/api/office/tasks/{task_id}/claim", json={"agent_id": "market-scout"}
    )
    assert claimed.status_code == 200
    assert claimed.json()["status"] == "claimed"
    duplicate_claim = owner_client.post(
        f"/api/office/tasks/{task_id}/claim", json={"agent_id": "supervisor"}
    )
    assert duplicate_claim.status_code == 409

    wrong_role = owner_client.post(
        f"/api/office/tasks/{task_id}/complete",
        json={"agent_id": "supervisor", "result": "not permitted"},
    )
    assert wrong_role.status_code == 409

    completed = owner_client.post(
        f"/api/office/tasks/{task_id}/complete",
        json={"agent_id": "market-scout", "result": "No verified demand yet; test one buyer."},
    )
    assert completed.status_code == 200
    assert completed.json()["status"] == "completed"

    board = owner_client.get("/api/office/coordination").json()
    assert board["tasks"][0]["result"] == "No verified demand yet; test one buyer."
    assert board["agent_roles"][0]["standalone_agent_connected"] is False
    assert board["task_execution_enabled"] is False


def test_provider_task_run_requires_explicit_owner_switch_and_credentials(
    owner_client, monkeypatch
):
    monkeypatch.setattr(office, "PROVIDER_MODE", "both")
    monkeypatch.setenv("OPENAI_API_KEY", "local-test-credential")
    task = owner_client.post("/api/office/tasks", json={
        "title": "Analyze evidence", "description": "Return one evidence-based finding."
    }).json()

    stopped = owner_client.post(
        f"/api/office/tasks/{task['task_id']}/run",
        json={"agent_id": "market-scout", "provider": "openai"},
    )
    assert stopped.status_code == 423

    owner_client.put("/api/office/coordination/execution", json={"enabled": True})
    monkeypatch.delenv("OPENAI_API_KEY")
    missing_key = owner_client.post(
        f"/api/office/tasks/{task['task_id']}/run",
        json={"agent_id": "market-scout", "provider": "openai"},
    )
    assert missing_key.status_code == 503
    status = owner_client.get("/api/office/coordination")
    assert status.json()["providers"]["openai"]["connection"] == "credentials_missing"
    assert "local-test-credential" not in status.text
    assert "api_key" not in status.text


def test_provider_run_claims_completes_and_shares_prior_result(owner_client, monkeypatch):
    prompts = []

    class FakeResponses:
        async def create(self, **kwargs):
            prompts.append(kwargs["input"])
            return SimpleNamespace(output_text=f"Verified result {len(prompts)}")

    class FakeClient:
        def __init__(self, **kwargs):
            assert kwargs["timeout"] == 35
            self.responses = FakeResponses()

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

    monkeypatch.setattr(office, "AsyncOpenAI", FakeClient)
    monkeypatch.setattr(office, "PROVIDER_MODE", "both")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-test-credential")
    monkeypatch.setenv("XAI_API_KEY", "xai-test-credential")
    owner_client.put("/api/office/coordination/execution", json={"enabled": True})

    for role, provider in (("market-scout", "grok"), ("supervisor", "openai")):
        task = owner_client.post("/api/office/tasks", json={
            "title": f"Task {role}", "description": "Return a concise result."
        }).json()
        response = owner_client.post(
            f"/api/office/tasks/{task['task_id']}/run",
            json={"agent_id": role, "provider": provider},
        )
        assert response.status_code == 200
        assert response.json()["status"] == "completed"
        assert response.json()["result_provider"] == provider

    assert len(prompts) == 2
    assert "Verified result 1" in prompts[1]
    board = owner_client.get("/api/office/coordination").json()
    assert board["providers"]["grok"]["connection"] == "configured"
    assert board["providers"]["openai"]["connection"] == "configured"
    assert board["providers"]["openai"]["last_response"] == "successful"
    monkeypatch.delenv("OPENAI_API_KEY")
    board = owner_client.get("/api/office/coordination").json()
    assert board["providers"]["openai"]["connection"] == "credentials_missing"
    assert board["providers"]["openai"]["last_response"] == "successful"
    assert "openai-test-credential" not in owner_client.get("/api/office/coordination").text
    assert "xai-test-credential" not in owner_client.get("/api/office/coordination").text


def test_late_provider_failure_does_not_reopen_manually_completed_task(
    owner_client, monkeypatch
):
    async def fail_after_manual_completion(provider, config, prompt, max_output_tokens):
        conn = office._collab_conn()
        try:
            row = conn.execute(
                "SELECT * FROM office_tasks WHERE status='running'"
            ).fetchone()
            office._complete_office_task(
                conn, row, "market-scout", "Manually completed while provider was running."
            )
        finally:
            conn.close()
        raise RuntimeError("simulated provider timeout")

    monkeypatch.setattr(office, "_provider_text", fail_after_manual_completion)
    monkeypatch.setattr(office, "PROVIDER_MODE", "openai")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-test-credential")
    owner_client.put("/api/office/coordination/execution", json={"enabled": True})
    task = owner_client.post("/api/office/tasks", json={
        "title": "Race completion", "description": "Complete safely."
    }).json()

    response = owner_client.post(
        f"/api/office/tasks/{task['task_id']}/run",
        json={"agent_id": "market-scout", "provider": "openai"},
    )

    assert response.status_code == 502
    result = owner_client.get("/api/office/coordination").json()["tasks"][0]
    assert result["status"] == "completed"
    assert result["result"] == "Manually completed while provider was running."


def test_gemini_request_uses_header_secret_and_returns_text(monkeypatch):
    seen = {}

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {"candidates": [{"content": {"parts": [{"text": "Gemini result"}]}}]}

    class FakeHTTPClient:
        def __init__(self, timeout):
            assert timeout == 35

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return None

        async def post(self, url, headers, json):
            seen.update(url=url, headers=headers, payload=json)
            return Response()

    monkeypatch.setattr(office.httpx, "AsyncClient", FakeHTTPClient)
    answer = __import__("asyncio").run(office._provider_text(
        "gemini",
        {"api_key": "gemini-test-credential", "model": "gemini-test", "base_url": None},
        "Summarize",
        500,
    ))
    assert answer == "Gemini result"
    assert seen["headers"]["x-goog-api-key"] == "gemini-test-credential"
    assert "key=" not in seen["url"]


def test_chat_and_task_calls_share_existing_per_role_hourly_limit(owner_client, monkeypatch):
    monkeypatch.setattr(office, "PROVIDER_MODE", "openai")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-test-credential")
    owner_client.put("/api/office/coordination/execution", json={"enabled": True})
    conn = office._collab_conn()
    conn.executemany(
        "INSERT INTO office_ai_requests(agent_id,requested_at) VALUES(?,?)",
        [("market-scout", office.time.time())] * 8,
    )
    conn.commit()
    conn.close()
    task = owner_client.post("/api/office/tasks", json={
        "title": "Wait for quota", "description": "Should not reach a provider."
    }).json()
    response = owner_client.post(
        f"/api/office/tasks/{task['task_id']}/run",
        json={"agent_id": "market-scout", "provider": "openai"},
    )
    assert response.status_code == 429


def test_invalid_task_run_does_not_consume_provider_quota(owner_client, monkeypatch):
    monkeypatch.setattr(office, "PROVIDER_MODE", "openai")
    monkeypatch.setenv("OPENAI_API_KEY", "openai-test-credential")
    owner_client.put("/api/office/coordination/execution", json={"enabled": True})
    task = owner_client.post("/api/office/tasks", json={
        "title": "Assigned work", "description": "Owned by another role.",
        "assigned_to": "supervisor",
    }).json()

    response = owner_client.post(
        f"/api/office/tasks/{task['task_id']}/run",
        json={"agent_id": "market-scout", "provider": "openai"},
    )
    conn = office._collab_conn()
    try:
        reserved = conn.execute(
            "SELECT COUNT(*) FROM office_ai_requests WHERE agent_id='market-scout'"
        ).fetchone()[0]
    finally:
        conn.close()
    assert response.status_code == 409
    assert reserved == 0
