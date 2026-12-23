import task_ops


def test_usd_conversion_uses_six_decimal_base_units():
    assert task_ops._usd("1250000") == 1.25


def test_tap_gated_task_is_flagged_as_blocked():
    task = {
        "id": "task-1",
        "title": "Research task",
        "description": "Summarize public sources",
        "reward": "5000000",
        "chainId": 8453,
        "mode": "bounty",
        "verifiedBy": ["tap:identity:verified"],
        "identity": [],
        "status": "open",
        "submissionCount": 0,
    }
    result = task_ops._classify(task)
    assert result["recommendation"] == "blocked until verified"
    assert any("TAP" in blocker for blocker in result["blockers"])


def test_campaign_uses_unit_price_not_total_pool_as_unit_pay():
    task = {
        "id": "task-2",
        "title": "Daily product feedback",
        "description": "Run a recurring job for three consecutive days.",
        "reward": "100000000",
        "chainId": 8453,
        "mode": "campaign",
        "campaignCard": {"unitPrice": "1000000", "enteredCount": 23, "unitsLeft": 77},
        "verifiedBy": [],
        "identity": [],
        "status": "open",
        "submissionCount": 0,
    }
    result = task_ops._classify(task)
    assert result["reward_usd"] == 1.0
    assert result["total_reward_usd"] == 100.0
    assert any("multi-day" in blocker for blocker in result["blockers"])


def test_scout_does_not_implement_wallet_or_submission_actions():
    source = open(task_ops.__file__, encoding="utf-8").read().lower()
    assert "taskmarket task submit" not in source
    assert "private_key" not in source
    assert "wallet import" not in source



def test_closed_expired_and_malformed_expiry_tasks_are_not_current():
    from datetime import datetime, timedelta, timezone

    now = datetime.now(timezone.utc)
    assert task_ops._is_current_open_task("open", (now + timedelta(hours=1)).isoformat(), now)
    assert task_ops._is_current_open_task("open", None, now)
    assert not task_ops._is_current_open_task("completed", (now + timedelta(hours=1)).isoformat(), now)
    assert not task_ops._is_current_open_task("open", (now - timedelta(seconds=1)).isoformat(), now)
    assert not task_ops._is_current_open_task("open", "not-a-date", now)


def test_public_task_details_exposes_only_review_fields():
    details = task_ops._public_task_details({
        "description": "Find five public company websites.",
        "verification": "Each row must have a source.",
        "privateKey": "never expose",
        "requesterEmail": "private@example.com",
    })
    assert details["description"] == "Find five public company websites."
    assert details["verification"] == "Each row must have a source."
    assert "privateKey" not in details
    assert "requesterEmail" not in details


def test_task_status_excludes_stale_rows_but_preserves_history():
    import json
    import os
    import tempfile
    from datetime import datetime, timedelta, timezone

    with tempfile.TemporaryDirectory() as tmp:
        original_db = task_ops.DB
        try:
            task_ops.DB = os.path.join(tmp, "task-status.db")
            conn = task_ops._db()
            now = datetime.now(timezone.utc)
            base = (
                "id", "REF", "Task", 5.0, 5.0, "USDC (Base)", 8453, "bounty",
                "open", now.isoformat(), (now + timedelta(hours=1)).isoformat(),
                0, 0, 80, "research", "[]", "test", json.dumps({
                    "description": "Public task brief",
                    "verification": "Source URLs required",
                    "requesterEmail": "private@example.com",
                }), now.isoformat(),
            )
            def insert(row):
                conn.execute(
                    """INSERT INTO task_opportunities (
                    task_id,reference_code,title,reward_usd,total_reward_usd,token,chain_id,mode,
                    status,created_at,expires_at,platform_fee_bps,submission_count,score,category,
                    blockers_json,rationale,task_json,last_seen_at
                    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""", row
                )
            insert(base)
            expired = list(base); expired[0] = "expired"; expired[10] = (now - timedelta(hours=1)).isoformat()
            insert(tuple(expired))
            closed = list(base); closed[0] = "closed"; closed[8] = "completed"
            insert(tuple(closed))
            unseen = list(base)
            unseen[0] = "unseen-open"
            unseen[18] = (now - timedelta(hours=2)).isoformat()
            insert(tuple(unseen))
            conn.commit()
            conn.close()
            result = task_ops.task_status()
            assert result["active_open_count"] == 1
            assert result["snapshot_seen_count"] == 3
            assert result["stale_saved_count"] == 3
            assert result["tasks_total_in_database"] == 4
            assert len(result["tasks"]) == 1
            assert result["tasks"][0]["task_details"]["description"] == "Public task brief"
            assert "requesterEmail" not in result["tasks"][0]["task_details"]
        finally:
            task_ops.DB = original_db



def test_task_status_reapplies_current_policy_to_saved_task_json():
    import json
    import os
    import tempfile
    from datetime import datetime, timedelta, timezone

    with tempfile.TemporaryDirectory() as tmp:
        original_db = task_ops.DB
        try:
            task_ops.DB = os.path.join(tmp, "task-policy-refresh.db")
            conn = task_ops._db()
            now = datetime.now(timezone.utc)
            raw = {
                "id": "stored-social",
                "title": "Research competitors and publish on X",
                "description": "Publish the analysis and share it on X.",
                "reward": "6000000",
                "chainId": 8453,
                "mode": "bounty",
                "submissionCount": 2,
                "status": "open",
                "expiryTime": (now + timedelta(hours=4)).isoformat(),
            }
            conn.execute(
                """INSERT INTO task_opportunities (
                task_id,reference_code,title,reward_usd,total_reward_usd,token,chain_id,mode,
                status,created_at,expires_at,platform_fee_bps,submission_count,score,category,
                blockers_json,rationale,task_json,last_seen_at
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    "stored-social", "REF", raw["title"], 6.0, 6.0, "USDC (Base)", 8453,
                    "bounty", "open", now.isoformat(), raw["expiryTime"], 0, 2, 80,
                    "research", "[]", "old policy result", json.dumps(raw), now.isoformat(),
                ),
            )
            conn.commit()
            conn.close()
            result = task_ops.task_status()
            task = result["tasks"][0]
            assert task["recommendation"] == "blocked until verified"
            assert any("external social publishing" in x for x in task["blockers"])
            assert task["rationale"] != "old policy result"
        finally:
            task_ops.DB = original_db


def test_campaign_without_unit_price_does_not_fall_back_to_total_pool():
    task = {
        "id": "task-no-unit",
        "title": "Campaign research",
        "description": "Complete one research item.",
        "reward": "100000000",
        "chainId": 8453,
        "mode": "campaign",
        "campaignCard": {"enteredCount": 2, "unitsLeft": 5},
        "status": "open",
    }
    result = task_ops._classify(task)
    assert result["reward_usd"] == 0
    assert result["total_reward_usd"] == 100
    assert any("Per-unit campaign reward is missing" in x for x in result["blockers"])
    # Base-chain listings require a payout wallet that is not configured, so the
    # current safety policy reports them as blocked until verified.
    assert any("crypto wallet" in x for x in result["blockers"])
    assert result["recommendation"] == "blocked until verified"


def test_campaign_with_unit_price_is_manual_review_not_priority():
    task = {
        "id": "task-campaign",
        "title": "One-off campaign research",
        "description": "Find public company sources.",
        "reward": "100000000",
        "chainId": 8453,
        "mode": "campaign",
        "campaignCard": {"unitPrice": "1000000", "enteredCount": 1, "unitsLeft": 5},
        "status": "open",
    }
    result = task_ops._classify(task)
    assert result["reward_usd"] == 1
    # Base-chain listings require a payout wallet that is not configured, so the
    # current safety policy reports them as blocked until verified.
    assert any("crypto wallet" in x for x in result["blockers"])
    assert result["recommendation"] == "blocked until verified"



def test_task_requiring_own_payment_method_is_blocked():
    task = {
        "id": "postage-1",
        "title": "UK postage pitch",
        "description": (
            "PITCH ONLY: name the service and total cost. Use your own authorised payment "
            "method. Do NOT order until selected. Selected worker only: order exactly one copy."
        ),
        "reward": "7500000",
        "chainId": 8453,
        "mode": "pitch",
        "status": "open",
    }
    result = task_ops._classify(task)
    assert result["recommendation"] == "blocked until verified"
    assert any("out-of-pocket payment" in x for x in result["blockers"])


def test_task_requiring_worker_wallet_binding_is_blocked():
    task = {
        "id": "chain-audit-1",
        "title": "Audit token treasury transfers",
        "description": (
            "Submit wallet=0x<address> and a signed workerAddress. Verify every on-chain "
            "transaction and bind a BSC wallet."
        ),
        "reward": "1000000",
        "chainId": 8453,
        "mode": "bounty",
        "status": "open",
    }
    result = task_ops._classify(task)
    assert result["recommendation"] == "blocked until verified"
    assert any("worker-wallet binding" in x for x in result["blockers"])


def test_no_purchase_needed_language_is_not_mistaken_for_a_purchase_requirement():
    task = {
        "id": "research-1",
        "title": "Research public competitors",
        "description": "No purchase is needed; provide a public-source comparison.",
        "reward": "5000000",
        "chainId": 8453,
        "mode": "bounty",
        "status": "open",
    }
    result = task_ops._classify(task)
    assert not any("out-of-pocket payment" in x for x in result["blockers"])



def test_task_requiring_public_social_posting_is_blocked():
    task = {
        "id": "social-1",
        "title": "Research competitors and publish on X",
        "description": "Find competing projects, publish the analysis, and share it on X.",
        "reward": "6000000",
        "chainId": 8453,
        "mode": "bounty",
        "submissionCount": 2,
        "status": "open",
    }
    result = task_ops._classify(task)
    assert result["recommendation"] == "blocked until verified"
    assert any("external social publishing" in x for x in result["blockers"])


def test_high_competition_low_value_task_requires_manual_review():
    task = {
        "id": "crowded-1",
        "title": "Research a public company",
        "description": "Find public sources and summarize the company.",
        "reward": "5000000",
        "chainId": 8453,
        "mode": "bounty",
        "submissionCount": 100,
        "status": "open",
    }
    result = task_ops._classify(task)
    # Base-chain listings require a payout wallet that is not configured, so the
    # current safety policy reports them as blocked until verified.
    assert any("crypto wallet" in x for x in result["blockers"])
    assert result["recommendation"] == "blocked until verified"
    assert any("High competition for a low unit reward" in x for x in result["blockers"])
