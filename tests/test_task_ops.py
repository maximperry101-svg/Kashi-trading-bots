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
