# Four-Trader Paper Competition

Seven-day paper-only competition hosted on Railway.

- Four independent traders, each with a separate virtual $100 ledger.
- Traders receive the same public market snapshots but cannot see one another's analyses, trades, or P&L.
- A rule-based overseer applies common risk limits and records decisions; it does not forecast or force trades.
- Maximum simulated position cost $2 and maximum open exposure $10 per trader.
- Dashboard shows virtual equity, realized gross P&L, open exposure, settled trades, wins, and losses.
- One cycle per hour, up to three markets per cycle; four agent calls per market.
- No real orders, deposits, or exchange credentials are used.

## Cost controls
- The default `OPENAI_MODEL` is `gpt-5-mini`, estimated at $0.25/1M input tokens and $2.00/1M output tokens using [standard rates](https://developers.openai.com/api/docs/models/gpt-5-mini). Cached input is conservatively charged at the full input rate. Paid calls are disabled for models without explicitly configured, valid rates; verify rates when changing models or prices.
- API usage depends on actual prompt, reasoning, and output tokens. $5 is a hard target, not a guaranteed bill; check actual API usage and stop the service if spend approaches the cap.
- Railway hosting, if billed, is separate and counts against the overall challenge budget.

## Limitations
- More agents create more independent trials, not a guarantee of profit or better forecasts.
- A seven-day sample may be too small to identify a superior strategy.
- AI estimates are not calibrated until scored against resolved outcomes.
- Paper fills use displayed asks and do not include actual queue position or exchange fees. P&L is gross, not net.
- Empty, refused, malformed, or invalid model responses fail closed and cannot create positions.
- No real-money trading or deposits are implemented or authorized.

## Endpoints
- `/`: live dashboard, auto-refreshes every 10 seconds
- `/health`: health/status
- `/api/status`: agent scorecards, paper ledger, and event log


## AI Task Operations

The app also runs a read-only Taskmarket scout in parallel with the legacy paper-trading worker.

- Open `/tasks` for the live task-opportunity dashboard.
- `/api/taskops/status` returns current ranked public opportunities.
- `POST /api/taskops/scan` requests a manual refresh (rate-limited to one scan per minute).
- Public task listings are refreshed every 30 minutes and stored in the existing persistent SQLite database.
- Ranking is deterministic triage, not an AI claim that a task will win or pay.
- The scout makes no OpenAI calls and does not create a wallet, accept terms, stake funds, claim/bid on work, submit deliverables, or withdraw money.
- Taskmarket payouts use USDC on Base or OUSD on Tempo. A wallet, platform eligibility, and any task-specific identity requirements must be handled before paid work can be submitted.
- Task rewards are conditional on requester acceptance; open reward pools and per-unit campaign rewards are displayed separately.

The paper-trading system remains paper-only and is not used to fund task operations.
