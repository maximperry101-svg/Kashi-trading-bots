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
- Model: gpt-6-luna. Current published standard pricing is $0.10/1M input tokens and $0.50/1M output tokens.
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
