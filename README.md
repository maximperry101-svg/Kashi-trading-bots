# Kalshi Multi-Agent Paper Trading Lab

Railway-hosted autonomous research and paper-trading service.

## What it does
- Pulls open Kalshi markets from the public REST API (read-only).
- Filters for liquid markets with usable two-sided quotes.
- Runs three independent AI estimates in parallel: Researcher A, Researcher B, and Contrarian.
- Records each estimate, disagreement, estimated edge, and decision rationale.
- Simulates paper entries only when the consensus, confidence, liquidity, and edge filters pass.
- Tracks open exposure and settles simulated positions when Kalshi publishes a market result.
- Exposes a mobile-friendly dashboard and JSON status API.

## Safety
This application does not contain Kalshi order-placement code and never submits real orders. Paper trades are local SQLite records only. AI probability estimates are unverified model opinions, not calibrated forecasts or a substitute for external research. The dashboard explicitly labels the system as paper-only. No real funds are used.

## Railway configuration
Required:
- `OPENAI_API_KEY`: OpenAI API key stored as a Railway secret.

Optional:
- `OPENAI_MODEL`: default `gpt-5-mini`
- `CYCLE_INTERVAL_SECONDS`: default 600 (10 minutes; minimum 120)
- `DATABASE_PATH`: default `/data/agent.db`
- `KALSHI_BASE_URL`: default `https://external-api.kalshi.com/trade-api/v2`
- `MAX_MARKETS_PER_CYCLE`: maximum markets receiving AI analysis per cycle, default 3 (maximum 8)\n- `PAPER_STARTING_BANKROLL`: display/reference value, default 100
- `PAPER_MAX_TRADE`: maximum simulated cost per position, default 2
- `PAPER_MAX_EXPOSURE`: maximum aggregate open simulated cost, default 10
- `PAPER_MIN_VOLUME_24H`: minimum reported 24-hour volume, default 100
- `PAPER_MIN_EDGE`: minimum model-estimated edge, default 0.10

Attach a persistent Railway volume at `/data`. Deploy the branch to a staging service first, validate market retrieval, agent output, and settlement behavior, then promote to production.

## Endpoints
- `/`: dashboard
- `/health`: health/status
- `/api/status`: agent status, latest activity, paper positions and P&L

## Important limitations
This is a first working paper-trading implementation, not a proven profitable strategy. Model-generated probability estimates can be wrong, overconfident, or poorly calibrated. The system currently uses Kalshi market metadata and general model knowledge; it does not yet ingest independent news, specialist data feeds, or historical backtest datasets. Paper fills assume the displayed ask price and do not model actual queue position or full fee schedules. Do not infer profitability from a small sample.
