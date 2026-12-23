# Autonomous Company Agent

Persistent Railway-hosted multi-agent operating loop with a mobile-friendly status dashboard.

## Agent roles
- CEO: prioritization and work allocation
- Market Scout: evidence-led market discovery
- Quant Analyst: paper-trading and risk analysis only
- Builder: software/product implementation plans
- Growth Operator: ethical acquisition and conversion systems
- Risk Controller: spending, legal, platform and financial safeguards

## Deploy
Deploy this repository from Railway. To use Grok, set `AI_PROVIDER=grok`, add `XAI_API_KEY` as a Railway secret, and set `COMPANY_METERED_AI=1` to enable AI work cycles. `GROK_MODEL` is optional (default `grok-4.7`). Alternatively, the default provider is OpenAI: set `OPENAI_API_KEY` and `COMPANY_METERED_AI=1`; optional `OPENAI_MODEL` defaults to `gpt-5-mini`. Set billing limits with your AI provider before enabling metered cycles. `CYCLE_INTERVAL_SECONDS` defaults to 900 and `DATABASE_PATH` defaults to `/data/agent.db`. Attach a persistent volume at `/data` to retain logs/state across restarts.

The service never places live trades, spends funds, purchases ads, or creates external accounts. It is an initial orchestration/dashboard foundation, not yet an autonomous money-making business. Real execution requires specific integrations, credentials, testing, and approved limits.
