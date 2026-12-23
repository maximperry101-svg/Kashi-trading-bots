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
Deploy this repository from Railway. To use Grok, set `AI_PROVIDER=grok` and add `XAI_API_KEY` as a Railway secret. For OpenAI, the default is `AI_PROVIDER=openai`; add `OPENAI_API_KEY`. To run both for every agent role, set `AI_PROVIDER=both` and add both keys. Set `COMPANY_METERED_AI=1` to enable paid AI work cycles. Optional `GROK_MODEL` and `OPENAI_MODEL` default to `grok-4.7` and `gpt-5-mini`, respectively. Both mode makes 12 model requests per cycle (six roles on each provider), so set spending limits with both providers and choose a conservative `CYCLE_INTERVAL_SECONDS` before enabling it. The interval defaults to 900 seconds and `DATABASE_PATH` defaults to `/data/agent.db`. Attach a persistent volume at `/data` to retain logs/state across restarts.

The service never places live trades, spends funds, purchases ads, or creates external accounts. It is an initial orchestration/dashboard foundation, not yet an autonomous money-making business. Real execution requires specific integrations, credentials, testing, and approved limits.
