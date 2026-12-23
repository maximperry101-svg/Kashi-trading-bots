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
Deploy this repository from Railway. Set `OPENAI_API_KEY` as a Railway secret. Optional variables: `OPENAI_MODEL` (default `gpt-5-mini`), `CYCLE_INTERVAL_SECONDS` (default 900), `DATABASE_PATH` (default `/data/agent.db`). Attach a persistent volume at `/data` to retain logs/state across restarts.

### Grok (xAI)
1. Create an API key in the [xAI Console](https://console.x.ai/) and add it as the Railway secret `XAI_API_KEY`.
2. Set `COMPANY_AI_PROVIDER=xai` and `COMPANY_METERED_AI=1`. Optionally set `XAI_MODEL` to an available model (default `grok-4.7`).
3. Redeploy and check the dashboard for the next cycle or an error. Verify model access and billing in your xAI account.

Metered AI is off by default; without `COMPANY_METERED_AI=1`, the existing local reviews continue and no AI requests are made. Enabling it sends the latest stored team events to the chosen provider and makes up to six paid model calls per cycle. Set billing limits with the provider. To use OpenAI instead, set `COMPANY_AI_PROVIDER=openai` (the default), `OPENAI_API_KEY`, and `COMPANY_METERED_AI=1`.

Grok provides team work updates, not direct control of this assistant or external services. It cannot itself execute business actions through this integration.

The service never places live trades, spends funds, purchases ads, or creates external accounts. It is an initial orchestration/dashboard foundation, not yet an autonomous money-making business. Real execution requires specific integrations, credentials, testing, and approved limits.
