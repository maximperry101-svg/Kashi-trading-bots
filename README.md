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

The service never places live trades, spends funds, purchases ads, or creates external accounts. It is an initial orchestration/dashboard foundation, not yet an autonomous money-making business. Real execution requires specific integrations, credentials, testing, and approved limits.

## New Life employment division

The New Life API is integrated into the FastAPI service:

- `GET /api/new-life/status` — opportunity and application counts, plus connector status.
- `GET /api/new-life/profile` / `PUT /api/new-life/profile` — inspect and update the applicant profile.
- `POST /api/new-life/opportunities` — ingest a job record from a connected job-board adapter or manual review.
- `GET /api/new-life/opportunities` — rank opportunities by transparent fit, compensation, housing, relocation and remote-work signals.
- `POST /api/new-life/opportunities/{id}/draft` — prepare an application draft.
- `GET /api/new-life/applications` — review drafts and approval status.
- `POST /api/new-life/applications/{id}/approve` — record owner approval; this does not submit the application.

Opportunity records persist in the existing SQLite database. The initial profile reflects the applicant's stated painting, field-services, crew-coordination and estimating experience and can be edited through the profile endpoint. Confirm all personal details and qualifications before using a draft.

**Current limitation:** the intake and ranking API is implemented, but live job-board discovery connectors are not yet configured. No applications are submitted automatically. A future connector must respect each job board's terms and rate limits and must send candidates through the same ranking and approval flow.
