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

Open /new-life for Finder. The company stores the last valid regional report, source runs,
encrypted profile and encrypted decisions/drafts on the existing /data volume. /api/new-life/board
returns only public scout and remote vacancy fields. The regional worker runs independently of
company tasks. The upstream regional-feed branch is maintained by two scheduled searches.
A short-lived pairing code or the Filler worker token signs in through Finder.
Set independent secrets NL_OWNER_TOKEN (session signing), NL_ENCRYPTION_KEY (keep stable for
the volume), NL_FILL_TOKEN (also on Filler). NL_PAIR_HASH is a one-use SHA256 code digest with
NL_PAIR_UNTIL in Unix seconds. Filler is the initial private profile source. Never commit personal
profiles, credentials or the database. Keep backups private. All owner routes require a signed session.
Review and submit on the employer site. No message or application is sent by the New Life API.
Run python -m unittest discover -s tests with requirements installed.
