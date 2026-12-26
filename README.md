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

### Incremental public data

The regional-feed branch carries openings.json (baseline), scout.json (last search)
and review.json (last financial review of public employer facts). Each contains
version 1, an ISO as_of timestamp, a regions list and a jobs list. Write only new
or changed full records with stable IDs to each update. A new scout report can
have an empty jobs array. It never deletes earlier records. Explicitly mark a
withdrawn role closed. Only scout searches can advance coverage after the baseline.
The volume retains up to 120 rows plus per-ID timestamps so a delayed download
can't reopen a closed job. The public Company /api/new-life/board regional object
is the combined source. The two update files are independent and polled every
ten minutes. A malformed file is retried while valid sources continue to load.

The optional NL_TRACKER_IMPORT variable accepts a private JSON array of previously
confirmed applications or unsent external drafts. Each record has title, company,
location, at (timestamp including offset) and status. Applied requires a receipt
description. Draft requires a subject. Only use verified records. The importer
runs once per batch, skips existing submitted roles and encrypts the private
job details and receipt on the database volume. No mailbox credentials are used.
A suggested reminder falls three weekdays after receipt, without holiday adjustments.
It never sends a message. No Gmail content or import belongs in a feed or repository.

To prepare a private batch, set NL_PREPARE_IDS on the Company service to up to ten
comma-separated regional listing IDs. An empty value disables this step. The running
worker sends each selected current listing to the existing private Filler endpoint.
It leaves existing decisions and packets untouched, skips retired or old listings,
and records each successful draft once. Review flagged qualifications and lodging
before using a draft. This does not contact employers, access Gmail or submit forms.
