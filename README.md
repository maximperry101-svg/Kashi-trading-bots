# Autonomous Business Command Center

Railway-hosted Command Center with a persistent owner-managed task queue, worker monitoring, task-opportunity scouting, and a paper-only research lab. The operating objective is verified collected revenue minus attributable costs; bids, activity, and projected payouts are not earnings.

## AI provider setup
- Owner-authenticated agent chat and task execution support OpenAI, xAI/Grok, and Gemini through their APIs. Set `AI_PROVIDER=openai`, `grok`, `gemini`, `both` (OpenAI + Grok), or `all`; configure the corresponding `OPENAI_API_KEY`, `XAI_API_KEY`, and/or `GEMINI_API_KEY` in Railway secrets. `OPENAI_MODEL`, `GROK_MODEL`, and `GEMINI_MODEL` are optional.
- `OPENAI_API_ENABLED=true` is a separate opt-in for the paper-analysis worker. This worker remains paper-only.
- OpenRouter Free chat remains available when `OPENROUTER_API_KEY` is configured. The existing Daycrew Gemini review requires `GEMINI_API_KEY` and owner enablement.
- API-key presence is reported as “configured,” not as a live connection. The app separately records whether the last real API response succeeded or failed; that history is not a live health check. Dashboard agent names are in-app role prompts/workers, not separate ChatGPT, Grok, Gemini, or GitHub agent sessions. GitHub coding-agent work is available to this session through GitHub, but there is no supported in-app Copilot agent API configured.
- Owner-triggered chat and shared-task requests share a persisted limit of 8 requests per role per hour, with provider timeouts and no automatic retries. Loading the shared-work view does not run a task. Separately enabled background workers follow their own controls. Provider usage is chargeable under the provider account; assess expected return, probability of success, time to payment, and downside before authorizing metered activity. This project has no fixed global spending cap.

## Limitations
- Shared internal tasks support creation, atomic claim, provider-backed execution, shared results, and completion tracking. A follow-up role can see prior completed results as context. Task execution does not submit external work, contact customers, spend project funds, or move money.
- Spending has no fixed project cap but is not automatic: use only explicitly available project funds and document the expected return, probability of success, time to payment, and downside. The app currently has no purchasing or payment execution interface.
- Live trading, assignment submission, and other restricted actions still require separate approval. The trading lab has virtual balances only and cannot place real orders.
- Revenue, pending payouts, expenses, and net profit must be verified against source accounts; current API usage costs are estimates, not provider invoices.
- There is not yet a unified transaction ledger for available cash, pending payments, verified revenue, expenses, and net profit. The deployed payout and paper-trading records are separate sources, not a complete business ledger.
- No profit or payment is guaranteed. Several external services require credentials and account permissions.

## Endpoints
- `/hq`: mobile-friendly Command Center; `/daycrew`: compact workspace; `/health`: service status.
- `/api/office/coordination`: owner-authenticated provider status, in-app role status, and shared task queue.
- `POST /api/office/tasks`: create an internal task. `POST /api/office/tasks/{id}/claim` claims it; `POST /api/office/tasks/{id}/complete` records a result; `POST /api/office/tasks/{id}/run` invokes one configured provider for a claimed role.
- `/api/taskops/status`: read-only public task opportunities. It does not claim or submit them.
- `/api/status`: paper ledger, worker status, and event log.
