# deal-index

Incremental inverted-index builder for Cloudflare R2.

Triggered via `workflow_dispatch` whenever source snapshots change (with a 6-hour fallback cron).

## Required GitHub Secrets

Configure under **Settings → Secrets and variables → Actions**:

- `R2_ACCOUNT_ID`
- `R2_BUCKET`
- `R2_ACCESS_KEY_ID`
- `R2_SECRET_ACCESS_KEY`
- `R2_KEYS` (JSON object with `index`, `state`, `status`, `dealsPrefix`)
