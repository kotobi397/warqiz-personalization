# Owner steps — unblock the daily job

Everything in this directory is ready to go. Two things only the owner can
do from here. Nothing here needs a paid service.

## Step 1 — Create the public repo (2 minutes, web UI)

**DONE 2026-12-09 ~01:02** — the repo exists:
https://github.com/kotobi397/warqiz-personalization (public, empty at
creation, default branch `main`; created via the cloud browser while the
owner was signed in). The GitHub connector on this VM **cannot** create
repositories (403 `Resource not accessible by integration`, 2026-12-09) —
but it CAN push files to an existing repo, which is how this directory
landed there.

Push: the contents of this `deploy/` directory go to the repo root
(`README.md`, `NOTIFICATION_POLICY.md`, `SECRETS.md`, `PROBE_LOG.md`,
`OWNER_STEPS.md`, `.gitignore`, `.github/workflows/daily-personalization.yml`),
plus `job/` from the parallel job build (`run_daily.py` etc.).

If a future agent push fails with 403, install the Muse GitHub App on
the repo (GitHub → Settings → Applications) and re-run the push.

## Step 2 — Add the eight secrets (8 minutes)

Repo → **Settings → Secrets and variables → Actions → New repository
secret**. Names only — values come from the owner's own accounts (see
`SECRETS.md` for where each value lives):

1. `SUPABASE_URL`
2. `SUPABASE_SERVICE_ROLE_KEY` — still needed: `fcm_tokens` lives in Supabase
3. `SUPABASE_ANON_KEY`
4. `ARCHIVE_S3_ACCESS_KEY`
5. `ARCHIVE_S3_SECRET_KEY`
6. `FCM_FUNCTION_URL` (optional — workflow defaults to the known public URL)
7. `NEON_DATABASE_URL` — NEW (owner decision 2026-12-09): the daily job
   reads events from Neon, not Supabase. Pooled connection string from
   the Neon Dashboard.
8. `PERSONALIZATION_EVENTS_KEY` — NEW (owner decision 2026-12-09): the
   events encryption key. Owner generates it with
   `openssl rand -base64 32` and pastes the output; the agent never
   generates or sees a key value. **Also store the SAME value as a
   Cloudflare Dashboard secret** (Workers & Pages → `kotobi` →
   Settings → Variables) so the Worker can decrypt events files later —
   needed only when Worker-side decryption is built, but the value must
   match.

## Step 3 — Verify (owner or agent)

1. Actions tab → **Daily personalization** → Run workflow → leave
   `dry_run` ticked (default true) → confirm a green run and the uploaded
   `personalization-outputs-*` artifact.
2. Run once more with `dry_run` **unticked** (or wait for the 08:30 UTC
   schedule) and confirm the run log shows sends (or `sent: 0, skipped: no
   tokens` while no FCM tokens exist yet — that is the correct safe result,
   not an error).
3. Kill-switch any time: set `DISABLE_NOTIFICATIONS=true` in the workflow
   file, or run manually with `dry_run: true`.

## What is NOT needed from the owner

- No Supabase dashboard taps (no `pg_cron`, no new Edge Function deploy,
  no secret changes in Supabase).
- **One Neon dashboard tap IS needed** (owner decision 2026-12-09): run
  `001b_events_neon.sql` in the Neon SQL Editor to create the events
  buffer table — see `sql/README.md` "Owner steps". Do NOT run the
  superseded `001_events.sql` in Supabase.
- No payment, no plan upgrade, no Firebase change.
- No action in the Warqiz app repo (`~/workspace/kotobi-app` untouched).
