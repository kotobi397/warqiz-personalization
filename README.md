# Warqiz personalization — free daily job

Free daily AI personalization for **Warqiz / kotobi.xyz** (Arabic e-book
library). No paid services anywhere in this repo.

Once a day the job downloads the book catalog from archive.org, builds a
recommendation model from reading events, computes trending books, and sends
at most **one** personalized push notification per eligible user through
Firebase Cloud Messaging (via the already-deployed Supabase Edge Function
`send-fcm-push`).

## How it runs

**GitHub Actions** (this repo, public → unlimited free minutes), schedule
`30 8 * * *` — 08:30 UTC daily (= 09:30 Africa/Casablanca, after quiet
hours, before midday peak). Manual runs from the Actions tab default to
`--dry-run` (compute only, send nothing).

Why GitHub Actions and not Supabase `pg_cron` + an Edge Function:

- `pg_cron` needs the `pg_cron` extension enabled and a cron schedule
  created in the Supabase Dashboard — dashboard-only taps the owner must do
  by hand, and the job itself is Python (catalog download, model build),
  which does not fit an Edge Function (Deno) without a rewrite.
- GitHub Actions runs the Python job as-is, needs no dashboard taps beyond
  the one-time secrets below, and is free for public repos.
- The FCM send path stays on Supabase: the job only *calls* the existing
  deployed `send-fcm-push` function. Nothing new is deployed to Supabase.

## Layout

```
.github/workflows/daily-personalization.yml   # the daily schedule (this file's only workflow)
job/                                          # Python job (run_daily.py + modules)
  run_daily.py                                # entry point: --download-catalog --build-model --trending --recommend --notify [--dry-run]
  catalog.py                                  # archive.org catalog download
  requirements.txt                            # (if needed)
  output/                                     # recommendations + send log (artifact, 30 days)
  logs/                                       # per-run logs (artifact, 30 days)
NOTIFICATION_POLICY.md                        # binding send rules: 1/user/day, quiet hours, kill-switch
SECRETS.md                                    # secrets setup (names only, no values)
PROBE_LOG.md                                  # live verification of the FCM contract
```

## Secrets (owner sets these — values never go in this repo)

Repo → Settings → Secrets and variables → Actions → New repository secret.
See `SECRETS.md` for what each secret is for and where the value comes from.

| Secret | Purpose |
|---|---|
| `SUPABASE_URL` | Supabase project URL (`https://gqkxdyuswwdxcphbzomu.supabase.co`) |
| `SUPABASE_SERVICE_ROLE_KEY` | Read reading events + `fcm_tokens`. Service role (not anon) because the job reads across users and the token table — anon/RLS would block it. Server-side only, never in client code. |
| `SUPABASE_ANON_KEY` | Publishable key, for any public read the job does through the client API. |
| `ARCHIVE_S3_ACCESS_KEY` | archive.org S3-like API key for the catalog download. |
| `ARCHIVE_S3_SECRET_KEY` | archive.org S3-like API secret for the catalog download. |
| `FCM_FUNCTION_URL` | (Optional — has a default.) `https://gqkxdyuswwdxcphbzomu.supabase.co/functions/v1/send-fcm-push` |

Kill-switch: set `DISABLE_NOTIFICATIONS=true` in the workflow env (or pass
`--dry-run` on a manual run) to stop all sends instantly. See
`NOTIFICATION_POLICY.md` §7.

## Status

- [x] FCM contract verified live against the deployed function (safe probe,
      random nonexistent user, `sent: 0` — see `PROBE_LOG.md`).
- [x] Workflow + policy written and YAML-validated.
- [ ] **Repo NOT yet created — BLOCKED, owner step** (see `OWNER_STEPS.md`).
      Attempted via the GitHub connector from this VM on 2026-12-09:
      `POST https://api.github.com/user/repos` → `403 Resource not
      accessible by integration`. The Muse GitHub App token cannot create
      repositories in the account; the owner must create the public repo
      `kotobi397/warqiz-personalization` by hand (2 minutes, web UI).
      Everything to push is prepared in this `deploy/` directory.
- [ ] `job/run_daily.py` lands in the repo (being built in parallel).
- [ ] Owner adds the six secrets (see `SECRETS.md`).
- [ ] First scheduled run observed end-to-end (artifact + FCM responses).

## Related existing work (do not duplicate)

- `send-fcm-push` (Supabase Edge Function, deployed) — the only FCM sender.
  This job only calls it.
- `ai-smart-notifications` (Supabase Edge Function, deployed) — per-user AI
  notification text + 12h dedup + `notifications` table rows. It does **not**
  send FCM pushes. This job does not replace it and does not write to the
  `notifications` table.
- `send-push-notification` (Supabase Edge Function, deployed) — web-push
  (VAPID) for browsers via the `push_subscriptions` table. Different channel
  from the Warqiz Android app's FCM tokens; untouched by this job.
