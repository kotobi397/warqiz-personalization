# Notification policy — Warqiz / kotobi.xyz daily personalization

This is the binding policy for every notification the daily job sends through
the Supabase Edge Function `send-fcm-push` (Firebase Cloud Messaging).
The job code (`job/run_daily.py`) must enforce every rule below; a run that
cannot prove a rule holds for a user must skip that user, never send anyway.

## 1. Frequency — max 1 per user per day

- At most **one** personalized notification per user per calendar day
  (Africa/Casablanca date).
- Deduplication key: `(user_id, date)` in the job's own send log, checked
  **before** calling `send-fcm-push`.
- The pre-existing Edge Function `ai-smart-notifications` already enforces
  "no more than one AI notification per 12 hours" for its own `ai_suggestion`
  rows in the `notifications` table. This job is a separate channel and must
  not rely on that function's dedup: it keeps its own log and applies the
  stricter 1/day rule. (If both channels ever run for the same user on the
  same day, that is a bug to fix, not an allowance.)

## 2. Eligibility — who may receive one

A user is eligible **only if all** of the following are true:

1. They have at least one **active** FCM token in `public.fcm_tokens`
   (`is_active = true`). No token → no send, no fallback, no email.
2. They have **reading history in the last 30 days** (a row in
   `reading_history` / book events with `last_read_at` within 30 days).
   Dormant accounts never get "we miss you" spam from this job.
3. They have **not** already received a notification from this job today
   (see §1).

## 3. Never a broadcast

- The job sends **one targeted call per user** (`user_id` set in the request
  body). It **never** sets `send_to_all: true`.
- `send_to_all` exists in `send-fcm-push` only for the admin broadcast UI
  (`PushBroadcastManager.tsx`); this job must not use it, for tests or
  otherwise. Test probes use a random nonexistent `user_id` and expect
  `{"success":true,"sent":0,"skipped":"no tokens"}` (see `PROBE_LOG.md`).

## 4. Quiet hours — 23:00–08:00 Africa/Casablanca

- If the local time in **Africa/Casablanca** is between 23:00 and 08:00,
  the job **skips sending entirely**. It does **not** queue messages to
  burst out at 08:00 (no queue-storm).
- The send is simply dropped for that day; the user may get their one
  notification the next day. (The schedule — 08:30 UTC / 09:30 Casablanca —
  is deliberately outside quiet hours; the quiet-hours check in the job is
  a second line of defence in case the schedule ever moves.)
- Note: Morocco is UTC+1 in December (permanent +1 outside Ramadan, when it
  is UTC+0). Always compute quiet hours from the `Africa/Casablanca`
  timezone, never from a fixed UTC offset.

## 5. Message format (Arabic)

- Language: Modern Standard Arabic (Fusha), never Darija.
- **Title: max ~60 characters.** Short and specific.
- **Body:** book title + the reason, naming a book the user actually read.
- Templates:
  - Recommendation:
    `كتاب قد يعجبك: «X» — لأنك قرأت «Y»`
    (X = recommended book, Y = a book the user read / liked)
  - Unfinished book (only if progress is between 10% and 90%):
    `أكمل قراءة «X» — وصلت إلى ‎N%‎ منها`
  - Trending in a category the user reads:
    `الأكثر قراءة هذا الأسبوع في «C»: «X»`
- Never invent a book title, author, or reading fact. Every `X`/`Y` comes
  from the catalog + the user's own events. If no grounded recommendation
  exists for a user, send nothing to that user.
- No emoji in the title (the FCM payload renders it, but titles stay clean);
  at most one emoji in the body, only if the template calls for it.

## 6. Deep link — data payload

- The deployed `send-fcm-push` does **not** accept an arbitrary `data`
  object. It accepts `target_url` and builds the FCM payload itself:
  `data: { url: <fullUrl>, title, body }` and `webpush.fcm_options.link`.
- So the job passes the book deep link as:
  `target_url: "/book/<book-slug>"`
  which the function turns into `https://kotobi.xyz/book/<slug>`.
- Always use the **slug** link (`/book/<slug>`), never a UUID link,
  per the standing kotobi.xyz link rule.

## 7. Kill-switch

- One environment flag stops all sends, no code change, no redeploy:
  `DISABLE_NOTIFICATIONS=true`
- When set, the job still runs compute (catalog, model, trending) and logs
  what it *would* have sent, but calls `send-fcm-push` **zero** times.
- The GitHub Actions workflow sets `DISABLE_NOTIFICATIONS: 'false'`; the
  owner flips it to `'true'` in the workflow file (or via a repository
  variable) to pause notifications instantly. `--dry-run` is the same
  effect for a single manual run.

## 8. Observability (what a run must log)

Per run, the job logs (to `job/logs/`, uploaded as a workflow artifact):

- users considered / eligible / skipped (with skip reason counts),
- notifications sent per user (user_id, book slug, title),
- `send-fcm-push` responses (`sent`, `failed`, `invalidated`),
- quiet-hours skips and kill-switch state.

Nothing in the logs may contain tokens, keys, or message contents beyond
book titles/slugs (titles are public catalog data).

## 9. What this job does NOT do

- It does not create accounts, read private messages, or touch payments.
- It does not write to the `notifications` table (that is the
  `ai-smart-notifications` function's job); it only sends FCM pushes and
  keeps its own send log.
- It does not re-send to users whose tokens were invalidated
  (`send-fcm-push` already deactivates `UNREGISTERED` / `INVALID_ARGUMENT`
  tokens itself).
