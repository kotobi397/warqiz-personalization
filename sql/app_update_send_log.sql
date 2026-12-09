-- app_update_send_log — idempotency log for Warqiz app-update pushes
-- (job/run_daily.py --app-update, built 2026-12-09).
--
-- Purpose: exactly once per (user, version, channel). The job checks
-- this table BEFORE sending and inserts only after a send with
-- sent >= 1. Keyed by version_code, NOT by day — so an update notice
-- neither consumes nor is suppressed by the personalized 1/day budget
-- (public.personalization_send_log, keyed (user_id, day)).
--
-- The job creates this table itself (CREATE TABLE IF NOT EXISTS in
-- app_update_log_conn()); this file is the reviewable / auditable copy.
-- No manual migration step is needed. No secret or token values here.
-- Table lives in Neon (same database as the personalization send log),
-- NOT in Supabase: the job already opens Neon, and no Supabase
-- migration / Edge Function deploy is needed for the sender.
-- Columns hold only a user id + a version code — no message content,
-- no tokens.

CREATE TABLE IF NOT EXISTS public.app_update_send_log (
  user_id      uuid NOT NULL,
  version_code int  NOT NULL,
  channel      text NOT NULL DEFAULT 'app_update',
  sent_at      timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (user_id, version_code, channel)
);

CREATE INDEX IF NOT EXISTS app_update_send_log_version_idx
  ON public.app_update_send_log (version_code);
