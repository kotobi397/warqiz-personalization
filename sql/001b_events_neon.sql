-- 001b_events_neon.sql — Neon events buffer table (public.user_book_events)
--
-- Re-derived from the LIVE Neon table on 2026-12-11 (project
-- solitary-grass-79887926, db neondb) because this file was referenced
-- by OWNER_STEPS.md:65-66 and job/ENCRYPTION_SPEC.md but was missing
-- from the repo. Columns, defaults, the event_type CHECK and the three
-- indexes below are copied from information_schema / pg_indexes /
-- pg_constraint on the live table — running this file on a fresh
-- database recreates that table exactly.
-- Idempotent: CREATE TABLE / INDEX IF NOT EXISTS.
-- No secret or token values here.

CREATE TABLE IF NOT EXISTS public.user_book_events (
  id         uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id    uuid NOT NULL,
  book_slug  text NOT NULL,
  book_id    uuid,
  event_type text NOT NULL CHECK (event_type = ANY (ARRAY['view'::text, 'like'::text, 'search'::text, 'download'::text, 'finish'::text])),
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS user_book_events_user_time_idx
  ON public.user_book_events (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS user_book_events_book_time_idx
  ON public.user_book_events (book_slug, created_at DESC);

CREATE INDEX IF NOT EXISTS user_book_events_type_time_idx
  ON public.user_book_events (event_type, created_at DESC);
