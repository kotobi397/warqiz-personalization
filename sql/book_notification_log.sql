-- Idempotency log for the daily Warqiz book notification (--book-of-day).
-- Reviewable copy; the job creates the table itself (CREATE TABLE IF NOT EXISTS).
-- One row per (day, user_id): a day is "sent" when >=1 row exists for it;
-- the day's pick (book_slug, style) is read back from the same log.
-- SEPARATE from personalization_send_log and app_update_send_log: the
-- 19:00 book notice neither consumes nor is suppressed by the 09:30
-- personalized 1/day budget.
CREATE TABLE IF NOT EXISTS public.book_notification_log (
  day date NOT NULL,
  user_id uuid NOT NULL,
  book_slug text NOT NULL,
  style text NOT NULL,
  title text NULL,
  sent_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (day, user_id)
);
CREATE INDEX IF NOT EXISTS book_notification_log_slug_idx ON public.book_notification_log (book_slug);
CREATE INDEX IF NOT EXISTS book_notification_log_day_idx ON public.book_notification_log (day);
