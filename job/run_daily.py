#!/usr/bin/env python3
"""run_daily.py — CLI entrypoint for the daily personalization job.

Pipeline:
    1. --download-catalog : fetch index + all shards from archive.org
                             (public GET, cached under job/cache/)
    2. --build-model      : TF-IDF content model over the catalog; writes
                             model.pkl (local cache) + similar-books.json
                             (public aggregate index) into --write-out
    3. --trending-from FILE: compute trending.json from an events JSON file
                             (list of {book_slug, event_type, created_at})
       --trending: same, but from live Neon events (the buffer)
    4. --recommend-for "slug1,slug2": print top-10 recommendations for a
                             test user history (in-memory only — never
                             written to archive.org)
       --recommend: per-user top-5 recommendations from Neon histories,
                             written to recommendations.json (used by
                             --notify; never uploaded to archive.org)
    5. --notify: one personalized FCM push per eligible user via
                             send_fcm_push() — enforces NOTIFICATION_POLICY.md
                             (1/user/day via the Neon send log, token +
                             30-day history, quiet hours 23:00-08:00
                             Africa/Casablanca, kill-switch)
    6e. --app-update: one FCM push per user on an OLDER Warqiz build when
                             a new version is live. archive.org metadata
                             (item warqiz-app-releases) is the source of
                             truth; the site /api/mobile/app-version
                             endpoint must agree, else the run aborts and
                             sends nothing. Exactly once per
                             (user_id, version_code, channel='app_update')
                             via the Neon app_update_send_log — separate
                             from the personalized 1/day budget. Quiet
                             hours 23:00-08:00 Africa/Casablanca and the
                             DISABLE_NOTIFICATIONS kill-switch apply;
                             --dry-run sends nothing. Triggered MANUALLY
                             (workflow_dispatch) right after the new APK
                             is verified live on archive.org — never on a
                             schedule. Test-only overrides --target-version
                             and --token-fixture REQUIRE --dry-run.
    6f. --book-of-day: one book FCM push per day at 19:00
                             Africa/Casablanca, from job/book_pool.json
                             (rotation via the Neon book_notification_log;
                             style rotates hook/question/challenge/
                             reminder/book_of_day). Exactly once per
                             (day, user_id); separate from the
                             personalized 1/day budget. Triggered by the
                             book-of-day-notify.yml workflow (schedule
                             18:00 UTC + manual dispatch); --dry-run
                             sends nothing. Test-only overrides
                             --book-date and --token-fixture REQUIRE
                             --dry-run.
    6. --upload            : PUT trending.json + similar-books.json.gz
                             (gzipped top-10 index; the plain 67 MB
                             similar-books.json is NOT uploaded anymore —
                             decision 2026-12-09, the app reads the .gz)
                             to archive.org item kotobi-xyz-data (needs S3
                             keys in env; refused without --dry-run's
                             opposite confirmation — see below)
    --dry-run             : build everything, print what WOULD be uploaded,
                             send nothing.

Notify step (--notify, as invoked by the workflow): IMPLEMENTED 2026-12-09 —
    --notify / --recommend / --trending flags added; the notify step uses
    send_fcm_push() below (X-FCM-Secret header from env) and enforces
    NOTIFICATION_POLICY.md (1/user/day via the Neon send log, token +
    30-day history, quiet hours, kill-switch) before calling it.

Supabase events (SUPERSEDED — owner decision 2026-12-09):
    Events live in NEON, not Supabase. Neon is the fast write buffer
    ("neon وسيط لانه به تخزن البيانات بسرعة وبعدها تحفض في archive دائم");
    archive.org is the permanent store; Neon rows are deleted ONLY after
    verified arrival in Archive. Supabase still holds fcm_tokens for FCM
    targeting — that part is unchanged.
    NEON_DATABASE_URL          Postgres connection string for the Neon
                               events buffer (env only, never in a file).
                               Table: public.user_book_events, columns
                               id, user_id, book_slug, book_id,
                               event_type, created_at
                               (ENCRYPTION_SPEC.md — confirmed).
                               The read path is documented by the parallel
                               worker in deploy/SECRETS.md.
    NEON_EVENTS_TABLE          default: public.user_book_events
    PERSONALIZATION_EVENTS_KEY 32-byte base64 AES-256-GCM key for the
                               encrypted events flush (env only).
  The GitHub Actions run installs the Postgres driver (psycopg2-binary);
  this VM does not have it, so a live Neon read here reports that
  honestly instead of pretending. TODAY: the Neon events table is being
  written by the 001b worker and does not exist yet, so there are ZERO
  real events; --trending-from is the only working trending input and a
  live fetch reports the empty state honestly instead of inventing data.

Encrypted events flush (owner decision 2026-12-09, ENCRYPTION_SPEC.md):
    --flush-events [--flush-day YYYY-MM-DD]
    reads that day's events STRAIGHT FROM NEON (snapshot columns id,
    user_id, book_slug, book_id, event_type, created_at), encrypts the
    whole JSONL file with AES-256-GCM (events_crypto.py, spec envelope
    base64(iv).base64(ct||tag), key from env), uploads to
    personalization/events/<day>.jsonl.enc, then (unless --dry-run)
    verifies by public GET (MD5) + decrypt + row count + id-list match.
    Empty day (0 rows): skipped entirely — no file, no delete. Neon rows
    for that day are deleted ONLY after verification, by the DECRYPTED
    id list. --flush-day defaults to yesterday (Africa/Casablanca).
    --prune-old-days runs the same chain for every Neon day older than
    90 days that still holds rows (spec step 8 — verified days only).
    --encrypt-events-from FILE --flush-day DATE is the older file-based
    variant of the same chain (manual backfill / tests); it also deletes
    only after verification, via --prune-neon-after-verify.

Examples:
    python3 run_daily.py --download-catalog --build-model --write-out out
    python3 run_daily.py --trending-from test_events_fixture.json --write-out out
    python3 run_daily.py --build-model --recommend-for "كتاب-اللص-والكلاب,كتاب-النبي" --write-out out
    python3 run_daily.py --download-catalog --build-model --trending-from events.json --write-out out --dry-run
    python3 run_daily.py --encrypt-events-from events-2026-12-09.json --flush-day 2026-12-09 --dry-run
"""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
import pickle
import re
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import catalog as catalog_mod
import content_model as cm
import trending as trending_mod
import archive_writer as aw

DEFAULT_CACHE = os.path.join(HERE, "cache")
DEFAULT_OUT = os.path.join(HERE, "out")
MODEL_FILE = os.path.join(HERE, "cache", "model.pkl")


def fetch_events_from_neon():
    """Read behavior events from the Neon buffer (Postgres).
    Env only: NEON_DATABASE_URL. The table name + read path are
    documented by the parallel worker in deploy/SECRETS.md.
    Returns (events, note). If env/driver/table is missing, returns
    ([], <honest note>) — never fabricated events."""
    url = os.environ.get("NEON_DATABASE_URL", "")
    table = os.environ.get("NEON_EVENTS_TABLE", "public.user_book_events")
    if not url:
        return [], ("Neon not configured (NEON_DATABASE_URL unset) — no "
                    "live events; the Neon events table is being written "
                    "by the 001b worker and does not exist yet, so real "
                    "trending is empty. Use --trending-from FILE.")
    try:
        import psycopg2
    except ImportError:
        return [], ("psycopg2 is not installed on this VM — the GitHub "
                    "Actions run installs psycopg2-binary; a live Neon "
                    "read cannot run here. Real trending is empty until "
                    "then. Use --trending-from FILE.")
    try:
        conn = psycopg2.connect(url)
        cur = conn.cursor()
        cur.execute(f"SELECT id, user_id, book_slug, book_id, event_type, "
                    f"created_at FROM {table} ORDER BY created_at, id "
                    f"LIMIT 100000")
        rows = cur.fetchall()
        conn.close()
        events = [{"id": r[0], "user_id": r[1], "book_slug": r[2],
                   "book_id": r[3], "event_type": r[4],
                   "created_at": r[5].isoformat() if hasattr(r[5], "isoformat") else str(r[5])}
                  for r in rows]
        return events, f"fetched {len(events)} events from Neon table {table}"
    except Exception as e:
        return [], (f"Neon fetch failed: {e} — the events table may not "
                    f"exist yet; real trending is empty. "
                    f"Use --trending-from FILE.")


def fetch_day_snapshot_from_neon(day):
    """Snapshot ONE day's events from Neon (ENCRYPTION_SPEC.md step 1).
    Date-range predicate exactly as the spec writes it:
    created_at >= 'YYYY-MM-DD' AND created_at < 'YYYY-MM-DD'::date + 1.
    Returns (rows, note). Rows are dicts with the spec columns, all ids
    str()'d (psycopg2 returns UUID objects, which json.dumps cannot
    serialize — and the verify gate compares string id lists).
    On missing env/driver/table/connection, returns ([], note) — never
    raises, never fabricates rows."""
    url = os.environ.get("NEON_DATABASE_URL", "")
    table = os.environ.get("NEON_EVENTS_TABLE", "public.user_book_events")
    if not url:
        return [], ("Neon not configured (NEON_DATABASE_URL unset) — "
                    "flush skipped, rows stay in Neon")
    try:
        import psycopg2
    except ImportError:
        return [], ("psycopg2 not installed — flush skipped (the GitHub "
                    "Actions run installs psycopg2-binary)")
    try:
        conn = psycopg2.connect(url)
        cur = conn.cursor()
        cur.execute(
            f"SELECT id, user_id, book_slug, book_id, event_type, "
            f"created_at FROM {table} "
            f"WHERE created_at >= %s AND created_at < %s::date + 1 "
            f"ORDER BY created_at, id",
            (day, day))
        rows = cur.fetchall()
        conn.close()
        events = [{"id": str(r[0]),
                   "user_id": str(r[1]) if r[1] is not None else None,
                   "book_slug": r[2],
                   "book_id": str(r[3]) if r[3] is not None else None,
                   "event_type": r[4],
                   "created_at": r[5].isoformat() if hasattr(r[5], "isoformat") else str(r[5])}
                  for r in rows]
        return events, f"{len(events)} rows for {day} in Neon table {table}"
    except Exception as e:
        return [], (f"Neon snapshot failed: {e} — flush skipped, rows "
                    f"stay in Neon")


def list_old_event_days(cutoff_days=90):
    """Distinct event days older than `cutoff_days` that still hold rows
    in Neon (candidates for the 90-day ceiling, spec step 8).
    Returns ([days], note)."""
    url = os.environ.get("NEON_DATABASE_URL", "")
    table = os.environ.get("NEON_EVENTS_TABLE", "public.user_book_events")
    if not url:
        return [], "Neon not configured — prune skipped"
    try:
        import psycopg2
    except ImportError:
        return [], "psycopg2 not installed — prune skipped"
    try:
        conn = psycopg2.connect(url)
        cur = conn.cursor()
        cur.execute(
            f"SELECT DISTINCT DATE(created_at) FROM {table} "
            f"WHERE created_at < now() - interval '{int(cutoff_days)} days' "
            f"ORDER BY 1")
        days = [r[0].isoformat() for r in cur.fetchall()]
        conn.close()
        return days, f"{len(days)} day(s) older than {cutoff_days}d with rows"
    except Exception as e:
        return [], f"old-days query failed: {e} — prune skipped"


def flush_day_from_neon(day, dry_run=False):
    """Full flush chain for one day, Neon-direct (ENCRYPTION_SPEC.md
    steps 1-7): snapshot Neon day -> encrypt whole JSONL (AES-256-GCM,
    spec envelope) -> PUT to personalization/events/<day>.jsonl.enc ->
    public-GET MD5 verify -> decrypt + row-count + id-list verify ->
    DELETE verified Neon rows only (by the DECRYPTED id list).
    Empty day: skipped entirely (no file, no delete). Any failure:
    rows stay in Neon, nothing is deleted, day is retried next run.
    In dry-run: encrypts with a random in-memory test key, describes
    the PUT, sends nothing, deletes nothing.
    Returns (status, note); status in {'skipped-empty',
    'skipped-no-neon', 'dry-run', 'verified', 'failed'}."""
    rows, note = fetch_day_snapshot_from_neon(day)
    print(f"  flush {day}: {note}")
    if not rows:
        if "failed" in note or "not configured" in note or "not installed" in note:
            return "skipped-no-neon", note
        print(f"  flush {day}: 0 rows — EMPTY DAY, skipped per spec "
              f"(no file, no delete)")
        return "skipped-empty", note
    flushed = aw.upload_encrypted_events(day, rows, dry_run=dry_run)
    if flushed is None:
        return "skipped-empty", "empty day"
    remote_key, blob_md5, n = flushed
    expected_ids = sorted(str(r["id"]) for r in rows
                          if r.get("id") is not None)
    if not expected_ids:
        print("  WARNING: Neon rows carry no 'id' — verification will be "
              "count-only, and count-only is NOT enough to delete.")
        expected_ids = None
    if dry_run:
        print("  dry-run — no verify, no delete (Neon rows kept)")
        return "dry-run", f"{n} rows, envelope md5 {blob_md5}"
    verified, _actual, got_ids = aw.verify_events_upload(
        remote_key, None, blob_md5, n, expected_ids)
    if not verified:
        print("  NOT VERIFIED — Neon rows are KEPT. Retry on a later run; "
              "never prune unverified days.")
        return "failed", f"verify failed for {day}"
    if not expected_ids or not got_ids:
        print("  VERIFIED by count but no id list — NOT deleting (spec "
              "step 6 requires the id-list match). Neon rows kept.")
        return "failed", f"no verified id list for {day}"
    import psycopg2  # installed in the Actions run, not here
    conn = psycopg2.connect(os.environ["NEON_DATABASE_URL"])
    try:
        # Delete by the DECRYPTED (verified) id list.
        aw.delete_verified_neon_rows(
            conn, day, got_ids, expected_ids,
            table=os.environ.get("NEON_EVENTS_TABLE",
                                 "public.user_book_events"))
    finally:
        conn.close()
    return "verified", f"deleted {n} verified rows for {day}"


def default_flush_day():
    """Yesterday's date in Africa/Casablanca — the last complete day.
    (The job runs 08:30 UTC = 09:30 Casablanca, so Casablanca-yesterday
    is also UTC-yesterday; the flush-day label is the Casablanca date.)"""
    return (casablanca_now() - timedelta(days=1)).date().isoformat()


def send_fcm_push(user_id, title, message, target_url="/", type_="personalized"):
    """Send ONE targeted FCM push via the deployed send-fcm-push function.

    Auth (2026-12-09): the function rejects every call without header
    X-FCM-Secret equal to the FCM_SHARED_SECRET Edge Function secret.
    The secret comes from env only (GitHub Actions secret FCM_SHARED_SECRET,
    see deploy/SECRETS.md) — never from a file, never printed in logs.
    This job sends one targeted call per user and NEVER sets send_to_all
    (NOTIFICATION_POLICY.md §3). The --notify step (not implemented yet)
    MUST call this helper and enforce the policy (1/user/day, token +
    recent activity, quiet hours, kill-switch) before calling it.
    Returns (ok, status, data)."""
    import urllib.request
    import urllib.error
    url = os.environ.get(
        "FCM_FUNCTION_URL",
        "https://gqkxdyuswwdxcphbzomu.supabase.co/functions/v1/send-fcm-push")
    secret = os.environ.get("FCM_SHARED_SECRET", "")
    if not secret:
        return False, 0, {"error": "FCM_SHARED_SECRET not configured"}
    body = json.dumps({"user_id": user_id, "title": title, "message": message,
                       "target_url": target_url, "type": type_}).encode()
    req = urllib.request.Request(url, data=body, method="POST", headers={
        "Content-Type": "application/json", "X-FCM-Secret": secret})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return True, r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        try:
            data = json.loads(e.read().decode())
        except Exception:
            data = {"error": f"HTTP {e.code}"}
        return False, e.code, data
    except Exception as e:
        return False, 0, {"error": str(e)}


# ---------------------------------------------------------------------------
# --trending / --recommend / --notify (workflow flags, built 2026-12-09)
# ---------------------------------------------------------------------------

CASABLANCA_TZ = "Africa/Casablanca"
SEND_LOG_TABLE = "public.personalization_send_log"


def casablanca_now():
    """Current time in Africa/Casablanca (zoneinfo; UTC+1 fallback).
    Morocco is UTC+1 outside Ramadan, so the fallback is only used when
    the tz database is unavailable."""
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo(CASABLANCA_TZ))
    except Exception:
        return datetime.now(timezone.utc) + timedelta(hours=1)


def in_quiet_hours(now=None):
    """True when Casablanca local time is 23:00-08:00 (policy §4)."""
    now = now or casablanca_now()
    return now.hour >= 23 or now.hour < 8


def fetch_active_token_users():
    """User ids with >=1 active FCM token (Supabase REST, service_role —
    the only key that can read other users' rows). Returns
    (set_of_user_ids, note). Env only; never logs keys."""
    url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")
    if not url or not key:
        return set(), ("Supabase service-role not configured "
                       "(SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY unset) — "
                       "no token check possible, no sends.")
    import urllib.request
    import urllib.error
    users = set()
    limit = 1000
    offset = 0
    try:
        while True:
            req_url = (f"{url}/rest/v1/fcm_tokens?select=user_id"
                       f"&is_active=eq.true&limit={limit}&offset={offset}")
            req = urllib.request.Request(req_url, method="GET", headers={
                "apikey": key, "Authorization": f"Bearer {key}",
                "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as r:
                rows = json.loads(r.read().decode())
            for row in rows:
                if row.get("user_id"):
                    users.add(str(row["user_id"]))
            if len(rows) < limit:
                break
            offset += limit
        return users, f"{len(users)} users with an active FCM token"
    except Exception as e:
        return set(), f"token fetch failed: {e} — no sends."


def user_histories(events, days=30, now=None):
    """Group Neon events by user: recent (<=days) view/like/finish/
    download slugs, most recent first, distinct (cap 50/user).
    Returns {user_id: [slug, ...]}. user_id values are str()'d
    (psycopg2 returns UUID objects)."""
    now = now or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=days)
    per_user = {}
    for ev in events:
        uid = str(ev.get("user_id") or "")
        slug = ev.get("book_slug") or ""
        if not uid or not slug:
            continue
        if ev.get("event_type") not in ("view", "like", "finish",
                                        "download"):
            continue
        try:
            ts = trending_mod.parse_ts(ev.get("created_at"))
        except Exception:
            continue
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        if ts < cutoff:
            continue
        per_user.setdefault(uid, []).append((ts, slug))
    out = {}
    for uid, pairs in per_user.items():
        pairs.sort(key=lambda p: p[0], reverse=True)
        seen = []
        for _ts, slug in pairs:
            if slug not in seen:
                seen.append(slug)
        out[uid] = seen[:50]
    return out


def build_user_recommendations(model, books_by_slug, events, n=5):
    """Per-user top-n recommendations from Neon histories.
    Returns [{user_id, history, recommendations:
    [{slug, title, author, score, reason, reason_title}]}]."""
    recs = []
    for uid, history in user_histories(events).items():
        top = cm.recommend_for_user(model, history, n=n)
        if not top:
            continue
        items = []
        for slug, score, reason in top:
            b = books_by_slug.get(slug, {})
            rb = books_by_slug.get(reason, {})
            items.append({"slug": slug, "title": b.get("title") or slug,
                          "author": b.get("author") or "",
                          "score": round(float(score), 3),
                          "reason": reason,
                          "reason_title": rb.get("title") or reason})
        recs.append({"user_id": uid, "history": history,
                     "recommendations": items})
    return recs


def send_log_conn():
    """Open a Neon connection for the 1/user/day send log (policy §1),
    creating the table if needed. Returns (conn, note) — conn is None
    when the log is unavailable; the caller then dedups in-run only
    and says so in the log."""
    url = os.environ.get("NEON_DATABASE_URL", "")
    if not url:
        return None, "NEON_DATABASE_URL unset — cross-run dedup unavailable"
    try:
        import psycopg2
    except ImportError:
        return None, "psycopg2 not installed — cross-run dedup unavailable"
    try:
        conn = psycopg2.connect(url)
        cur = conn.cursor()
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {SEND_LOG_TABLE} ("
            "user_id uuid NOT NULL, day date NOT NULL, "
            "book_slug text NOT NULL, title text NULL, "
            "sent_at timestamptz NOT NULL DEFAULT now(), "
            "PRIMARY KEY (user_id, day))")
        cur.execute(
            "CREATE INDEX IF NOT EXISTS personalization_send_log_day_idx "
            f"ON {SEND_LOG_TABLE} (day)")
        conn.commit()
        return conn, "send log ready"
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        return None, f"send-log setup failed: {e}"


def run_notify(args, books_by_slug, model, events, recommendations):
    """--notify: one personalized push per eligible user (policy §1-§8).
    Kill-switch, quiet hours and --dry-run all mean compute + log, send
    zero. Writes job/logs/notify-<Casablanca-date>.json (policy §8)."""
    today = casablanca_now().date()
    log_dir = os.path.join(HERE, "logs")
    os.makedirs(log_dir, exist_ok=True)
    log_path = os.path.join(log_dir, f"notify-{today.isoformat()}.json")
    summary = {"date": today.isoformat(), "considered": 0, "eligible": 0,
               "sent": 0, "failed": 0, "would_send": 0, "skipped": {},
               "sends": [], "kill_switch": False, "quiet_hours": False,
               "dry_run": bool(args.dry_run)}

    def skip(reason):
        summary["skipped"][reason] = summary["skipped"].get(reason, 0) + 1

    if os.environ.get("DISABLE_NOTIFICATIONS", "").lower() == "true":
        summary["kill_switch"] = True
        print("  kill-switch DISABLE_NOTIFICATIONS=true — sending nothing")
    if in_quiet_hours():
        summary["quiet_hours"] = True
        print(f"  quiet hours in Casablanca "
              f"({casablanca_now().strftime('%H:%M')}) — sending nothing")
    if recommendations is None:
        rec_path = os.path.join(args.write_out, "recommendations.json")
        if os.path.exists(rec_path):
            with open(rec_path, encoding="utf-8") as f:
                recommendations = json.load(f).get("users", [])
            print(f"  loaded {len(recommendations)} users from {rec_path}")
        else:
            recommendations = build_user_recommendations(
                model, books_by_slug, events)
            print(f"  built {len(recommendations)} users in-memory")
    summary["considered"] = len(recommendations)
    token_users, token_note = fetch_active_token_users()
    print(f"  tokens: {token_note}")
    conn, log_note = send_log_conn()
    print(f"  send log: {log_note}")
    sent_today = set()
    if conn is not None:
        cur = conn.cursor()
        cur.execute(f"SELECT user_id FROM {SEND_LOG_TABLE} WHERE day = %s",
                    (today.isoformat(),))
        sent_today = {str(r[0]) for r in cur.fetchall()}
    can_send = (not summary["kill_switch"] and not summary["quiet_hours"]
                and not args.dry_run)
    for rec in recommendations:
        uid = rec["user_id"]
        if uid not in token_users:
            skip("no_active_token")
            continue
        if uid in sent_today:
            skip("already_sent_today")
            continue
        items = rec.get("recommendations") or []
        if not items:
            skip("no_recommendation")
            continue
        top = items[0]
        title = "كتاب قد يعجبك"
        body = f"«{top['title']}» — لأنك قرأت «{top['reason_title']}»"
        target = f"/book/{top['slug']}"
        summary["eligible"] += 1
        if not can_send:
            summary["would_send"] += 1
            summary["sends"].append({"user_id": uid, "slug": top["slug"],
                                      "title": title, "body": body,
                                      "target_url": target,
                                      "mode": "would-send"})
            continue
        ok, status, data = send_fcm_push(uid, title, body, target,
                                         "personalized")
        entry = {"user_id": uid, "slug": top["slug"], "title": title,
                 "body": body, "target_url": target,
                 "ok": ok, "status": status, "response": data}
        summary["sends"].append(entry)
        if ok and isinstance(data, dict) and data.get("sent", 0) >= 1:
            summary["sent"] += 1
            if conn is not None:
                cur = conn.cursor()
                cur.execute(
                    f"INSERT INTO {SEND_LOG_TABLE} "
                    "(user_id, day, book_slug, title) "
                    "VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (user_id, day) DO NOTHING",
                    (uid, today.isoformat(), top["slug"], top["title"]))
                conn.commit()
        else:
            summary["failed"] += 1
    if conn is not None:
        conn.close()
    with open(log_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(f"== notify: considered={summary['considered']} "
          f"eligible={summary['eligible']} sent={summary['sent']} "
          f"failed={summary['failed']} "
          f"would_send={summary['would_send']} "
          f"skipped={summary['skipped']} -> {log_path}")
    return summary


# ---------------------------------------------------------------------------
# --app-update (Warqiz +25 update notification, built 2026-12-09)
# ---------------------------------------------------------------------------
# One FCM push per user on an OLDER build when a new Warqiz version is
# live. Mechanism (Option D — see
# ~/workspace/work/update-notification-20261209/SERVER.md):
# the GitHub job already holds SUPABASE_SERVICE_ROLE_KEY, so it can
# enumerate fcm_tokens server-side, and the live re-probe (2026-12-09
# 23:05 UTC) proved send-fcm-push enforces the X-FCM-Secret header
# (401 {"error":"unauthorized"} without it). No new Edge Function, no
# new secret, no new deploy is needed for the sender.
#
# Rules (all fail closed — a run that cannot prove a rule holds for a
# user skips that user; a run that cannot prove the release state
# aborts and sends nothing):
#   * Source of truth: archive.org metadata for item
#     warqiz-app-releases (highest warqiz-<name>-<code>.apk).
#     The site endpoint /api/mobile/app-version must agree on BOTH
#     versionName and versionCode; disagreement (or an unreadable
#     endpoint) aborts the run with exit code 3, zero sends.
#   * Targeting: active tokens only; parse the installed build code
#     from user_agent "warqiz-android/<version>+<build>". Unknown /
#     missing / malformed user_agent = SKIP ("unknown_version") —
#     never guess, never spam a user whose build is unknown.
#     One targeted send_fcm_push call per user_id (never
#     send_to_all — that would also hit web tokens).
#   * Idempotency: Neon table public.app_update_send_log, key
#     (user_id, version_code, channel='app_update'), checked BEFORE
#     sending, inserted only after a send with sent >= 1. This log
#     is SEPARATE from personalization_send_log: an update notice
#     neither consumes nor is suppressed by the personalized 1/day
#     budget. If the Neon log is unavailable and this is a real
#     (non-dry-run) run, the run aborts — exactly-once-per-version
#     is the core guarantee and must not be guessed at.
#   * Quiet hours 23:00-08:00 Africa/Casablanca: drop, don't queue.
#   * Kill-switch: DISABLE_NOTIFICATIONS=true (shared with the
#     personalized channel — one switch pauses all pushes).
#   * Copy (Fusha): the +24 build has NO update-tap handler
#     (push_service.dart handleMessageData only handles /book/<slug>;
#     a /app/update tap is a no-op), so the body must NOT say
#     "tap the notification" — it directs the user to Settings →
#     «التحقق من وجود تحديث». target_url "/app/update" is still
#     sent so a future build with the handler deep-links correctly.
#   * Trigger: MANUAL only (workflow_dispatch), run right after the
#     new APK is verified live on archive.org. Never scheduled.
#   * Test-only overrides --target-version / --token-fixture REQUIRE
#     --dry-run (enforced below); they can never send for real.

APP_UPDATE_CHANNEL = "app_update"
APP_UPDATE_LOG_TABLE = "public.app_update_send_log"
APP_UPDATE_TARGET_URL = "/app/update"
APP_UPDATE_ARCHIVE_METADATA_URL = (
    "https://archive.org/metadata/warqiz-app-releases")
APP_UPDATE_ENDPOINT_URL = "https://kotobi.xyz/api/mobile/app-version"
APP_UPDATE_TITLE = "تحديث جديد لتطبيق ورقيز"


def parse_app_version_string(s):
    """Parse "1.7.3+25" -> ("1.7.3", 25). Returns (None, None) on bad
    input — never raise on operator input."""
    if not s or not isinstance(s, str):
        return None, None
    m = re.match(r"^\s*(\d+\.\d+\.\d+)\+(\d+)\s*$", s.strip())
    if not m:
        return None, None
    return m.group(1), int(m.group(2))


def parse_warqiz_build(user_agent):
    """Installed build code from a token row's user_agent, e.g.
    "warqiz-android/1.7.3+24" -> 24. Returns None for missing /
    malformed agents (caller treats None as SKIP, never as 0)."""
    if not user_agent or not isinstance(user_agent, str):
        return None
    m = re.search(r"warqiz-android/[0-9][0-9.]*\+(\d+)",
                  user_agent.strip())
    if not m:
        return None
    try:
        return int(m.group(1))
    except ValueError:
        return None


def _get_json_with_retry(url, headers, attempts=3):
    """GET + json.loads with a short retry: the site endpoint sits
    behind Cloudflare and a plain urllib read occasionally dies with
    IncompleteRead mid-body (seen live 2026-12-09). A transient read
    failure must not, by itself, abort a release run — retry first,
    fail only if all attempts fail."""
    import urllib.request
    import urllib.error
    last = None
    for i in range(attempts):
        try:
            with urllib.request.urlopen(
                    urllib.request.Request(url, method="GET",
                                           headers=headers),
                    timeout=30) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            last = e
            if i + 1 < attempts:
                time.sleep(2)
    raise last


def fetch_latest_app_version():
    """Latest live Warqiz version from BOTH sources.
    Returns (version_name, code, agrees, note). agrees is True only
    when archive.org metadata AND the site endpoint report the same
    versionName + versionCode. Any fetch/parse failure -> agrees
    False (caller aborts, sends nothing)."""
    import re as _re
    arch_name, arch_code, arch_note = None, None, ""
    # A plain urllib User-Agent gets a 403 from the site's Cloudflare
    # front (seen live 2026-12-09); identify the job honestly.
    _headers = {"User-Agent": "warqiz-personalization-job/1.0 "
                              "(+https://kotobi.xyz)"}
    try:
        meta = _get_json_with_retry(APP_UPDATE_ARCHIVE_METADATA_URL,
                                    _headers)
        best = None
        for f in meta.get("files", []) or []:
            m = _re.match(r"^warqiz-(\d+\.\d+\.\d+)-(\d+)\.apk$",
                          f.get("name") or "")
            if m and (best is None or int(m.group(2)) > best[1]):
                best = (m.group(1), int(m.group(2)))
        if best is None:
            arch_note = "archive.org metadata has no warqiz-*.apk file"
        else:
            arch_name, arch_code = best
            arch_note = (f"archive.org latest warqiz-{arch_name}-"
                         f"{arch_code}.apk")
    except Exception as e:
        arch_note = f"archive.org metadata fetch failed: {e}"
    ep_name, ep_code, ep_note = None, None, ""
    try:
        data = _get_json_with_retry(APP_UPDATE_ENDPOINT_URL, _headers)
        if not data.get("ok"):
            ep_note = f"endpoint returned ok={data.get('ok')!r}"
        else:
            ep_name, ep_code = (str(data.get("versionName")),
                                int(data.get("versionCode")))
            ep_note = f"endpoint reports {ep_name}+{ep_code}"
    except Exception as e:
        ep_note = f"endpoint fetch failed: {e}"
    note = f"{arch_note}; {ep_note}"
    if arch_code is None or ep_code is None:
        return arch_name, arch_code, False, note
    if arch_name != ep_name or arch_code != ep_code:
        return arch_name, arch_code, False, note + " — DISAGREE"
    return arch_name, arch_code, True, note


def fetch_app_token_users():
    """{user_id: installed_build_or_None} for every user with >=1
    active FCM token (Supabase REST, service_role — the only key
    that can read other users' rows). A user with several tokens /
    devices maps to their LOWEST parsed build (if any token proves
    an older build, the user is still on it somewhere); tokens with
    an unparseable agent contribute None, not a build. Returns
    (mapping, note)."""
    url = os.environ.get("SUPABASE_URL", "").rstrip("/")
    key = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "")
    if not url or not key:
        return {}, ("Supabase service-role not configured "
                    "(SUPABASE_URL / SUPABASE_SERVICE_ROLE_KEY unset) — "
                    "no token check possible, no sends.")
    import urllib.request
    import urllib.error
    per_user = {}
    rows_seen = 0
    limit = 1000
    offset = 0
    try:
        while True:
            req_url = (f"{url}/rest/v1/fcm_tokens"
                       f"?select=user_id,user_agent"
                       f"&is_active=eq.true&limit={limit}&offset={offset}")
            req = urllib.request.Request(req_url, method="GET", headers={
                "apikey": key, "Authorization": f"Bearer {key}",
                "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=30) as r:
                rows = json.loads(r.read().decode())
            rows_seen += len(rows)
            for row in rows:
                uid = str(row.get("user_id") or "")
                if not uid:
                    continue
                build = parse_warqiz_build(row.get("user_agent"))
                if uid not in per_user:
                    per_user[uid] = build
                elif build is not None and (per_user[uid] is None
                                            or build < per_user[uid]):
                    per_user[uid] = build
            if len(rows) < limit:
                break
            offset += limit
        return per_user, (f"{len(per_user)} users / {rows_seen} active "
                          f"token rows")
    except Exception as e:
        return {}, f"token fetch failed: {e} — no sends."


def app_update_log_conn():
    """Open a Neon connection for the per-version send log, creating
    the table if needed. Returns (conn, note) — conn is None when the
    log is unavailable; the caller then ABORTS a real run (fail
    closed) and only dry-runs with in-run dedup."""
    url = os.environ.get("NEON_DATABASE_URL", "")
    if not url:
        return None, "NEON_DATABASE_URL unset — cross-run dedup unavailable"
    try:
        import psycopg2
    except ImportError:
        return None, "psycopg2 not installed — cross-run dedup unavailable"
    try:
        conn = psycopg2.connect(url)
        cur = conn.cursor()
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {APP_UPDATE_LOG_TABLE} ("
            "user_id uuid NOT NULL, "
            "version_code int NOT NULL, "
            "channel text NOT NULL DEFAULT 'app_update', "
            "sent_at timestamptz NOT NULL DEFAULT now(), "
            "PRIMARY KEY (user_id, version_code, channel))")
        cur.execute(
            "CREATE INDEX IF NOT EXISTS app_update_send_log_version_idx "
            f"ON {APP_UPDATE_LOG_TABLE} (version_code)")
        conn.commit()
        return conn, "app-update send log ready"
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        return None, f"app-update send-log setup failed: {e}"


def run_app_update(args):
    """--app-update: notify users on older builds about a new live
    version. Returns an exit code (0 = done, 3 = aborted, sent
    nothing). Writes job/logs/app-update-<Casablanca-date>-<code>.json
    (policy §8 shape: considered / eligible / skipped with reasons /
    sends with send-fcm-push responses)."""
    import re as _re
    today = casablanca_now().date()
    log_dir = os.path.join(HERE, "logs")
    os.makedirs(log_dir, exist_ok=True)
    summary = {"channel": APP_UPDATE_CHANNEL, "date": today.isoformat(),
               "latest_version": None, "latest_code": None,
               "version_sources_agree": None, "version_note": "",
               "considered": 0, "eligible": 0, "sent": 0, "failed": 0,
               "would_send": 0, "skipped": {}, "sends": [],
               "kill_switch": False, "quiet_hours": False,
               "dry_run": bool(args.dry_run), "aborted": None}

    def skip(reason):
        summary["skipped"][reason] = summary["skipped"].get(reason, 0) + 1

    def finish(code):
        code_str = summary["latest_code"]
        tag = f"-{code_str}" if code_str is not None else ""
        log_path = os.path.join(
            log_dir, f"app-update-{today.isoformat()}{tag}.json")
        with open(log_path, "w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
        print(f"== app-update: considered={summary['considered']} "
              f"eligible={summary['eligible']} sent={summary['sent']} "
              f"failed={summary['failed']} "
              f"would_send={summary['would_send']} "
              f"skipped={summary['skipped']} "
              f"aborted={summary['aborted']} -> {log_path}")
        return code

    # Test-only overrides can never send for real.
    if (getattr(args, "target_version", None)
            or getattr(args, "token_fixture", None)) and not args.dry_run:
        summary["aborted"] = ("--target-version / --token-fixture are "
                              "test-only and require --dry-run")
        print(f"  ABORT: {summary['aborted']}")
        return finish(2)

    if os.environ.get("DISABLE_NOTIFICATIONS", "").lower() == "true":
        summary["kill_switch"] = True
        summary["aborted"] = "kill-switch DISABLE_NOTIFICATIONS=true"
        print("  kill-switch DISABLE_NOTIFICATIONS=true — sending nothing")
        return finish(0)
    if in_quiet_hours():
        summary["quiet_hours"] = True
        summary["aborted"] = ("quiet hours in Casablanca "
                              f"({casablanca_now().strftime('%H:%M')}) — "
                              "dropped, not queued; re-run after 08:00")
        print(f"  quiet hours in Casablanca "
              f"({casablanca_now().strftime('%H:%M')}) — sending nothing")
        return finish(0)

    # Latest live version: archive.org is the source of truth, the
    # site endpoint must agree — unless a test override is given
    # (dry-run only, enforced above).
    override = getattr(args, "target_version", None)
    if override:
        name, code = parse_app_version_string(override)
        if code is None:
            summary["aborted"] = (f"bad --target-version {override!r} "
                                  "(want NAME+CODE, e.g. 1.7.3+25)")
            print(f"  ABORT: {summary['aborted']}")
            return finish(2)
        summary["latest_version"], summary["latest_code"] = name, code
        summary["version_sources_agree"] = None
        summary["version_note"] = (f"test override {name}+{code} "
                                   "(live sources not consulted)")
        print(f"  latest (test override): {name}+{code}")
    else:
        name, code, agrees, note = fetch_latest_app_version()
        summary["latest_version"], summary["latest_code"] = name, code
        summary["version_sources_agree"] = agrees
        summary["version_note"] = note
        print(f"  latest: {note}")
        if not agrees:
            summary["aborted"] = ("version sources disagree or "
                                  "unreadable — release state unverified, "
                                  "sending nothing")
            print(f"  ABORT: {summary['aborted']}")
            return finish(3)

    # Recipients: live service-role token read, or a test fixture.
    fixture = getattr(args, "token_fixture", None)
    if fixture:
        try:
            with open(fixture, encoding="utf-8") as f:
                rows = json.load(f)
            per_user = {}
            for row in rows:
                uid = str(row.get("user_id") or "")
                if not uid:
                    continue
                build = parse_warqiz_build(row.get("user_agent"))
                if uid not in per_user:
                    per_user[uid] = build
                elif build is not None and (per_user[uid] is None
                                            or build < per_user[uid]):
                    per_user[uid] = build
            token_note = (f"fixture {fixture}: {len(per_user)} users")
        except Exception as e:
            summary["aborted"] = f"token fixture unreadable: {e}"
            print(f"  ABORT: {summary['aborted']}")
            return finish(2)
    else:
        per_user, token_note = fetch_app_token_users()
    print(f"  tokens: {token_note}")
    if not per_user and not fixture:
        summary["aborted"] = "no active-token users found — sending nothing"
        print(f"  ABORT: {summary['aborted']}")
        return finish(0)

    # Idempotency log (checked BEFORE any send). A real run without
    # the log aborts — exactly-once-per-version must not be guessed.
    conn, log_note = (None, "fixture/dry-run: log not opened")
    if not fixture:
        conn, log_note = app_update_log_conn()
    print(f"  send log: {log_note}")
    already = set()
    if conn is not None:
        cur = conn.cursor()
        cur.execute(f"SELECT user_id FROM {APP_UPDATE_LOG_TABLE} "
                    "WHERE version_code = %s AND channel = %s",
                    (summary["latest_code"], APP_UPDATE_CHANNEL))
        already = {str(r[0]) for r in cur.fetchall()}
        print(f"  already notified for +{summary['latest_code']}: "
              f"{len(already)} users")
    elif not args.dry_run:
        summary["aborted"] = ("app-update send log unavailable — "
                              "refusing to send without idempotency "
                              "(see log note above)")
        print(f"  ABORT: {summary['aborted']}")
        return finish(3)

    title = APP_UPDATE_TITLE
    body = (f"الإصدار {summary['latest_version']}"
            f"+{summary['latest_code']} متاح الآن. افتح الإعدادات ثم "
            f"اضغط «التحقق من وجود تحديث» لتثبيته.")
    can_send = not args.dry_run
    summary["considered"] = len(per_user)
    for uid in sorted(per_user):
        installed = per_user[uid]
        if installed is None:
            skip("unknown_version")
            continue
        if installed >= summary["latest_code"]:
            skip("up_to_date")
            continue
        if uid in already:
            skip("already_notified")
            continue
        summary["eligible"] += 1
        entry = {"user_id": uid,
                 "installed_build": installed,
                 "latest_code": summary["latest_code"],
                 "title": title, "body": body,
                 "target_url": APP_UPDATE_TARGET_URL}
        if not can_send:
            summary["would_send"] += 1
            summary["sends"].append({**entry, "mode": "would-send"})
            continue
        ok, status, data = send_fcm_push(uid, title, body,
                                         APP_UPDATE_TARGET_URL, "app_update")
        entry = {**entry, "ok": ok, "status": status, "response": data}
        summary["sends"].append(entry)
        if ok and isinstance(data, dict) and data.get("sent", 0) >= 1:
            summary["sent"] += 1
            if conn is not None:
                cur = conn.cursor()
                cur.execute(
                    f"INSERT INTO {APP_UPDATE_LOG_TABLE} "
                    "(user_id, version_code, channel) "
                    "VALUES (%s, %s, %s) "
                    "ON CONFLICT (user_id, version_code, channel) "
                    "DO NOTHING",
                    (uid, summary["latest_code"], APP_UPDATE_CHANNEL))
                conn.commit()
        else:
            summary["failed"] += 1
    if conn is not None:
        conn.close()
    return finish(0)


# ---------------------------------------------------------------------------
# --book-of-day (Warqiz daily book notification, built 2026-12-10)
# ---------------------------------------------------------------------------
# Owner order 2026-12-10 («مرة فالنهار» at 19:00 Africa/Casablanca):
# ONE book push per day, in Warqiz's own style with varied slogans
# (never a copy of Abjjad — decision 2026-12-10, examples approved).
# Rules (all fail closed — a run that cannot prove a rule holds for a
# user skips that user; a run that cannot prove the day is unsent
# aborts and sends nothing):
#   * Book: job/book_pool.json — curated pool of real kotobi.xyz books
#     (every slug verified live against the site). One book per day;
#     rotation is oldest-unsent-first via the Neon log, so no book
#     repeats until the whole pool has been sent.
#   * Style: rotates through hook / question / challenge / reminder /
#     book_of_day (plus new_arrival only for pool entries flagged
#     is_new) — never the same style two days in a row (the last SENT
#     style is read from the log; the rotation advances past it).
#   * Copy (Fusha): rendered from the pool entry (title, author, hook,
#     hook_body, question, hero) by per-style templates. Never invent
#     a quote from a book. No fake urgency, no fake discounts, no
#     fake deadlines.
#   * Targeting: Android app tokens only — a user is eligible only
#     when at least one active token has a parseable
#     warqiz-android/<version>+<build> user_agent (same parse as
#     --app-update; web/unknown agents are skipped as
#     "unknown_version"). One targeted send_fcm_push call per
#     user_id, never send_to_all.
#   * Tap: target_url "/book/<slug>" -> data.url
#     https://kotobi.xyz/book/<slug>, which the app routes IN-APP
#     (PushService.handleMessageData -> onBookSlugTap ->
#     BookDetailScreen; no browser from any tap path). A web token
#     that still receives it (user with both Android + web tokens)
#     lands on the book's real web page — the correct fallback.
#   * Idempotency: Neon table public.book_notification_log, key
#     (day, user_id), checked BEFORE sending; the day's pick
#     (book_slug, style) is read from the same log. A real run
#     without the log aborts (fail closed). This log is SEPARATE
#     from personalization_send_log and app_update_send_log: the
#     19:00 book notice neither consumes nor is suppressed by the
#     09:30 personalized 1/day budget. NOTE: users therefore receive
#     TWO pushes a day (09:30 personalized + 19:00 book) — the
#     owner's explicit "once a day" decision for this channel.
#   * Quiet hours 23:00-08:00 Africa/Casablanca: drop, don't queue.
#     19:00 is outside quiet hours. Kill-switch
#     DISABLE_NOTIFICATIONS=true (shared — one switch pauses all
#     pushes).
#   * Trigger: GitHub Actions workflow book-of-day-notify.yml,
#     schedule 18:00 UTC (= 19:00 Casablanca in winter; same
#     fixed-UTC convention as daily-personalization.yml) +
#     workflow_dispatch (dry_run defaults true). The workflow holds
#     all secrets; no secret value ever lives in this repo or in
#     the job log.
#   * Test-only overrides --book-date / --token-fixture REQUIRE
#     --dry-run (enforced below); they can never send for real.

BOOK_CHANNEL = "book_of_day"
BOOK_LOG_TABLE = "public.book_notification_log"
BOOK_POOL_NAME = "book_pool.json"
BOOK_STYLES = ["hook", "question", "challenge", "reminder", "book_of_day"]
BOOK_TYPE = "book_of_day"


def load_book_pool(pool_path=None):
    """Load job/book_pool.json -> list of entries. Returns (pool, note).
    An entry: {slug, title, author, hook, hook_body, question, hero?,
    is_new?}. Never raises on a bad file — the caller aborts with the
    note instead."""
    path = pool_path or os.path.join(HERE, BOOK_POOL_NAME)
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        pool = data.get("books") if isinstance(data, dict) else data
        if not isinstance(pool, list) or not pool:
            return [], f"book pool {path} is empty or malformed"
        good = []
        for e in pool:
            if (isinstance(e, dict) and e.get("slug") and e.get("title")
                    and e.get("hook")):
                good.append(e)
        if not good:
            return [], f"book pool {path} has no usable entries"
        return good, f"{len(good)} books in pool {path}"
    except Exception as e:
        return [], f"book pool unreadable ({path}): {e}"


def render_book_notification(entry, style):
    """(title, body, target_url) for a pool entry + style, in Fusha.
    Only pool fields are used — no invented quotes, no fake urgency,
    no fake discounts, no fake deadlines."""
    title = entry["title"]
    author = entry.get("author") or ""
    slug = entry["slug"]
    hook = entry["hook"]
    target = f"/book/{slug}"
    if style == "hook":
        body = (f"«{title}» بانتظارك — "
                f"{entry.get('hook_body') or 'افتح أول صفحة.'}")
        return hook, body, target
    if style == "question":
        q = entry.get("question") or hook
        return (q, f"«{title}» لـ {author} — افتح الكتاب واعرف الجواب.",
                target)
    if style == "challenge":
        hero = entry.get("hero") or ""
        if hero:
            body = (f"{hero} ينتظرك في «{title}» — "
                    f"أكمل من حيث توقفت.")
        else:
            body = f"«{title}» بانتظارك — أكمل من حيث توقفت."
        return "عشر صفحات الليلة تكفي لتغيّر مزاجك 📖", body, target
    if style == "reminder":
        return ("كتابك ينتظرك حيث توقفت 📖",
                f"«{title}» — صفحة واحدة اليوم خير من لا شيء.", target)
    if style == "new_arrival":
        return f"وصل حديثاً: {title} — {author}", hook, target
    # book_of_day (default)
    return f"كتاب اليوم: {title} — {author}", hook, target


def pick_book_of_day(pool, today, sent_slugs, last_style):
    """(entry, style) for a date. Rotation: first pool entry whose
    slug was never sent; when every slug was sent, start over from
    the top of the pool (oldest-first by pool order). Style rotates
    by day ordinal and advances past the last SENT style, so two
    consecutive sends never share a style."""
    remaining = [e for e in pool if e["slug"] not in sent_slugs]
    entry = remaining[0] if remaining else pool[0]
    styles = list(BOOK_STYLES)
    if entry.get("is_new"):
        styles = styles + ["new_arrival"]
    idx = today.toordinal() % len(styles)
    style = styles[idx]
    if last_style and style == last_style:
        style = styles[(idx + 1) % len(styles)]
    return entry, style


def book_log_conn():
    """Open a Neon connection for the daily book log, creating the
    table if needed. Returns (conn, note) — conn is None when the
    log is unavailable; the caller then ABORTS a real run (fail
    closed) and only dry-runs with in-run dedup."""
    url = os.environ.get("NEON_DATABASE_URL", "")
    if not url:
        return None, "NEON_DATABASE_URL unset — cross-run dedup unavailable"
    try:
        import psycopg2
    except ImportError:
        return None, "psycopg2 not installed — cross-run dedup unavailable"
    try:
        conn = psycopg2.connect(url)
        cur = conn.cursor()
        cur.execute(
            f"CREATE TABLE IF NOT EXISTS {BOOK_LOG_TABLE} ("
            "day date NOT NULL, "
            "user_id uuid NOT NULL, "
            "book_slug text NOT NULL, "
            "style text NOT NULL, "
            "title text NULL, "
            "sent_at timestamptz NOT NULL DEFAULT now(), "
            "PRIMARY KEY (day, user_id))")
        cur.execute(
            "CREATE INDEX IF NOT EXISTS book_notification_log_slug_idx "
            f"ON {BOOK_LOG_TABLE} (book_slug)")
        cur.execute(
            "CREATE INDEX IF NOT EXISTS book_notification_log_day_idx "
            f"ON {BOOK_LOG_TABLE} (day)")
        conn.commit()
        return conn, "book send log ready"
    except Exception as e:
        try:
            conn.rollback()
        except Exception:
            pass
        return None, f"book send-log setup failed: {e}"


def run_book_of_day(args):
    """--book-of-day: one book push per eligible Android user.
    Returns an exit code (0 = done, 2 = bad test override, 3 =
    aborted, sent nothing). Writes
    job/logs/book-of-day-<Casablanca-date>.json (considered /
    eligible / skipped with reasons / sends with send-fcm-push
    responses)."""
    if getattr(args, "book_date", None):
        try:
            today = datetime.strptime(
                args.book_date, "%Y-%m-%d").date()
        except Exception:
            print(f"  ABORT: bad --book-date {args.book_date!r} "
                  f"(want YYYY-MM-DD)")
            return 2
    else:
        today = casablanca_now().date()
    log_dir = os.path.join(HERE, "logs")
    os.makedirs(log_dir, exist_ok=True)
    summary = {"channel": BOOK_CHANNEL, "date": today.isoformat(),
               "book_slug": None, "book_title": None, "style": None,
               "considered": 0, "eligible": 0, "sent": 0, "failed": 0,
               "would_send": 0, "skipped": {}, "sends": [],
               "kill_switch": False, "quiet_hours": False,
               "dry_run": bool(args.dry_run), "aborted": None}

    def skip(reason):
        summary["skipped"][reason] = summary["skipped"].get(reason, 0) + 1

    def finish(code):
        log_path = os.path.join(
            log_dir, f"book-of-day-{today.isoformat()}.json")
        with open(log_path, "w", encoding="utf-8") as f:
            json.dump(summary, f, ensure_ascii=False, indent=2)
        print(f"== book-of-day: date={summary['date']} "
              f"book={summary['book_slug']} style={summary['style']} "
              f"considered={summary['considered']} "
              f"eligible={summary['eligible']} sent={summary['sent']} "
              f"failed={summary['failed']} "
              f"would_send={summary['would_send']} "
              f"skipped={summary['skipped']} "
              f"aborted={summary['aborted']} -> {log_path}")
        return code

    # Test-only overrides can never send for real.
    if (getattr(args, "book_date", None)
            or getattr(args, "token_fixture", None)) and not args.dry_run:
        summary["aborted"] = ("--book-date / --token-fixture are "
                              "test-only and require --dry-run")
        print(f"  ABORT: {summary['aborted']}")
        return finish(2)

    if os.environ.get("DISABLE_NOTIFICATIONS", "").lower() == "true":
        summary["kill_switch"] = True
        summary["aborted"] = "kill-switch DISABLE_NOTIFICATIONS=true"
        print("  kill-switch DISABLE_NOTIFICATIONS=true — sending nothing")
        return finish(0)
    if in_quiet_hours():
        summary["quiet_hours"] = True
        summary["aborted"] = (f"quiet hours in Casablanca "
                              f"({casablanca_now().strftime('%H:%M')}) — "
                              f"dropped, not queued")
        print(f"  quiet hours in Casablanca "
              f"({casablanca_now().strftime('%H:%M')}) — sending nothing")
        return finish(0)

    pool, pool_note = load_book_pool(getattr(args, "book_pool", None))
    print(f"  pool: {pool_note}")
    if not pool:
        summary["aborted"] = f"book pool unavailable: {pool_note}"
        print(f"  ABORT: {summary['aborted']}")
        return finish(3)

    # Recipients: live service-role token read, or a test fixture.
    fixture = getattr(args, "token_fixture", None)
    if fixture:
        try:
            with open(fixture, encoding="utf-8") as f:
                rows = json.load(f)
            per_user = {}
            for row in rows:
                uid = str(row.get("user_id") or "")
                if not uid:
                    continue
                build = parse_warqiz_build(row.get("user_agent"))
                if uid not in per_user:
                    per_user[uid] = build
                elif build is not None and (per_user[uid] is None
                                            or build < per_user[uid]):
                    per_user[uid] = build
            token_note = f"fixture {fixture}: {len(per_user)} users"
        except Exception as e:
            summary["aborted"] = f"token fixture unreadable: {e}"
            print(f"  ABORT: {summary['aborted']}")
            return finish(2)
    else:
        per_user, token_note = fetch_app_token_users()
    print(f"  tokens: {token_note}")
    if not per_user and not fixture:
        summary["aborted"] = "no active-token users found — sending nothing"
        print(f"  ABORT: {summary['aborted']}")
        return finish(0)

    # Idempotency log (checked BEFORE any send). A real run without
    # the log aborts — exactly-once-per-day must not be guessed.
    conn, log_note = (None, "fixture/dry-run: log not opened")
    sent_slugs = set()
    last_style = None
    already_today = set()
    if not fixture:
        conn, log_note = book_log_conn()
    print(f"  send log: {log_note}")
    if conn is not None:
        cur = conn.cursor()
        cur.execute(f"SELECT DISTINCT book_slug FROM {BOOK_LOG_TABLE}")
        sent_slugs = {str(r[0]) for r in cur.fetchall()}
        cur.execute(f"SELECT style FROM {BOOK_LOG_TABLE} "
                    f"WHERE day < %s ORDER BY day DESC LIMIT 1",
                    (today.isoformat(),))
        row = cur.fetchone()
        last_style = str(row[0]) if row else None
        cur.execute(f"SELECT user_id FROM {BOOK_LOG_TABLE} "
                    f"WHERE day = %s", (today.isoformat(),))
        already_today = {str(r[0]) for r in cur.fetchall()}
        print(f"  sent slugs so far: {len(sent_slugs)}; "
              f"last style: {last_style}; "
              f"already sent today: {len(already_today)} users")
    elif not args.dry_run:
        summary["aborted"] = ("book send log unavailable — refusing "
                              "to send without idempotency "
                              "(see log note above)")
        print(f"  ABORT: {summary['aborted']}")
        return finish(3)

    entry, style = pick_book_of_day(pool, today, sent_slugs, last_style)
    title, body, target = render_book_notification(entry, style)
    summary["book_slug"] = entry["slug"]
    summary["book_title"] = entry["title"]
    summary["style"] = style
    print(f"  pick: {entry['slug']} ({entry['title']}) style={style}")
    print(f"  title: {title}")
    print(f"  body: {body}")
    print(f"  target: {target}")
    if already_today and not args.dry_run:
        summary["aborted"] = (f"already sent today to "
                              f"{len(already_today)} users — sending "
                              f"nothing")
        print(f"  ABORT: {summary['aborted']}")
        return finish(0)

    can_send = not args.dry_run
    summary["considered"] = len(per_user)
    for uid in sorted(per_user):
        installed = per_user[uid]
        if installed is None:
            skip("unknown_version")
            continue
        if uid in already_today:
            skip("already_notified")
            continue
        summary["eligible"] += 1
        entry_out = {"user_id": uid,
                     "installed_build": installed,
                     "title": title, "body": body,
                     "target_url": target}
        if not can_send:
            summary["would_send"] += 1
            summary["sends"].append({**entry_out, "mode": "would-send"})
            continue
        ok, status, data = send_fcm_push(uid, title, body, target,
                                         BOOK_TYPE)
        entry_out = {**entry_out, "ok": ok, "status": status,
                     "response": data}
        summary["sends"].append(entry_out)
        if ok and isinstance(data, dict) and data.get("sent", 0) >= 1:
            summary["sent"] += 1
            if conn is not None:
                cur = conn.cursor()
                cur.execute(
                    f"INSERT INTO {BOOK_LOG_TABLE} "
                    "(day, user_id, book_slug, style, title) "
                    "VALUES (%s, %s, %s, %s, %s) "
                    "ON CONFLICT (day, user_id) DO NOTHING",
                    (today.isoformat(), uid, entry["slug"], style,
                     entry["title"]))
                conn.commit()
        else:
            summary["failed"] += 1
    if conn is not None:
        conn.close()
    return finish(0)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--download-catalog", action="store_true")
    ap.add_argument("--build-model", action="store_true")
    ap.add_argument("--trending-from", metavar="FILE",
                    help="events JSON file (list or {'events': [...], 'now': ...})")
    ap.add_argument("--trending", action="store_true",
                    help="compute trending.json from live Neon events")
    ap.add_argument("--recommend", action="store_true",
                    help="per-user recommendations from Neon histories "
                    "(writes recommendations.json)")
    ap.add_argument("--notify", action="store_true",
                    help="send one personalized push per eligible user "
                    "(NOTIFICATION_POLICY.md)")
    ap.add_argument("--app-update", action="store_true",
                    help="notify users on older Warqiz builds about the "
                    "new live version (exactly once per user per "
                    "version; manual release trigger only)")
    ap.add_argument("--book-of-day", action="store_true",
                    help="send the daily book notification (one book, "
                    "rotating slogan style; scheduled 19:00 "
                    "Africa/Casablanca via book-of-day-notify.yml)")
    ap.add_argument("--book-pool", metavar="FILE",
                    help="book pool JSON (default job/book_pool.json)")
    ap.add_argument("--book-date", metavar="YYYY-MM-DD",
                    help="test-only date override for the pick; "
                    "REQUIRES --dry-run")
    ap.add_argument("--target-version", metavar="NAME+CODE",
                    help="test-only override for the latest version "
                    "(e.g. 1.7.3+25); REQUIRES --dry-run, skips the "
                    "live archive.org/endpoint agreement check")
    ap.add_argument("--token-fixture", metavar="FILE",
                    help="test-only JSON list of {user_id, user_agent} "
                    "token rows instead of the live service-role read; "
                    "REQUIRES --dry-run")
    ap.add_argument("--recommend-for", metavar="SLUGS",
                    help="comma-separated book slugs = a test user history")
    ap.add_argument("--write-out", metavar="DIR", default=DEFAULT_OUT)
    ap.add_argument("--dry-run", action="store_true",
                    help="build everything, upload nothing")
    ap.add_argument("--upload", action="store_true",
                    help="PUT outputs to archive.org (needs S3 keys in env)")
    ap.add_argument("--cache-dir", default=DEFAULT_CACHE)
    ap.add_argument("--model-file", default=MODEL_FILE)
    ap.add_argument("--similar-top-n", type=int, default=10)
    ap.add_argument("--encrypt-events-from", metavar="FILE",
                    help="events JSON file to encrypt + flush for --flush-day")
    ap.add_argument("--flush-day", metavar="YYYY-MM-DD",
                    help="day label for the encrypted events file")
    ap.add_argument("--flush-events", action="store_true",
                    help="flush one day's events straight from Neon "
                    "(snapshot -> encrypt -> PUT -> verify -> delete "
                    "verified rows only); day is --flush-day or yesterday "
                    "Casablanca by default")
    ap.add_argument("--prune-old-days", action="store_true",
                    help="90-day ceiling (spec step 8): flush+verify+delete "
                    "each Neon day older than 90 days that still holds "
                    "rows; unverified days are left alone")
    ap.add_argument("--prune-neon-after-verify", action="store_true",
                    help="after a verified flush, delete that day's Neon "
                    "rows (gated: refuses unverified days)")
    args = ap.parse_args(argv)

    t0 = time.time()
    flush_failed = False  # a failed events flush must not silently pass
    os.makedirs(args.write_out, exist_ok=True)
    books = None
    model = None

    if args.download_catalog:
        print("== step 1: download catalog")
        index = catalog_mod.download_index(args.cache_dir)
        catalog_mod.download_shards(index, args.cache_dir)

    if args.build_model or args.recommend_for:
        print("== step 2: load catalog from cache")
        books, index = catalog_mod.load_books(args.cache_dir)
        print(f"  loaded {len(books)} books (index total={index.get('total')})")

    if args.build_model:
        print("== step 3: build TF-IDF model")
        model = cm.build_model(books)
        print(f"  docs={model['n_docs']} vocab={model['vocab_size']} "
              f"build={model['build_seconds']:.1f}s")
        with open(args.model_file, "wb") as f:
            pickle.dump(model, f, protocol=4)
        print(f"  model saved: {args.model_file}")
        print(f"== step 4: build similar-books index (top-{args.similar_top_n})")
        t1 = time.time()
        sim = cm.similar_index(model, n=args.similar_top_n)
        sim_path = os.path.join(args.write_out, "similar-books.json")
        with open(sim_path, "w", encoding="utf-8") as f:
            json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                     time.gmtime()),
                       "count": len(sim),
                       "top_n": args.similar_top_n,
                       "note": "Aggregate book-to-book similarity index. "
                               "No per-user data.",
                       "similar": sim}, f, ensure_ascii=False)
        print(f"  similar-books.json: {len(sim)} books, "
              f"{os.path.getsize(sim_path)} B, built in {time.time() - t1:.1f}s")

    if args.trending_from:
        print("== step 5: trending from file")
        events, now_s = trending_mod.load_events(args.trending_from)
        now = trending_mod.parse_ts(now_s) if now_s else None
        books_by_slug = {}
        if books is None:
            books, _ = catalog_mod.load_books(args.cache_dir)
        for b in books:
            if b.get("slug"):
                books_by_slug[b["slug"]] = {"title": b.get("title"),
                                            "author": b.get("author")}
        result = trending_mod.compute_trending(events, books_by_slug, now=now)
        out_path = os.path.join(args.write_out, "trending.json")
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)
        print(f"  {len(events)} input events -> "
              f"7d: {len(result['window_7d'])} books, "
              f"30d: {len(result['window_30d'])} books -> {out_path}")
    elif args.trending or args.build_model or args.download_catalog:
        # No events file: try Neon, honestly report the empty state.
        # trending.json is ALWAYS written — with 0 real events it is an
        # honest empty list (never fixture data, never fake counts).
        events, note = fetch_events_from_neon()
        print(f"== trending (live): {note}")
        if books is None:
            books, _ = catalog_mod.load_books(args.cache_dir)
        books_by_slug = {b["slug"]: {"title": b.get("title"),
                                     "author": b.get("author")}
                         for b in books if b.get("slug")}
        result = trending_mod.compute_trending(events, books_by_slug)
        out_path = os.path.join(args.write_out, "trending.json")
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)
        print(f"  trending.json written: {out_path} "
              f"({len(events)} input events -> "
              f"7d: {len(result['window_7d'])} books, "
              f"30d: {len(result['window_30d'])} books)")
        if not events:
            print("  (0 real events — honest empty lists, no fixture data)")

    if args.recommend_for:
        print("== step 6: recommendations for test history (in-memory only)")
        if model is None:
            if os.path.exists(args.model_file):
                with open(args.model_file, "rb") as f:
                    model = pickle.load(f)
                print(f"  loaded cached model ({model['n_docs']} docs)")
            else:
                model = cm.build_model(books)
                print(f"  built model: docs={model['n_docs']} "
                      f"vocab={model['vocab_size']}")
        slugs = [s.strip() for s in args.recommend_for.split(",") if s.strip()]
        by_slug = {b["slug"]: b for b in books if b.get("slug")}
        print(f"  history ({len(slugs)} slugs):")
        for s in slugs:
            b = by_slug.get(s)
            print(f"    {s} -> {b.get('title') if b else 'NOT IN CATALOG'}"
                  f" — {b.get('author') if b else ''}")
        recs = cm.recommend_for_user(model, slugs, n=10)
        print("  top-10 recommendations:")
        for slug, score, reason in recs:
            b = by_slug.get(slug, {})
            rb = by_slug.get(reason, {})
            print(f"    {score:.3f}  {slug} — {b.get('title')} "
                  f"({b.get('author')})  [because you read: "
                  f"{rb.get('title')} — {rb.get('author')}]")

    recommendations = None
    if args.recommend:
        print("== step 6c: per-user recommendations (Neon histories)")
        if model is None:
            if os.path.exists(args.model_file):
                with open(args.model_file, "rb") as f:
                    model = pickle.load(f)
                print(f"  loaded cached model ({model['n_docs']} docs)")
            else:
                if books is None:
                    books, _ = catalog_mod.load_books(args.cache_dir)
                model = cm.build_model(books)
                print(f"  built model: docs={model['n_docs']} "
                      f"vocab={model['vocab_size']}")
        if books is None:
            books, _ = catalog_mod.load_books(args.cache_dir)
        books_by_slug = {b["slug"]: {"title": b.get("title"),
                                     "author": b.get("author")}
                         for b in books if b.get("slug")}
        events, note = fetch_events_from_neon()
        print(f"  events: {note}")
        recommendations = build_user_recommendations(model, books_by_slug,
                                                     events)
        rec_path = os.path.join(args.write_out, "recommendations.json")
        with open(rec_path, "w", encoding="utf-8") as f:
            json.dump({"generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                                     time.gmtime()),
                       "count": len(recommendations),
                       "note": "Per-user recommendations from Neon "
                               "histories. Used by --notify in the same "
                               "run; never uploaded to archive.org.",
                       "users": recommendations}, f, ensure_ascii=False)
        print(f"  recommendations.json: {len(recommendations)} users "
              f"-> {rec_path}")

    if args.notify:
        print("== step 6d: notify (one personalized push per eligible user)")
        if books is None:
            books, _ = catalog_mod.load_books(args.cache_dir)
        books_by_slug = {b["slug"]: {"title": b.get("title"),
                                     "author": b.get("author")}
                         for b in books if b.get("slug")}
        rec_path = os.path.join(args.write_out, "recommendations.json")
        if recommendations is None and not os.path.exists(rec_path):
            if model is None:
                if os.path.exists(args.model_file):
                    with open(args.model_file, "rb") as f:
                        model = pickle.load(f)
                else:
                    model = cm.build_model(books)
        events, _note = fetch_events_from_neon()
        run_notify(args, books_by_slug, model, events, recommendations)

    if args.app_update:
        print("== step 6e: app-update notification "
              "(users on older builds, new live version)")
        rc = run_app_update(args)
        if rc:
            return rc

    if args.book_of_day:
        print("== step 6f: book-of-the-day notification "
              "(19:00 Africa/Casablanca)")
        rc = run_book_of_day(args)
        if rc:
            return rc

    if args.encrypt_events_from:
        if not args.flush_day:
            print("ERROR: --encrypt-events-from needs --flush-day YYYY-MM-DD",
                  file=sys.stderr)
            return 2
        print(f"== step 6b: encrypted events flush for {args.flush_day}")
        events, _now = trending_mod.load_events(args.encrypt_events_from)
        print(f"  {len(events)} rows from {args.encrypt_events_from}")
        flushed = aw.upload_encrypted_events(
            args.flush_day, events, dry_run=args.dry_run)
        if flushed is None:
            print("  empty day — nothing uploaded, nothing to verify, "
                  "nothing to prune")
            return 0
        remote_key, blob_md5, n = flushed
        expected_ids = sorted(str(r["id"]) for r in events
                              if r.get("id") is not None)
        if not expected_ids:
            print("  WARNING: input rows carry no 'id' — verification will "
                  "be count-only. Real Neon snapshots MUST include id "
                  "(spec step 6 requires the id-list match).")
            expected_ids = None
        verified = None
        actual = None
        if not args.dry_run:
            print("  verifying by public GET (MD5) + decrypt + row count "
                  "+ id list (allow propagation time on mismatch)...")
            verified, actual, _got_ids = aw.verify_events_upload(
                remote_key, None, blob_md5, n, expected_ids)
            if not verified:
                print("  NOT VERIFIED — Neon rows are KEPT. Re-run "
                      "--verify later; never prune unverified days.")
                return 3
        if args.prune_neon_after_verify:
            if args.dry_run or verified is None:
                print("  prune skipped: dry-run / unverified — Neon rows kept")
            elif not expected_ids or not _got_ids:
                print("  prune skipped: no verified id list (rows carry no "
                      "id) — count-only verification is NOT enough to "
                      "delete; Neon rows kept")
            else:
                import psycopg2  # installed in the Actions run, not here
                conn = psycopg2.connect(os.environ["NEON_DATABASE_URL"])
                # Delete by the DECRYPTED (verified) id list, not the
                # expected list — the gate is the public file's contents.
                aw.delete_verified_neon_rows(
                    conn, args.flush_day, _got_ids, expected_ids,
                    table=os.environ.get("NEON_EVENTS_TABLE",
                                         "public.user_book_events"))
                conn.close()

    if args.flush_events:
        day = args.flush_day or default_flush_day()
        print(f"== step 6b: encrypted events flush from Neon for {day}")
        status, note = flush_day_from_neon(day, dry_run=args.dry_run)
        print(f"  flush {day}: {status} — {note}")
        if status == "failed":
            flush_failed = True

    if args.prune_old_days:
        print("== step 6b2: 90-day ceiling — flush+verify+delete old "
              "Neon days (spec step 8)")
        days, note = list_old_event_days(90)
        print(f"  {note}")
        for day in days:
            status, note2 = flush_day_from_neon(day, dry_run=args.dry_run)
            print(f"  prune {day}: {status} — {note2}")
            if status == "failed":
                flush_failed = True

    if args.upload:
        if args.dry_run:
            print("== step 7: upload (DRY-RUN — nothing sent)")
        else:
            print("== step 7: upload to archive.org")
        # trending.json: unchanged, plain JSON.
        t_path = os.path.join(args.write_out, "trending.json")
        if not os.path.exists(t_path):
            print("  SKIP trending.json: not built in this run "
                  "(re-run with --trending-from / --trending)")
        else:
            with open(t_path, "rb") as f:
                body = f.read()
            aw.upload_file(aw.TARGET_TRENDING, body, dry_run=args.dry_run)
        # similar-books: gzip the top-10 index and upload ONLY the .gz
        # (decision 2026-12-09 — see archive_writer.TARGET_SIMILAR_GZ).
        # The plain 67 MB file is NOT uploaded anymore. The .gz is also
        # written next to the plain file in --write-out so the Actions
        # run artifact carries it.
        s_path = os.path.join(args.write_out, "similar-books.json")
        if not os.path.exists(s_path):
            print("  SKIP similar-books.json.gz: not built in this run "
                  "(re-run with --build-model)")
        else:
            gz, plain_md5, gz_md5 = aw.gzip_similar_file(s_path)
            gz_path = os.path.join(args.write_out, "similar-books.json.gz")
            with open(gz_path, "wb") as f:
                f.write(gz)
            print(f"  similar-books.json.gz: {len(gz)} B "
                  f"(plain {plain_md5} -> gz {gz_md5}) -> {gz_path}")
            aw.upload_file(aw.TARGET_SIMILAR_GZ, gz, dry_run=args.dry_run,
                           content_type="application/gzip")
        if not args.dry_run:
            print("  (verify after propagation with "
                  "archive_writer.verify_public)")

    print(f"\nDONE in {time.time() - t0:.1f}s")
    if flush_failed:
        print("FLUSH FAILED for at least one day — Neon rows kept; retry "
              "on a later run. (Outputs above were still built/uploaded.)")
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
