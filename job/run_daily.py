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
