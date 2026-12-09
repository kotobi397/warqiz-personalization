#!/usr/bin/env python3
"""archive_writer.py — upload personalization outputs to archive.org.

Target item: kotobi-xyz-data (permanent storage). Target paths:
    personalization/trending.json
    personalization/similar-books.json.gz   (gzipped top-10 index; the
    plain 67 MB similar-books.json is NO LONGER uploaded — decision
    2026-12-09, see TARGET_SIMILAR_GZ below)

Auth: archive.org S3 LOW auth, same pattern as
~/workspace/work/delete-gmail-test-books-20261208/refresh-gmail-catalog.py:
    Authorization: LOW <access_key>:<secret_key>
    PUT https://s3.us.archive.org/kotobi-xyz-data/<remote_key>
    header x-archive-keep-old-version: 1

Credentials come ONLY from environment variables:
    ARCHIVE_S3_ACCESS_KEY
    ARCHIVE_S3_SECRET_KEY
Never hardcoded, never printed, never logged, never written to a file.

PRIVACY: only AGGREGATE files are ever uploaded here (trending.json and
similar-books.json.gz). Per-user recommendation files must NEVER be written
to public archive.org — per-user picks are computed in memory in the
GitHub Actions run and sent via FCM; the on-device app assembles its own
top-N from the user's local history + the public similar-books index.

EVENTS FLUSH (owner decision 2026-12-09, ENCRYPTION_SPEC.md — DECIDED):
browsing events live in Neon (fast buffer, table public.user_book_events)
and are flushed to archive.org as the permanent store — BUT raw browsing
history is SENSITIVE and must NEVER be published raw. The daily events
file is encrypted with AES-256-GCM (events_crypto.py, spec envelope:
ASCII base64(iv).base64(ct||tag)) before upload, key from env
PERSONALIZATION_EVENTS_KEY only. The encrypted blob is opaque to anyone
without the key. Target: personalization/events/YYYY-MM-DD.jsonl.enc.
The .enc suffix is mandatory; a .jsonl (unencrypted) events file must
NEVER be uploaded. Empty day (0 rows): skip entirely — no file, no delete.
VERIFICATION BEFORE NEON DELETE (spec steps 4-6): public GET, MD5 match
vs the uploaded envelope, decrypt with the same key, then require
decrypted row count == Neon row count AND sorted id list == Neon id list.
Only then delete, by verified id list. Never prune unverified days.
90-day ceiling: rows older than 90 days are pruned ONLY after their day's
file passed verification — a missed flush delays pruning, never justifies
deleting unverified rows. See verify_events_upload() +
delete_verified_neon_rows() + prune_old_verified_days() below.

DO NOT RUN an upload without keys. This module's default mode is
--dry-run: it builds the signed request and prints the target URL,
content length and MD5 — WITHOUT sending anything and WITHOUT keys.
"""
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

import events_crypto as ec

ITEM = "kotobi-xyz-data"
S3 = "https://s3.us.archive.org"
DL = f"https://archive.org/download/{ITEM}"
META = f"https://archive.org/metadata/{ITEM}"
TIMEOUT = 120
RETRIES = 4

TARGET_TRENDING = "personalization/trending.json"
# Gzipped top-10 similar-books index — the ONLY similar-books form ever
# uploaded (decision 2026-12-09). The Warqiz app
# (lib/services/similar_books_store.dart) reads
# personalization/similar-books.json.gz first and gunzips it in an
# isolate; the plain 67,405,800 B file is NOT uploaded anymore because:
#  - the app's own size decision caps a one-time phone download at
#    15 MB; the .gz is 11,923,630 B (gzip -9, mtime=0, deterministic),
#    the plain file is 67,405,800 B;
#  - the .gz decompresses to byte-identical content (round-trip verified
#    in gzip_similar_file() before upload), so the plain file adds no data;
#  - keeping the plain file would let the app's fallback path download
#    67 MB on a transient .gz 404 (archive.org overwrite reads lag).
# The app does fall back to plain .json when the .gz 404s — that fallback
# now serves the STALE plain file uploaded by the 2026-12-09 run #2 until
# it is deleted from the item via the archive.org web UI (owner step, not
# this job); the next real run must NOT re-upload it.
TARGET_SIMILAR_GZ = "personalization/similar-books.json.gz"
TARGET_EVENTS_DIR = "personalization/events"


def events_remote_key(day):
    """Remote key for one day's encrypted events file, per spec:
    personalization/events/YYYY-MM-DD.jsonl.enc. `day` is YYYY-MM-DD."""
    return f"{TARGET_EVENTS_DIR}/{day}.jsonl.enc"


def md5(b):
    return hashlib.md5(b).hexdigest()


def gzip_bytes(data, level=9):
    """gzip `data` (bytes) with a FIXED mtime=0 header: identical input
    produces identical .gz bytes (stable MD5 across runs)."""
    import gzip
    return gzip.compress(data, compresslevel=level, mtime=0)


def gzip_similar_file(path):
    """Read the local top-10 similar-books.json, gzip it (level 9,
    mtime=0), and VERIFY the round-trip before returning the bytes:
    gunzip(.gz) must equal the original bytes exactly. Raises
    AssertionError on mismatch — a corrupt .gz must never be uploaded.
    Returns (gz_bytes, plain_md5, gz_md5)."""
    import gzip
    with open(path, "rb") as f:
        plain = f.read()
    gz = gzip_bytes(plain)
    if gzip.decompress(gz) != plain:
        raise AssertionError(
            f"gzip round-trip FAILED for {path} — refusing to upload")
    print(f"  gzip {path}: {len(plain)} B -> {len(gz)} B "
          f"(plain md5 {md5(plain)}, gz md5 {md5(gz)})")
    return gz, md5(plain), md5(gz)


def build_put_request(remote_key, body, access, secret,
                      content_type="application/json"):
    """Build (do NOT send) the signed S3 PUT request for a file.
    Returns a urllib Request object. The caller decides whether to send it
    (upload_file) or just inspect it (dry-run)."""
    url = f"{S3}/{ITEM}/{remote_key}"
    headers = {
        "Authorization": f"LOW {access}:{secret}",
        "Content-Type": content_type,
        "x-archive-keep-old-version": "1",
    }
    return urllib.request.Request(url, data=body, headers=headers,
                                  method="PUT")


def describe_request(req, body):
    """Human-readable description of a built request. The secret is NEVER
    printed — only that an Authorization header is present.
    Note: urllib capitalizes header names on storage ("Content-type"),
    so lookups go through header_items() case-insensitively."""
    headers = {k.lower(): v for k, v in req.header_items()}
    auth = headers.get("authorization", "")
    return {
        "url": req.full_url,
        "method": req.get_method(),
        "content_type": headers.get("content-type"),
        "keep_old_version": headers.get("x-archive-keep-old-version"),
        "authorization_present": bool(auth.startswith("LOW ")),
        "authorization_value": "(redacted — never printed)",
        "body_bytes": len(body),
        "body_md5": md5(body),
    }


def upload_file(remote_key, body, access=None, secret=None, dry_run=False,
                content_type="application/json"):
    """Upload `body` (bytes) to item kotobi-xyz-data at `remote_key`.

    dry_run=True: build the request, print its target URL + size + MD5,
    send NOTHING, need NO keys.
    dry_run=False: keys are read from env (ARCHIVE_S3_ACCESS_KEY /
    ARCHIVE_S3_SECRET_KEY), PUT with retries, return (status, detail).
    Raises SystemExit(2) if keys are missing.
    """
    if dry_run:
        req = build_put_request(remote_key, body, "DRY-RUN-ACCESS",
                                "DRY-RUN-SECRET",
                                content_type=content_type)
        desc = describe_request(req, body)
        print(f"DRY-RUN {remote_key}:")
        for k, v in desc.items():
            print(f"  {k}: {v}")
        print("  -> nothing sent (dry-run).")
        return desc
    access = access or os.environ.get("ARCHIVE_S3_ACCESS_KEY", "")
    secret = secret or os.environ.get("ARCHIVE_S3_SECRET_KEY", "")
    if not access or not secret:
        print("ERROR: S3 keys missing — set ARCHIVE_S3_ACCESS_KEY and "
              "ARCHIVE_S3_SECRET_KEY in env (one-time use, never paste "
              "them in chat).", file=sys.stderr)
        sys.exit(2)
    req = build_put_request(remote_key, body, access, secret,
                            content_type=content_type)
    last = (0, "retries exhausted")
    for attempt in range(1, RETRIES + 1):
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
                return resp.status, ""
        except urllib.error.HTTPError as e:
            detail = e.read()[:300].decode("utf-8", "replace")
            if (e.code in (429, 503) or e.code >= 500) and attempt < RETRIES:
                time.sleep(2 ** attempt * 5)
                continue
            return e.code, detail
        except Exception as e:
            if attempt < RETRIES:
                time.sleep(2 ** attempt * 5)
                continue
            last = (0, str(e))
    return last


def verify_public(remote_key, expected_md5=None):
    """Public-GET verification: the file must come back with the expected
    MD5 (if given). NOTE: archive.org overwrite reads can lag hours behind
    a successful PUT (observed 2026-10-29) — a mismatch right after upload
    means "recheck later", not "upload failed"."""
    url = f"{DL}/{remote_key}"
    req = urllib.request.Request(url, headers={"User-Agent": "kotobi-personalization-job/1.0"})
    with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
        data = r.read()
    got = md5(data)
    ok = expected_md5 is None or got == expected_md5
    print(f"verify {remote_key}: public GET size={len(data)} md5={got} "
          f"expected={expected_md5} {'MATCH' if ok else 'MISMATCH — allow propagation time, recheck later'}")
    return ok


def upload_encrypted_events(day, rows, key=None, dry_run=False):
    """Encrypt one day's event rows (list of dicts) and upload the spec
    envelope to personalization/events/<day>.jsonl.enc.
    Returns (remote_key, blob_md5, row_count) on success (or dry-run),
    or None when the day is EMPTY (spec: skip empty days entirely — no
    file, no delete; an empty encrypted file proves nothing).
    The plaintext JSONL is NEVER written to disk or uploaded — only the
    encrypted envelope leaves this process.
    dry_run=True needs NO key: a random in-memory test key is used and
    the request is only described, never sent."""
    if not rows:
        print(f"events {day}: 0 rows — EMPTY DAY, skipped per spec "
              f"(no file, no delete)")
        return None
    if dry_run and key is None:
        print("  (dry-run: random in-memory TEST key — the real key from "
              "PERSONALIZATION_EVENTS_KEY is not needed)")
        key = os.urandom(32)
    else:
        key = key or ec.load_key_from_env()
    plaintext = ec.events_jsonl_bytes(rows)
    blob = ec.encrypt_events_payload(plaintext, key)
    remote_key = events_remote_key(day)
    print(f"events {day}: {len(rows)} rows -> plaintext {len(plaintext)} B "
          f"-> spec envelope {len(blob)} B ASCII "
          f"(base64(iv).base64(ct||tag))")
    result = upload_file(remote_key, blob, dry_run=dry_run)
    return remote_key, md5(blob), len(rows)


def verify_events_upload(remote_key, key, expected_md5, expected_rows,
                         expected_ids=None):
    """Verify-before-delete gate (ENCRYPTION_SPEC.md steps 4-6), in order:
    4. public GET, require HTTP 200 and md5(public bytes) == expected_md5
       (the envelope MD5 from upload). Mismatch = propagation lag ->
       NOT verified, recheck later; NEVER proceed on a mismatch.
    5. decrypt the PUBLIC bytes with the same key (bad tag/parse = FAILED).
    6. require decrypted row count == expected_rows AND (when expected_ids
       is given) sorted id list == expected_ids. A count match alone is
       NOT enough — ids must match.
    Returns (ok, actual_rows, verified_ids). `verified_ids` is the sorted
    str id list decrypted from the PUBLIC bytes (None when expected_ids
    was None or verification failed before decrypt). Callers must NOT
    delete Neon rows unless ok is True — and must delete by verified_ids,
    not by the expected list. `key` may be None to load from env."""
    key = key or ec.load_key_from_env()
    url = f"{DL}/{remote_key}"
    req = urllib.request.Request(url, headers={"User-Agent": "kotobi-personalization-job/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            blob = r.read()
    except Exception as e:
        print(f"verify {remote_key}: public GET failed: {e} — NOT verified, "
              f"do NOT delete Neon rows")
        return False, -1, None
    got_md5 = md5(blob)
    if got_md5 != expected_md5:
        print(f"verify {remote_key}: public MD5 {got_md5} != uploaded "
              f"{expected_md5} — propagation lag, NOT verified; recheck "
              f"later, do NOT delete Neon rows")
        return False, -1, None
    try:
        plaintext = ec.decrypt_events_payload(blob, key)
    except ValueError as e:
        print(f"verify {remote_key}: decrypt failed ({e}) — NOT verified, "
              f"do NOT delete Neon rows")
        return False, -1, None
    actual = ec.count_jsonl_rows(plaintext)
    if actual != expected_rows:
        print(f"verify {remote_key}: decrypted {actual} rows, expected "
              f"{expected_rows} — MISMATCH, do NOT delete Neon rows")
        return False, actual, None
    got_ids = None
    if expected_ids is not None:
        got_ids = ec.jsonl_ids(plaintext)
        if got_ids != sorted(str(i) for i in expected_ids):
            print(f"verify {remote_key}: row count matches ({actual}) but "
                  f"ID LIST differs — MISMATCH, do NOT delete Neon rows")
            return False, actual, None
    print(f"verify {remote_key}: MD5 match, decrypted {actual} rows, "
          f"id list match -> VERIFIED")
    return True, actual, got_ids


def delete_verified_neon_rows(conn, day, verified_ids, expected_ids,
                              table="public.user_book_events"):
    """Delete one day's Neon event rows — ONLY after verify_events_upload
    returned ok for that day (spec step 7). Deletes by the VERIFIED id
    list: DELETE FROM <table> WHERE id = ANY(%s). `conn` is a DB
    connection with .execute() (psycopg2 in the GitHub Actions run; the
    Neon read path is documented by the parallel worker in
    deploy/SECRETS.md). Table name is per ENCRYPTION_SPEC.md (confirmed).
    Raises AssertionError unless verified_ids == expected_ids (sorted,
    non-empty), so a caller can never prune an unverified day by
    accident. Returns the number of rows deleted (cursor rowcount)."""
    assert expected_ids, "refusing to delete: expected id list is empty"
    assert sorted(str(i) for i in verified_ids) == sorted(
        str(i) for i in expected_ids), (
        f"refusing to delete: verified ids != expected ids for {day} — "
        f"upload unverified")
    cur = conn.cursor()
    cur.execute(f"DELETE FROM {table} WHERE id = ANY(%s)",
                (list(verified_ids),))
    deleted = cur.rowcount
    conn.commit()
    print(f"Neon prune {day}: deleted {deleted} rows (verified "
          f"{len(verified_ids)} ids)")
    if deleted != len(expected_ids):
        print(f"WARNING: deleted {deleted} != expected {len(expected_ids)} — "
              f"investigate before pruning further days")
    return deleted


def prune_old_verified_days(conn, verified_days, cutoff_days=90,
                            table="public.user_book_events"):
    """90-day ceiling (spec step 8): delete rows older than `cutoff_days`
    — BUT ONLY for days in `verified_days` (days whose encrypted file
    already passed steps 4-6). A missed flush delays pruning; it never
    justifies deleting unverified rows. `verified_days` is a list of
    'YYYY-MM-DD' strings; days older than the cutoff that are NOT in the
    list are left alone. Returns rows deleted."""
    assert verified_days, "refusing to prune: no verified days given"
    cur = conn.cursor()
    cur.execute(
        f"DELETE FROM {table} WHERE created_at < now() - interval "
        f"'{int(cutoff_days)} days' AND DATE(created_at) = ANY(%s)",
        (list(verified_days),))
    deleted = cur.rowcount
    conn.commit()
    print(f"Neon 90-day prune: deleted {deleted} rows for verified days "
          f"{verified_days}")
    return deleted


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if "--dry-run" not in argv:
        print("Refusing to upload: pass --dry-run to inspect the request, "
              "or use run_daily.py --upload (needs S3 keys in env).")
        return 2
    # Dry-run both target files with small placeholder bodies.
    # The similar-books target is the GZIPPED form: the placeholder is
    # gzipped first so the described PUT matches the real one
    # (application/gzip, .gz key, ~12 MB from a ~67 MB plain file).
    trending_body = json.dumps(
        {"dry_run": True, "target": TARGET_TRENDING},
        ensure_ascii=False).encode("utf-8")
    upload_file(TARGET_TRENDING, trending_body, dry_run=True)
    similar_body = json.dumps(
        {"dry_run": True, "target": TARGET_SIMILAR_GZ},
        ensure_ascii=False).encode("utf-8")
    similar_gz = gzip_bytes(similar_body)
    upload_file(TARGET_SIMILAR_GZ, similar_gz, dry_run=True,
                content_type="application/gzip")
    print(f"  (placeholder plain {len(similar_body)} B -> gz "
          f"{len(similar_gz)} B; the real file is ~67 MB -> ~12 MB gz)")
    # Dry-run the encrypted events flush with 3 synthetic rows and a
    # RANDOM in-memory test key (never the real key — none is needed here).
    test_key = os.urandom(32)
    test_rows = [{"id": 1, "user_id": "test-user-1",
                  "book_slug": "test-book-alpha", "book_id": "test-b-1",
                  "event_type": "view", "created_at": "2026-12-09T00:01:00Z"},
                 {"id": 2, "user_id": "test-user-1",
                  "book_slug": "test-book-alpha", "book_id": "test-b-1",
                  "event_type": "like", "created_at": "2026-12-09T00:02:00Z"},
                 {"id": 3, "user_id": "test-user-2",
                  "book_slug": "test-book-beta", "book_id": "test-b-2",
                  "event_type": "view", "created_at": "2026-12-09T00:03:00Z"}]
    print("DRY-RUN encrypted events flush (TEST rows + TEST key, in-memory only):")
    remote_key, blob_md5, n = upload_encrypted_events(
        "2026-12-09", test_rows, key=test_key, dry_run=True)
    print(f"  -> {remote_key} ({n} rows, blob md5={blob_md5}); nothing sent.")
    print(f"\nTargets (item {ITEM}):")
    print(f"  https://archive.org/download/{ITEM}/{TARGET_TRENDING}")
    print(f"  https://archive.org/download/{ITEM}/{TARGET_SIMILAR_GZ}")
    print(f"  https://archive.org/download/{ITEM}/{remote_key}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
