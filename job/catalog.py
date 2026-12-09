#!/usr/bin/env python3
"""catalog.py — download + parse the real kotobi.xyz public catalog.

Source of truth: archive.org item ``kotobi-xyz-data`` (permanent storage,
always public). The catalog is:

    https://archive.org/download/kotobi-xyz-data/catalog/index.json
        -> {"total": N, "shard_size": 2000, "shards": [{"file": "catalog/books-XXXX.json", "count": n}, ...]}
    https://archive.org/download/kotobi-xyz-data/catalog/books-XXXX.json
        -> {"shard": n, "count": n, "books": [ {...}, ... ]}

All readable by plain public GET, no auth. archive.org is slow and
sometimes 302-redirects / 503s, so every GET follows redirects and retries
with exponential backoff.

Downloads are cached under job/cache/ (gitignored). A cached shard is
reused only if it parses as JSON and its book count matches index.json.

Usage:
    python3 catalog.py --download [--cache-dir DIR]
    python3 catalog.py --report   [--cache-dir DIR]   # field-presence report
    python3 catalog.py --download --report
"""
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

ITEM = "kotobi-xyz-data"
DL = f"https://archive.org/download/{ITEM}"
META = f"https://archive.org/metadata/{ITEM}"
INDEX_URL = f"{DL}/catalog/index.json"
TIMEOUT = 120
RETRIES = 5
USER_AGENT = "kotobi-personalization-job/1.0"

HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CACHE = os.path.join(HERE, "cache")


def get(url, timeout=TIMEOUT):
    """Plain GET with retries. Follows redirects (urllib default).
    Raises the last exception after RETRIES attempts."""
    last = None
    for attempt in range(1, RETRIES + 1):
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except (urllib.error.HTTPError, urllib.error.URLError,
                TimeoutError, ConnectionError, OSError) as e:
            last = e
            code = getattr(e, "code", "?")
            print(f"  GET {url} attempt {attempt}/{RETRIES} failed "
                  f"(HTTP {code}): {e}", file=sys.stderr)
            if attempt < RETRIES:
                time.sleep(2 ** attempt * 5)
    raise last


def md5(b):
    return hashlib.md5(b).hexdigest()


def download_index(cache_dir):
    os.makedirs(cache_dir, exist_ok=True)
    path = os.path.join(cache_dir, "index.json")
    body = get(INDEX_URL)
    with open(path, "wb") as f:
        f.write(body)
    index = json.loads(body.decode("utf-8"))
    print(f"index.json: {len(body)} B md5={md5(body)} "
          f"total={index.get('total')} shards={len(index.get('shards', []))} "
          f"shard_size={index.get('shard_size')}")
    return index


def shard_filename(shard_entry):
    # shard_entry["file"] is like "catalog/books-0000.json"
    return os.path.basename(shard_entry["file"])


def download_shards(index, cache_dir):
    """Download every shard listed in index.json. Reuse a cached shard only
    if it parses and its book count matches the index entry."""
    paths = []
    for entry in index["shards"]:
        fn = shard_filename(entry)
        path = os.path.join(cache_dir, fn)
        want = int(entry["count"])
        reuse = False
        if os.path.exists(path):
            try:
                with open(path, "rb") as f:
                    data = json.loads(f.read().decode("utf-8"))
                if len(data.get("books", [])) == want:
                    reuse = True
            except Exception:
                reuse = False
        if reuse:
            print(f"  {fn}: cached, {want} books (reused)")
        else:
            body = get(f"{DL}/catalog/{fn}")
            with open(path, "wb") as f:
                f.write(body)
            data = json.loads(body.decode("utf-8"))
            got = len(data.get("books", []))
            status = "OK" if got == want else f"MISMATCH want={want} got={got}"
            print(f"  {fn}: {len(body)} B md5={md5(body)} books={got} {status}")
            if got != want:
                raise SystemExit(f"shard {fn} count mismatch: {status}")
        paths.append(path)
    return paths


def load_books(cache_dir):
    """Load all cached books (index + shards must already be downloaded).
    Returns a list of raw book dicts."""
    with open(os.path.join(cache_dir, "index.json"), "rb") as f:
        index = json.loads(f.read().decode("utf-8"))
    books = []
    for entry in index["shards"]:
        fn = shard_filename(entry)
        with open(os.path.join(cache_dir, fn), "rb") as f:
            data = json.loads(f.read().decode("utf-8"))
        books.extend(data.get("books", []))
    return books, index


# Fields we actually use downstream (personalization). Others are kept in
# the raw records but not required by the model.
FIELDS_OF_INTEREST = ["id", "slug", "title", "author", "category",
                      "description", "views", "downloads", "rating",
                      "reviews_count", "created_at", "language",
                      "page_count", "cover_image_url"]


def field_report(books):
    """Count, per field, how many records carry a non-null, non-empty value.
    Returns {field: count}."""
    report = {}
    for field in FIELDS_OF_INTEREST:
        n = 0
        for b in books:
            v = b.get(field)
            if v is None:
                continue
            if isinstance(v, str) and v.strip() == "":
                continue
            n += 1
        report[field] = n
    # Also list any fields present in the data that we did not enumerate.
    extra = set()
    for b in books[:500]:
        extra.update(b.keys())
    report["_all_keys_seen_in_first_500"] = sorted(extra)
    return report


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    cache_dir = DEFAULT_CACHE
    if "--cache-dir" in argv:
        i = argv.index("--cache-dir")
        cache_dir = argv[i + 1]
        del argv[i:i + 2]
    do_download = "--download" in argv
    do_report = "--report" in argv
    if not do_download and not do_report:
        print(__doc__)
        return 2
    t0 = time.time()
    if do_download:
        print(f"== downloading catalog index + shards -> {cache_dir}")
        index = download_index(cache_dir)
        download_shards(index, cache_dir)
        print(f"download done in {time.time() - t0:.1f}s")
    if do_report:
        books, index = load_books(cache_dir)
        print(f"== field report: {len(books)} books loaded "
              f"(index total={index.get('total')})")
        rep = field_report(books)
        for field in FIELDS_OF_INTEREST:
            n = rep[field]
            print(f"  {field:16s} {n:6d} / {len(books)} "
                  f"({100.0 * n / len(books):5.1f}%)")
        print("  all keys seen in first 500 records:")
        print(f"    {rep['_all_keys_seen_in_first_500']}")
        slugs = [b.get("slug") for b in books]
        print(f"  records with a slug: {sum(1 for s in slugs if s)}")
        print(f"  duplicate slugs: {len(slugs) - len(set(slugs))}")
        print(f"  report done in {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
