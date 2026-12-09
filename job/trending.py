#!/usr/bin/env python3
"""trending.py — trending books from user behavior events.

Input: a list of event dicts:
    {"book_slug": str, "event_type": "view" | "like", "created_at": ISO-8601}

Output (trending.json):
    {"generated_at": ISO-8601 UTC,
     "note": "Aggregate counts only — no per-user data.",
     "window_7d":  [{"slug","title","author","views","likes","velocity"} ...],
     "window_30d": [...]}

Windows are relative to `now` (default: current UTC time). For each window:
  * views/likes = event counts inside the window.
  * velocity   = current-window total events / previous equal-length window
                 total events. Previous window empty -> velocity = current
                 total (all-new), 0 events -> 0.0. A velocity > 1 means the
                 book is accelerating; < 1 means it is cooling off.
Ranking: by total events (views + likes) in the window, ties broken by
views, then slug for determinism.

HONESTY: there are ZERO real user behavior events yet (the Neon events
table is being written by the 001b worker and does not exist yet —
owner decision 2026-12-09: events live in Neon as the fast buffer,
archive.org is the permanent store). Trending from real events is
therefore EMPTY until the app starts logging events. This module never
fabricates events as real — the only synthetic events live in
test_events_fixture.json, clearly labeled "TEST DATA ONLY — never upload
as real", used to prove the computation end-to-end.
"""
import json
import os
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
FIXTURE_PATH = os.path.join(HERE, "test_events_fixture.json")


def parse_ts(s):
    """Parse an ISO-8601 timestamp (handles trailing Z)."""
    if isinstance(s, datetime):
        return s
    s = str(s).strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def compute_trending(events, books_by_slug=None, now=None, top_n=20):
    """Compute trending windows from an events list.
    books_by_slug: {slug: {"title":..., "author":...}} for enrichment
    (missing slugs get title/author None)."""
    now = now or datetime.now(timezone.utc)
    books_by_slug = books_by_slug or {}
    out = {"generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
           "note": "Aggregate counts only — no per-user data.",
           "window_7d": [], "window_30d": []}
    for days, key in ((7, "window_7d"), (30, "window_30d")):
        cur_start = now - timedelta(days=days)
        prev_start = now - timedelta(days=2 * days)
        # slug -> [views_cur, likes_cur, views_prev, likes_prev]
        agg = {}
        for ev in events:
            slug = ev.get("book_slug")
            etype = ev.get("event_type")
            if not slug or etype not in ("view", "like"):
                continue
            try:
                ts = parse_ts(ev.get("created_at"))
            except Exception:
                continue
            row = agg.setdefault(slug, [0, 0, 0, 0])
            col = 0 if etype == "view" else 1
            if ts >= cur_start:
                row[col] += 1
            elif ts >= prev_start:
                row[col + 2] += 1
        ranked = []
        for slug, (vc, lc, vp, lp) in agg.items():
            cur_total = vc + lc
            prev_total = vp + lp
            if cur_total == 0:
                continue
            if prev_total > 0:
                velocity = round(cur_total / prev_total, 3)
            else:
                velocity = float(cur_total)  # all-new in this window
            meta = books_by_slug.get(slug, {})
            ranked.append({
                "slug": slug,
                "title": meta.get("title"),
                "author": meta.get("author"),
                "views": vc,
                "likes": lc,
                "velocity": velocity,
            })
        ranked.sort(key=lambda r: (-(r["views"] + r["likes"]), -r["views"],
                                   r["slug"]))
        out[key] = ranked[:top_n]
    return out


def make_test_fixture():
    """Synthetic events with KNOWN expected counts, to prove the computation.
    'now' for the fixture is 2026-12-09T00:00:00Z.
    Design (all slugs are invented test slugs, not real books):
      * test-book-alpha:   10 views + 2 likes in last 7d;  4 views in prev 7d
      * test-book-beta:     5 views in last 7d; 10 views in prev 7d (cooling)
      * test-book-gamma:    3 views + 3 likes in last 30d, none in last 7d
      * test-book-delta:    1 view 45 days ago (outside both windows)
      * test-book-epsilon:  2 views in prev 7d only (0 in current -> excluded)
    Expected 30d ranking: alpha (16) > beta (15) > gamma (6) > epsilon (2).
      30d velocity: alpha 16.0, beta 15.0, gamma 6.0, epsilon 2.0
      (nothing in the previous 30d for any of them).
      delta excluded (0 in window; its 1 view sits in the previous 30d).
    Expected 7d ranking: alpha (12) > beta (5); epsilon excluded (0 in
      current 7d window — its 2 views are in the previous 7d only).
    Expected 7d velocity: alpha 12/4 = 3.0 ; beta 5/10 = 0.5.
    """
    base = datetime(2026, 12, 9, tzinfo=timezone.utc)
    events = []

    def add(slug, etype, days_ago, n=1):
        for _ in range(n):
            ts = base - timedelta(days=days_ago)
            events.append({"book_slug": slug, "event_type": etype,
                           "created_at": ts.strftime("%Y-%m-%dT%H:%M:%SZ")})

    add("test-book-alpha", "view", 1, 10)
    add("test-book-alpha", "like", 2, 2)
    add("test-book-alpha", "view", 10, 4)   # previous 7d window
    add("test-book-beta", "view", 3, 5)
    add("test-book-beta", "view", 12, 10)   # previous 7d window
    add("test-book-gamma", "view", 20, 3)
    add("test-book-gamma", "like", 25, 3)
    add("test-book-delta", "view", 45, 1)   # outside both windows
    add("test-book-epsilon", "view", 10, 2)  # prev window only
    fixture = {
        "header": "TEST DATA ONLY — never upload as real. "
                  "Synthetic events to prove the trending computation "
                  "end-to-end. Slugs are invented; no real user data.",
        "now": "2026-12-09T00:00:00Z",
        "events": events,
    }
    return fixture


def write_fixture(path=FIXTURE_PATH):
    fixture = make_test_fixture()
    with open(path, "w", encoding="utf-8") as f:
        json.dump(fixture, f, ensure_ascii=False, indent=2)
    print(f"wrote {path}: {len(fixture['events'])} synthetic events")
    return fixture


def load_events(path):
    """Load an events file. Accepts either a bare list of events or a dict
    with an 'events' key (as the fixture uses)."""
    with open(path, encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        return data.get("events", []), data.get("now")
    return data, None


if __name__ == "__main__":
    fixture = write_fixture()
    now = parse_ts(fixture["now"])
    result = compute_trending(fixture["events"], now=now, top_n=20)
    print(json.dumps(result, ensure_ascii=False, indent=2))
