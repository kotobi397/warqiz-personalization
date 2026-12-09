#!/usr/bin/env python3
"""content_model.py — pure-stdlib TF-IDF content model for kotobi.xyz books.

Pure Python standard library ONLY (no scikit-learn on this VM).
Text is Arabic-first; normalization follows the project's exact folding rules:

    أ إ آ ٱ  -> ا        ؤ -> و        ئ -> ي
    ة -> ه               ى -> ي
    strip diacritics U+064B-U+0652 and U+0670
    strip tatweel U+0640
    collapse whitespace

Document text = title (x3) + author (x3) + category (x2) + description (x1,
truncated to MAX_DESC_CHARS). Field weights make same-author / same-title
matches dominate, which is what "similar books" should mean here.

Model:
    build_model(books) -> dict with:
        vocab:        term -> term_id
        idf:          list[float] per term_id
        doc_vecs:     list per doc of [(term_id, tfidf_weight)] (L2-normalized)
        inv_index:    term_id -> [(doc_idx, weight)]
        slug_to_idx / idx_to_slug
        n_docs, vocab_size, build_seconds

Similarity is cosine over L2-normalized sparse vectors, computed through
the inverted index (no O(N^2) dense matrix — 63k docs stay feasible).

    similar_books(model, slug, n=10) -> [(slug, score)]
    user_profile(model, event_slugs, weights=None) -> [(term_id, weight)]
    recommend_for_user(model, event_slugs, n=10, exclude_seen=True)
        -> [(slug, score, reason_slug)]
        reason_slug = the seen book most similar to the recommendation
        ("because you read X").
"""
import math
import re
import time
from collections import Counter, defaultdict

# ---------------------------------------------------------------------------
# Arabic folding — EXACT rules from the task spec. Documented here so the
# on-device (Dart) implementation can copy them verbatim.
# ---------------------------------------------------------------------------
FOLD_MAP = str.maketrans({
    "\u0623": "\u0627",  # أ -> ا
    "\u0625": "\u0627",  # إ -> ا
    "\u0622": "\u0627",  # آ -> ا
    "\u0671": "\u0627",  # ٱ -> ا
    "\u0624": "\u0648",  # ؤ -> و
    "\u0626": "\u064a",  # ئ -> ي
    "\u0629": "\u0647",  # ة -> ه
    "\u0649": "\u064a",  # ى -> ي
})
# Diacritics U+064B-U+0652, superscript alef U+0670, tatweel U+0640.
STRIP_CHARS = "".join(chr(c) for c in range(0x064B, 0x0653)) + "\u0670\u0640"

_TOKEN_RE = re.compile(r"[\w]+", re.UNICODE)

# Common Arabic function words — carry no topical signal. Kept short and
# conservative; content words are never stopwords here.
# NOTE: this list is matched RAW (see _RAW_STOPWORDS below) — it is NOT
# folded at import, because folding collides 'على' with the name 'علي'.
_STOPWORDS_RAW = """
في من إلى على أن إن أنّ كان كانت يكون تكون هو هي هم هن نحن أنا أنت أنتم هذا هذه
ذلك تلك هنا هناك ما لا لم لن قد عن مع بعد قبل بين عند لدى كما لكن ثم أو و ثم إذا
كل بعض غير أي الذي التي الذين اللاتي اللواتي من هو هي كانوا كنّا ليس ليست
فوق تحت أمام خلف نحو حول دون منذ حتى إما أما حيث حين بينما عندما لأن لكي
كي لو لولا إلا سوى عدا خلال أثناء ضد عبر رغم رغم أن أيضا أيضا كذلك مثل
أيضا فقط أول ثاني ثالث واحد اثنان ثلاثة أربعة خمسة ستة سبعة ثمانية تسعة عشرة
بن ابو أبي أم أخ أخت إلى
the and of to in a an is are was were for on with by from as at it its this
that these those be been has have had will would can could should may might
"""

MAX_DESC_CHARS = 500     # description truncated before tokenizing
MIN_DF = 3               # drop terms appearing in fewer than 3 books
MAX_DF = 2000            # drop terms appearing in more than 2000 books:
                         # near-stopwords ('other' category 28,941 docs,
                         # 'كتاب' 10,802, 'الله' 8,965, 'محمد' 8,746,
                         # 'عبد' 8,014, 'تاليف' 6,468, 'sciences' 5,734,
                         # 'islamic' 5,718, 'علي' 3,583, ...) whose huge
                         # posting lists make scoring ~5-30x slower for
                         # almost no signal (lowest idf). Measured
                         # 2026-12-09: no cap -> a single similar_books()
                         # query costs 0.1-0.2s and the full 63k-doc index
                         # would take ~2-3h; cap 5000 -> 34ms/query (the
                         # 'علي' list alone costs most of it); cap 2000 ->
                         # ~7ms/query, full index ~8 min. The cost is
                         # small: these are generic words; same-author
                         # matching still works via surnames and other
                         # name tokens (verified on the 3-book check).
MAX_VOCAB = 200000       # keep the highest-df terms if vocab explodes


def normalize_text(s):
    """Apply the exact Arabic folding rules + lowercase Latin + whitespace
    collapse. Returns a plain string."""
    if not s:
        return ""
    s = str(s).translate(FOLD_MAP)
    for ch in STRIP_CHARS:
        s = s.replace(ch, "")
    s = s.lower()
    return " ".join(s.split())


# Stopwords are matched on the RAW token (diacritics/tatweel stripped,
# BEFORE alef/hamza folding) — because folding collides distinct words:
# 'على' (preposition, a stopword) and 'علي' (a very common first name)
# both fold to 'علي'. Matching post-folding would delete the NAME 'علي'
# from every author/title (measured 2026-12-09: 'علي' df 15,035 vanished
# from the vocabulary under folded matching). Raw matching keeps the name
# and drops the preposition. Any frequent residue is caught by MAX_DF.
_RAW_STOPWORDS = frozenset(_STOPWORDS_RAW.split())


def _strip_diacritics(s):
    """Strip diacritics U+064B-U+0652 + U+0670 and tatweel U+0640 only
    (no letter folding). Used before tokenizing so combining marks never
    split a word at the regex stage."""
    for ch in STRIP_CHARS:
        s = s.replace(ch, "")
    return s


def tokenize(s):
    """Tokenize: strip diacritics/tatweel, split on non-word chars, drop
    raw stopwords / 1-char tokens / pure-digit tokens, THEN fold the
    survivors with the Arabic folding rules."""
    out = []
    if not s:
        return out
    for raw in _TOKEN_RE.findall(_strip_diacritics(str(s))):
        if len(raw) < 2:
            continue
        if raw.isdigit():
            continue
        if raw in _RAW_STOPWORDS:
            continue
        tok = normalize_text(raw)
        if len(tok) < 2 or tok.isdigit():
            continue
        out.append(tok)
    return out


def book_tokens(book):
    """Weighted token multiset for one book record.
    Returns a Counter of term -> weighted count."""
    c = Counter()
    for tok in tokenize(book.get("title") or ""):
        c[tok] += 3
    for tok in tokenize(book.get("author") or ""):
        c[tok] += 3
    for tok in tokenize(book.get("category") or ""):
        c[tok] += 2
    desc = (book.get("description") or "")[:MAX_DESC_CHARS]
    for tok in tokenize(desc):
        c[tok] += 1
    return c


def build_model(books, max_desc_chars=MAX_DESC_CHARS, min_df=MIN_DF,
                max_vocab=MAX_VOCAB, max_df=MAX_DF):
    """Build the TF-IDF model over `books` (list of catalog records).
    Books without a slug are skipped. Returns the model dict."""
    global MAX_DESC_CHARS
    t0 = time.time()
    docs = []
    slugs = []
    seen_slugs = set()
    n_dup_slugs = 0
    for b in books:
        slug = b.get("slug")
        if not slug:
            continue
        if slug in seen_slugs:
            # Duplicate slug in the catalog (581 extra records measured
            # 2026-12-09: e.g. «لسان العرب» appears under several ids).
            # The slug is the model's key, so keep the FIRST record only
            # and count the rest — never silently overwrite.
            n_dup_slugs += 1
            continue
        seen_slugs.add(slug)
        docs.append(book_tokens(b))
        slugs.append(slug)
    n_docs = len(docs)

    # Document frequency.
    df = Counter()
    for c in docs:
        for term in c:
            df[term] += 1
    # min_df / max_df filter, then cap vocab by highest df.
    terms = [t for t, d in df.items() if min_df <= d <= max_df]
    n_dropped_high_df = sum(1 for d in df.values() if d > max_df)
    terms.sort(key=lambda t: -df[t])
    terms = terms[:max_vocab]
    vocab = {t: i for i, t in enumerate(terms)}
    vocab_size = len(vocab)
    idf = [0.0] * vocab_size
    for term, tid in vocab.items():
        idf[tid] = math.log((n_docs + 1) / (df[term] + 1)) + 1.0

    # TF-IDF vectors, L2-normalized; inverted index built alongside.
    doc_vecs = []
    inv_index = defaultdict(list)
    for di, c in enumerate(docs):
        vec = []
        norm_sq = 0.0
        for term, wcount in c.items():
            tid = vocab.get(term)
            if tid is None:
                continue
            # sublinear tf: 1 + log(count)
            w = (1.0 + math.log(wcount)) * idf[tid]
            vec.append((tid, w))
            norm_sq += w * w
        norm = math.sqrt(norm_sq) or 1.0
        vec = [(tid, w / norm) for tid, w in vec]
        doc_vecs.append(vec)
        for tid, w in vec:
            inv_index[tid].append((di, w))

    build_seconds = time.time() - t0
    model = {
        "vocab": vocab,
        "idf": idf,
        "doc_vecs": doc_vecs,
        "inv_index": dict(inv_index),
        "slug_to_idx": {s: i for i, s in enumerate(slugs)},
        "idx_to_slug": slugs,
        "n_docs": n_docs,
        "n_dup_slugs_skipped": n_dup_slugs,
        "n_terms_dropped_high_df": n_dropped_high_df,
        "vocab_size": vocab_size,
        "build_seconds": build_seconds,
        "params": {"max_desc_chars": max_desc_chars, "min_df": min_df,
                   "max_vocab": max_vocab, "max_df": max_df},
    }
    return model


def _top_from_scores(scores, idx_to_slug, n, exclude_idx=frozenset()):
    """scores: dict doc_idx -> cosine. Return top-n [(slug, score)]."""
    import heapq
    heap = []
    for di, sc in scores.items():
        if di in exclude_idx or sc <= 0:
            continue
        if len(heap) < n:
            heapq.heappush(heap, (sc, di))
        elif sc > heap[0][0]:
            heapq.heapreplace(heap, (sc, di))
    heap.sort(reverse=True)
    return [(idx_to_slug[di], sc) for sc, di in heap]


def _score_against(vec, model):
    """Cosine scores of one L2-normalized sparse vector against all docs,
    via the inverted index. Returns {doc_idx: score}.
    Hot loop uses a flat float array + touched list (no dict hashing per
    posting) — measured ~3-4x faster than a defaultdict here."""
    n_docs = model["n_docs"]
    scores = [0.0] * n_docs
    touched = []
    inv = model["inv_index"]
    for tid, w in vec:
        for di, w2 in inv.get(tid, ()):
            if scores[di] == 0.0:
                touched.append(di)
            scores[di] += w * w2
    out = {di: scores[di] for di in touched}
    for di in touched:
        scores[di] = 0.0
    return out


def similar_books(model, slug, n=10):
    """Top-n most similar books to `slug`. Returns [(slug, score)]."""
    idx = model["slug_to_idx"].get(slug)
    if idx is None:
        return []
    scores = _score_against(model["doc_vecs"][idx], model)
    return _top_from_scores(scores, model["idx_to_slug"], n,
                            exclude_idx={idx})


def user_profile(model, event_slugs, weights=None):
    """Weighted term vector from the user's seen books.
    event_slugs: list of slugs the user read/liked (order = recency order
    is NOT assumed; pass weights to weight them, e.g. recency).
    Returns an L2-normalized sparse vector [(term_id, weight)]."""
    vec = defaultdict(float)
    seen = 0
    for i, slug in enumerate(event_slugs):
        idx = model["slug_to_idx"].get(slug)
        if idx is None:
            continue
        w = 1.0 if weights is None else float(weights[i])
        for tid, tw in model["doc_vecs"][idx]:
            vec[tid] += w * tw
        seen += 1
    if not vec:
        return []
    norm = math.sqrt(sum(v * v for v in vec.values())) or 1.0
    return [(tid, v / norm) for tid, v in vec.items()]


def recommend_for_user(model, event_slugs, n=10, exclude_seen=True,
                       weights=None):
    """Top-n recommendations for a user from their seen slugs.
    Returns [(slug, score, reason_slug)] where reason_slug is the seen book
    most similar to the recommendation ("because you read X")."""
    seen_idx = set()
    seen_slugs = []
    for slug in event_slugs:
        idx = model["slug_to_idx"].get(slug)
        if idx is not None:
            seen_idx.add(idx)
            seen_slugs.append(slug)
    if not seen_slugs:
        return []
    profile = user_profile(model, seen_slugs, weights=weights)
    if not profile:
        return []
    scores = _score_against(profile, model)
    exclude = seen_idx if exclude_seen else frozenset()
    top = _top_from_scores(scores, model["idx_to_slug"], n, exclude_idx=exclude)
    # Reason: for each recommendation, the seen book with max cosine.
    results = []
    for slug, score in top:
        cand_idx = model["slug_to_idx"][slug]
        cand_vec = dict(model["doc_vecs"][cand_idx])
        best_slug, best_sc = None, -1.0
        for s in seen_slugs:
            si = model["slug_to_idx"][s]
            sc = 0.0
            for tid, w in model["doc_vecs"][si]:
                cw = cand_vec.get(tid)
                if cw is not None:
                    sc += w * cw
            if sc > best_sc:
                best_sc, best_slug = sc, s
        results.append((slug, score, best_slug))
    return results


def similar_index(model, n=10, limit=None):
    """Full book -> top-n similar map for the public similar-books.json.
    limit: only compute for the first `limit` docs (dev/testing)."""
    out = {}
    total = model["n_docs"] if limit is None else min(limit, model["n_docs"])
    for di in range(total):
        slug = model["idx_to_slug"][di]
        sims = _top_from_scores(
            _score_against(model["doc_vecs"][di], model),
            model["idx_to_slug"], n, exclude_idx={di})
        out[slug] = [{"slug": s, "score": round(sc, 4)} for s, sc in sims]
    return out
