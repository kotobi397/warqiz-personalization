# Events encryption spec — Warqiz / kotobi.xyz AI personalization

Date: 2026-12-09. Status: **DECIDED (owner decision 2026-12-09)** —
"neon وسيط لانه به تخزن البيانات بسرعة وبعدها تحفض في archive دائم"
(Neon is a buffer because data is stored in it quickly and then saved
permanently in archive). This spec is the binding design; it is not a
proposal awaiting a decision.

## The decision (exact)

1. **Neon is the FAST WRITE BUFFER** for user browsing events
   (`public.user_book_events`, see `sql/001b_events_neon.sql`).
   **Archive.org is the permanent store.** Neon rows are deleted ONLY
   after verified arrival in Archive — the existing established pattern.
   Do not change it.
2. **Browsing events are SENSITIVE data.** They MUST be encrypted before
   landing on archive.org, per the standing rule that all sensitive data
   on archive.org is encrypted. **Never publish raw user browsing
   history as public files.**
3. **Aggregate public files stay PLAINTEXT** — `personalization/trending.json`
   and `personalization/similar-books.json` contain no user data
   (aggregate counts only).

## Source of this envelope — what the local fork actually contains

The local fork `~/workspace/kotobi-site` is **stale** and was used as
reference only. Findings, verified by grep on 2026-12-09:

- `TABLES_ENCRYPTION_KEY`, `createCipheriv`, `aes-256-gcm` (Node crypto):
  **NOT FOUND anywhere in the fork.** The C1 whole-file table encryption
  (live on the Worker since 2026-10-23) is not in this checkout, so its
  exact envelope **cannot** be extracted from here. Do not claim otherwise.
- The site's **one proven AES-GCM envelope in this fork** is
  `src/lib/archive-messages.server.ts` (`MESSAGES_ENCRYPTION_KEY`,
  private messages, live). This spec adopts that envelope exactly, so a
  Python-encrypted events file is decryptable by the Worker's WebCrypto
  code with no new crypto design.
- `src/utils/security.ts` `encryptData` is only base64 — NOT encryption,
  irrelevant here.
- **No flush/buffer code exists in the fork** (`archive_write_buffer`,
  flush endpoint: zero hits). The existing 5-minute Neon→Archive flush
  lives in the Cloudflare Worker, not in this repo. The verification
  pattern below therefore mirrors (a) the established rule "delete only
  after verified arrival" and (b) the job's existing
  `job/archive_writer.py::verify_public()` (public GET + MD5 match, with
  the propagation-lag caveat). It does **not** copy a flush function from
  the fork, because there is none to copy.

## Algorithm

- **AES-256-GCM**, no AAD, no additional associated data.
- Key: **32 bytes** (256-bit).
- IV/nonce: **12 random bytes** (`crypto.getRandomValues` / `os.urandom(12)`),
  fresh per file. Never reuse an IV with the same key.
- Auth tag: **16 bytes**, appended to the ciphertext by the encryptor
  (WebCrypto and Python `cryptography` both do this — it is not a
  separate field).

## Exact envelope byte layout (whole-file encryption)

The plaintext is the whole day's events file as **UTF-8 JSONL**
(one event object per line, keys `id`, `user_id`, `book_slug`,
`book_id`, `event_type`, `created_at` — same columns as the Neon table).
The file is encrypted as ONE blob, matching the site's whole-file
(tableStore) pattern. There is no per-row encryption.

```
plaintext  = UTF-8 bytes of the JSONL file
iv         = 12 random bytes
ct||tag    = AES-256-GCM-encrypt(key, iv, plaintext, aad=None)
             = ciphertext bytes followed by the 16-byte GCM auth tag
file bytes = ASCII text, exactly:
             base64(iv) + "." + base64(ct||tag)
             (standard base64 WITH padding, "." is 0x2E, one line, no
             trailing newline required; a trailing newline is tolerated
             by the decryptor, which strips whitespace first)
```

Concrete sizes: `base64(12 bytes)` = 16 chars; `base64(N+16 bytes)` =
`4*ceil((N+16)/3)` chars. Example: a 10,000-byte JSONL day file becomes
a ~13,360-char ASCII file.

File name on archive.org (item `kotobi-xyz-data`):

```
personalization/events/YYYY-MM-DD.jsonl.enc
```

The `.enc` suffix is mandatory — it is the marker that the file is
ciphertext, not a public JSONL file. A `.jsonl` (unencrypted) events
file must NEVER be uploaded.

### Python (job side — encrypt)

```python
import base64, os
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

key = base64.b64decode(os.environ["PERSONALIZATION_EVENTS_KEY"])  # 32 bytes
assert len(key) == 32
iv = os.urandom(12)
ct_tag = AESGCM(key).encrypt(iv, plaintext_utf8_bytes, None)  # ct || 16-byte tag
envelope = base64.b64encode(iv).decode() + "." + base64.b64encode(ct_tag).decode()
```

`AESGCM.encrypt` output is exactly `ciphertext || tag`, which is what
WebCrypto's `subtle.encrypt` returns — the two are byte-compatible.

### Python (job side — decrypt, for verification)

```python
iv_b64, ct_b64 = envelope.strip().split(".", 1)
pt = AESGCM(key).decrypt(base64.b64decode(iv_b64), base64.b64decode(ct_b64), None)
# raises cryptography.exceptions.InvalidTag on any tamper — treat as FAILED verification
```

### Worker (future — decrypt, WebCrypto)

Mirror `archive-messages.server.ts` `seal`/`open`, with ONE deliberate
difference (see "Compatibility notes"):

```js
// key: import the RAW 32 bytes, do NOT SHA-256 them (see below)
const raw = Uint8Array.from(atob(process.env.PERSONALIZATION_EVENTS_KEY), c => c.charCodeAt(0));
const key = await crypto.subtle.importKey("raw", raw, "AES-GCM", false, ["decrypt"]);
const [ivB64, ctB64] = envelope.trim().split(".");
const pt = await crypto.subtle.decrypt(
  { name: "AES-GCM", iv: Uint8Array.from(atob(ivB64), c => c.charCodeAt(0)) },
  key,
  Uint8Array.from(atob(ctB64), c => c.charCodeAt(0)),
);
const events = new TextDecoder().decode(pt).trim().split("\n").map(JSON.parse);
```

## Key spec

- **Value: 32 random bytes, base64-encoded** (44 chars with padding).
- **Env var: `PERSONALIZATION_EVENTS_KEY`** (GitHub Actions secret for
  the job; Cloudflare Dashboard secret for the Worker — see below).
- **The owner supplies the value. NEVER generate or store a key value
  yourself, never write a real key in any file, in chat, or in a log.**
  Owner generation (owner runs this, agent never sees the output):
  `openssl rand -base64 32` — output is the 44-char value.
- The key is a **single shared key** for all days' events files
  (per-file random IV gives each file unique ciphertext). Key rotation,
  if ever needed, means: new key encrypts new days only; old days keep
  decrypting under the old key — keep the old key stored until its days
  are re-encrypted or expired. No rotation is planned now.

## Where the same key must also be stored (owner step)

The Python job encrypts; the **Worker must be able to decrypt later**
(for per-user recommendation reads / audits). The same value must exist
in both places:

1. **GitHub repo secret `PERSONALIZATION_EVENTS_KEY`** — for the daily
   job (see `deploy/SECRETS.md`). Owner adds it in
   Settings → Secrets and variables → Actions.
2. **Cloudflare Dashboard secret `PERSONALIZATION_EVENTS_KEY`** — for
   future Worker decryption. Owner adds it in Cloudflare Dashboard →
   Workers & Pages → `kotobi` → Settings → Variables → Add secret.
   This is an owner step; it is NOT needed until Worker-side decryption
   is built, but the value must be the SAME string in both places.

Do NOT put the key in `wrangler.toml`, in the repo, in Supabase, or in
Neon. If a key value is ever pasted in chat or a file, it is EXPOSED:
rotate it (generate a new one, replace in both places above) and
re-encrypt any files written under the exposed key.

## Compatibility notes — read before writing the Worker decryptor

1. **Key derivation differs from the messages helper on purpose.**
   `archive-messages.server.ts` derives its key as
   `SHA-256(UTF-8(secret string))`. The events key is used **RAW**:
   the 32 base64-decoded bytes ARE the key. A Worker decryptor that
   SHA-256s `PERSONALIZATION_EVENTS_KEY` will FAIL to decrypt job
   files. Import raw (code above).
2. **AAD is empty / none on both sides.** Do not add AAD later without
   changing both sides together.
3. **Base64 is standard (with `+`, `/`, `=`), not URL-safe.**
   `btoa`/`atob` in the Worker and Python `base64.b64encode` agree.
4. **The `TABLES_ENCRYPTION_KEY` envelope is unverified.**
   The live Worker's table-encryption helper is not in the local fork,
   so this spec does NOT claim compatibility with it. Before the Worker
   decrypts events files in production, check the LIVE repo's table
   encryption helper: if it uses a different envelope (e.g. binary
   `IV||ct||tag` file, or a SHA-256-derived key), the Worker decryptor
   for events must follow THIS spec, not that helper — or the job must
   be changed to match, as one deliberate change, verified by a
   round-trip test (encrypt in Python → decrypt in the Worker).
   **Live check owed:** read the table-encryption code from the live
   repo (GitHub `kotobi397/remix-of-ahla-welcome`, main) and confirm
   whether its envelope matches this spec or differs.
5. **Round-trip proof required before first real day is trusted:**
   encrypt a test JSONL in Python with the real key, decrypt it in the
   Worker (or with the Worker code path) and confirm byte-identical
   plaintext. A Python-only round-trip proves nothing about the Worker.

## Verification procedure (after PUT — delete ONLY on success)

Mirrors the established Neon-buffer rule and the job's existing
`verify_public()` pattern. A successful PUT is NOT proof — archive.org
serves stale content after overwrites (observed lag: minutes to HOURS;
see `~/AGENTS.md` MARLOWE correction 2026-10-29). A mismatch right
after upload means "recheck later", NOT "upload failed".

For each day `YYYY-MM-DD`, in order — stop at the first failure and
retry later; NEVER delete Neon rows for a day whose verification failed:

1. **Snapshot the day from Neon.** `SELECT id, user_id, book_slug,
   book_id, event_type, created_at FROM public.user_book_events WHERE
   created_at >= 'YYYY-MM-DD' AND created_at < 'YYYY-MM-DD'::date + 1
   ORDER BY created_at, id`. Record `n_neon` (row count) and the
   sorted list of `id`s. Build the JSONL plaintext from exactly these
   rows. (Empty day: `n_neon = 0` — still write the file? NO. Skip the
   day entirely: no file, no delete. An empty encrypted file proves
   nothing and wastes a PUT.)
2. **Encrypt** per this spec; compute `md5_envelope` of the ASCII
   envelope bytes.
3. **PUT** to `https://s3.us.archive.org/kotobi-xyz-data/personalization/events/YYYY-MM-DD.jsonl.enc`
   (S3 API, `ARCHIVE_S3_*` keys). Retry transient 5xx; do NOT re-PUT
   repeatedly on success — one accepted PUT is enough.
4. **Public GET** `https://archive.org/download/kotobi-xyz-data/personalization/events/YYYY-MM-DD.jsonl.enc`
   (no credentials). Check HTTP 200, `md5(public_bytes) ==
   md5_envelope`. If mismatch: wait (propagation lag) and re-GET;
   back off up to a few hours across runs. NEVER proceed to step 5 on
   a mismatch.
5. **Decrypt the PUBLIC bytes with the same key** (Python decrypt
   above, key from `PERSONALIZATION_EVENTS_KEY`). `InvalidTag` or any
   parse failure = FAILED verification, stop.
6. **Row-count match:** parse the decrypted JSONL, count rows
   `n_archive`. Require `n_archive == n_neon` AND the sorted `id`
   list from the decrypted file equals the Neon `id` list. A count
   match alone is not enough — ids must match.
7. **Only then DELETE from Neon:**
   `DELETE FROM public.user_book_events WHERE id = ANY($1)` with the
   verified id list (or the same date-range predicate used in step 1,
   AFTER the id-list check passed). Log `deleted N rows for YYYY-MM-DD`.
8. **90-day ceiling (independent of the daily flush):** rows older than
   90 days are pruned even if a daily flush was missed — BUT only
   after their day's file passed steps 4–6. The 90-day prune is a
   ceiling, not a deadline: a missed flush delays pruning, it never
   justifies deleting unverified rows.
   `DELETE FROM public.user_book_events WHERE created_at < now() - interval '90 days'`
   — run ONLY for days whose encrypted file already verified.

Failure mode summary: any failure at steps 3–6 → rows stay in Neon,
the day is retried on the next run, nothing is deleted, nothing is
re-encrypted from scratch (the same plaintext + same key re-encrypts
with a fresh IV; re-PUT overwrites the same remote key — allowed,
because the file is append-only per day and the content is identical).

## What stays plaintext

- `personalization/trending.json` — aggregate top books per 7d/30d
  window (counts only, no user identifiers).
- `personalization/similar-books.json` — book-to-book similarity
  (aggregate co-occurrence, no user data).
- The book catalog and all other existing public files — unchanged.

## What is NEVER published

- Raw (unencrypted) events JSONL — never upload a `.jsonl` events file.
- Per-user recommendation files — per-user assembly happens ON-DEVICE
  (app downloads only the aggregate plaintext files plus the user's OWN
  events via the Worker/Neon read path for that user). No per-user file
  is ever written to public archive.org, encrypted or not — an
  encrypted per-user file would still leak metadata (existence, size,
  update pattern) and is not needed.
- The key itself, in any file, log, chat message, or artifact.

## Still to build (not this spec)

- The daily flush script itself (read Neon day → encrypt → PUT →
  verify → delete). Env vars are provisioned in the workflow now; the
  script is a separate build.
- The Worker decryptor (future; needs the live-repo envelope check in
  "Compatibility notes" item 4 first).
- App-side event logging writing to Neon via the Worker (server-side
  only — the app never talks to Neon directly and never holds the key).
