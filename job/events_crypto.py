#!/usr/bin/env python3
"""events_crypto.py — AES-256-GCM for the encrypted events flush.

ENVELOPE — per ENCRYPTION_SPEC.md (DECIDED, owner decision 2026-12-09;
this file was reconciled against the spec on 2026-12-09, see "Reconciliation"
below). The spec adopts the site's proven whole-file AES-GCM envelope
(`archive-messages.server.ts` seal/open), so a Python-encrypted events
file is decryptable by the Worker's WebCrypto code with no new crypto design.

    plaintext = UTF-8 JSONL, one event object per line, keys
                id, user_id, book_slug, book_id, event_type, created_at
                (same columns as Neon table public.user_book_events)
    iv        = 12 random bytes, fresh per file, never reused with one key
    ct||tag   = AES-256-GCM-encrypt(key, iv, plaintext, aad=None)
                (ciphertext followed by the 16-byte GCM auth tag)
    file bytes = ASCII text, exactly:
                 base64(iv) + "." + base64(ct||tag)
                 (standard base64 WITH padding, "." is 0x2E, one line;
                 a trailing newline is tolerated — the decryptor strips
                 whitespace first)
    key       = 32 raw bytes, base64, from env PERSONALIZATION_EVENTS_KEY.
                The bytes ARE the key — do NOT SHA-256 them (the messages
                helper derives differently; the events key is raw by spec).

RECONCILIATION 2026-12-09: the first version of this file used a PROVISIONAL
binary envelope (IV||CT||tag, no base64, no dot) because ENCRYPTION_SPEC.md
did not exist yet. The spec has now landed and this file was changed to
match it exactly: ASCII base64 envelope + dot separator. The CIPHER itself
did not change — AES-256-GCM verified against NIST vectors (see self_test)
— so only the wrapping changed; `encrypt_events_payload` /
`decrypt_events_payload` keep their names and signatures. The remote path
also changed per the spec: personalization/events/YYYY-MM-DD.jsonl.enc
(archive_writer.py). No binary-envelope file was ever uploaded, so nothing
in production depends on the provisional layout.

This file is PURE PYTHON STANDARD LIBRARY: there is no `cryptography` /
`pycryptodome` on this VM (verified 2026-12-09) and the job is stdlib-only,
so AES-256-GCM is implemented here from FIPS-197 + NIST SP 800-38D.
Its output is byte-identical to `cryptography`'s AESGCM.encrypt
(ciphertext || 16-byte tag) and to WebCrypto `subtle.encrypt` — proven by
the NIST vectors in self_test(). S-box and T-tables are GENERATED at
import from the GF(2^8) math — no hardcoded 256-entry tables, so there
is nothing to typo. Correctness is proven by the NIST test vectors in
self_test() (run: python3 events_crypto.py), NOT by trusting this code
on sight.

SECURITY RULES (owner decision 2026-12-09, ENCRYPTION_SPEC.md):
  * Browsing events are SENSITIVE. They are NEVER published raw.
  * The key comes ONLY from env PERSONALIZATION_EVENTS_KEY (32-byte
    base64). Never hardcoded, never logged, never written to a file.
  * A fresh random 12-byte IV is generated for EVERY encryption.
  * decrypt_events_payload() raises ValueError on a bad tag / bad length —
    a tampered or truncated file MUST fail loudly, never silently yield data.
  * After upload, verification (archive_writer.verify_events_upload)
    public-GETs the file, checks MD5, decrypts with the same key, and
    requires decrypted row count AND sorted id list to equal the Neon
    snapshot; Neon rows are deleted ONLY then.
"""
import base64
import json
import os
import secrets

KEY_ENV = "PERSONALIZATION_EVENTS_KEY"
IV_LEN = 12
TAG_LEN = 16

# ---------------------------------------------------------------------------
# AES over GF(2^8), polynomial x^8+x^4+x^3+x+1 (0x11b). Everything below is
# derived from this math at import time.
# ---------------------------------------------------------------------------

def _gf_mul(a, b):
    """Multiply in GF(2^8)."""
    p = 0
    for _ in range(8):
        if b & 1:
            p ^= a
        hi = a & 0x80
        a = (a << 1) & 0xFF
        if hi:
            a ^= 0x1B
        b >>= 1
    return p


def _gf_pow(a, e):
    r = 1
    while e:
        if e & 1:
            r = _gf_mul(r, a)
        a = _gf_mul(a, a)
        e >>= 1
    return r


def _rotl8(x, n):
    return ((x << n) | (x >> (8 - n))) & 0xFF


def _make_sbox():
    sbox = []
    for a in range(256):
        inv = 0 if a == 0 else _gf_pow(a, 254)
        s = inv ^ _rotl8(inv, 1) ^ _rotl8(inv, 2) ^ _rotl8(inv, 3) ^ _rotl8(inv, 4) ^ 0x63
        sbox.append(s & 0xFF)
    return sbox


_SBOX = _make_sbox()
_INV_SBOX = [0] * 256
for _i, _v in enumerate(_SBOX):
    _INV_SBOX[_v] = _i


def _xtime(a):
    a <<= 1
    if a & 0x100:
        a ^= 0x11B
    return a & 0xFF


def _make_tables():
    """T-tables for encryption (Te) and decryption (Td), generated from
    the S-boxes. Te0[a] = word(2*S[a], S[a], S[a], 3*S[a]) big-endian."""
    te = ([0] * 256 for _ in range(4))
    te0, te1, te2, te3 = te
    td = ([0] * 256 for _ in range(4))
    td0, td1, td2, td3 = td
    for a in range(256):
        s = _SBOX[a]
        s2 = _xtime(s)
        s3 = s2 ^ s
        # Te0 = word(2S, S, S, 3S) MSB-first. Te1/Te2/Te3 are the SAME
        # column rotated so each table feeds one ShiftRows offset:
        # Te1 = rotr8(Te0) = (3S, 2S, S, S); Te2 = rotr16(Te0);
        # Te3 = rotl8(Te0) = (S, S, 3S, 2S).
        te0[a] = (s2 << 24) | (s << 16) | (s << 8) | s3
        te1[a] = (te0[a] >> 8 | te0[a] << 24) & 0xFFFFFFFF
        te2[a] = (te0[a] << 16 | te0[a] >> 16) & 0xFFFFFFFF
        te3[a] = (te0[a] << 8 | te0[a] >> 24) & 0xFFFFFFFF
        si = _INV_SBOX[a]
        # decryption multipliers: 14, 9, 13, 11
        m14 = _gf_mul(si, 14)
        m9 = _gf_mul(si, 9)
        m13 = _gf_mul(si, 13)
        m11 = _gf_mul(si, 11)
        td0[a] = (m14 << 24) | (m9 << 16) | (m13 << 8) | m11
        td1[a] = (td0[a] >> 8 | td0[a] << 24) & 0xFFFFFFFF
        td2[a] = (td0[a] << 16 | td0[a] >> 16) & 0xFFFFFFFF
        td3[a] = (td0[a] << 8 | td0[a] >> 24) & 0xFFFFFFFF
    return (te0, te1, te2, te3), (td0, td1, td2, td3)


_TE, _TD = _make_tables()
_RCON = [0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x1B, 0x36,
         0x6C, 0xD8, 0xAB, 0x4D]


def _expand_key(key):
    """AES-256 key expansion -> 60 32-bit words (15 round keys)."""
    assert len(key) == 32
    w = [int.from_bytes(key[i:i + 4], "big") for i in range(0, 32, 4)]
    for i in range(8, 60):
        temp = w[i - 1]
        if i % 8 == 0:
            temp = ((_SBOX[(temp >> 16) & 0xFF] << 24)
                    | (_SBOX[(temp >> 8) & 0xFF] << 16)
                    | (_SBOX[temp & 0xFF] << 8)
                    | _SBOX[(temp >> 24) & 0xFF]) ^ (_RCON[i // 8 - 1] << 24)
        elif i % 8 == 4:
            temp = ((_SBOX[(temp >> 24) & 0xFF] << 24)
                    | (_SBOX[(temp >> 16) & 0xFF] << 16)
                    | (_SBOX[(temp >> 8) & 0xFF] << 8)
                    | _SBOX[temp & 0xFF])
        w.append(w[i - 8] ^ temp)
    return w


def _encrypt_block(rk, block):
    """Encrypt one 16-byte block with expanded round keys rk."""
    te0, te1, te2, te3 = _TE
    s0 = int.from_bytes(block[0:4], "big") ^ rk[0]
    s1 = int.from_bytes(block[4:8], "big") ^ rk[1]
    s2 = int.from_bytes(block[8:12], "big") ^ rk[2]
    s3 = int.from_bytes(block[12:16], "big") ^ rk[3]
    for rnd in range(1, 14):
        k = 4 * rnd
        t0 = te0[(s0 >> 24) & 0xFF] ^ te1[(s1 >> 16) & 0xFF] ^ te2[(s2 >> 8) & 0xFF] ^ te3[s3 & 0xFF] ^ rk[k]
        t1 = te0[(s1 >> 24) & 0xFF] ^ te1[(s2 >> 16) & 0xFF] ^ te2[(s3 >> 8) & 0xFF] ^ te3[s0 & 0xFF] ^ rk[k + 1]
        t2 = te0[(s2 >> 24) & 0xFF] ^ te1[(s3 >> 16) & 0xFF] ^ te2[(s0 >> 8) & 0xFF] ^ te3[s1 & 0xFF] ^ rk[k + 2]
        t3 = te0[(s3 >> 24) & 0xFF] ^ te1[(s0 >> 16) & 0xFF] ^ te2[(s1 >> 8) & 0xFF] ^ te3[s2 & 0xFF] ^ rk[k + 3]
        s0, s1, s2, s3 = t0, t1, t2, t3
    k = 56
    # Final round: SubBytes + ShiftRows (NO MixColumns) + AddRoundKey.
    # ShiftRows crosses words: out column i, row r takes state byte r of
    # column (i+r) mod 4.
    words = (s0, s1, s2, s3)
    out = bytearray(16)
    for i in range(4):
        rk_w = rk[k + i]
        out[4 * i] = _SBOX[(words[i] >> 24) & 0xFF] ^ ((rk_w >> 24) & 0xFF)
        out[4 * i + 1] = _SBOX[(words[(i + 1) % 4] >> 16) & 0xFF] ^ ((rk_w >> 16) & 0xFF)
        out[4 * i + 2] = _SBOX[(words[(i + 2) % 4] >> 8) & 0xFF] ^ ((rk_w >> 8) & 0xFF)
        out[4 * i + 3] = _SBOX[words[(i + 3) % 4] & 0xFF] ^ (rk_w & 0xFF)
    return bytes(out)


def _inv_mix_column(w):
    """InvMixColumns on one 32-bit column word (MSB = row 0).
    Plain GF(2^8) arithmetic — NO S-box: this transforms round keys for
    the equivalent inverse cipher. (The Td tables include InvSubBytes and
    must NOT be used here.)"""
    a = (w >> 24) & 0xFF
    b = (w >> 16) & 0xFF
    c = (w >> 8) & 0xFF
    d = w & 0xFF
    return ((_gf_mul(a, 14) ^ _gf_mul(b, 11) ^ _gf_mul(c, 13) ^ _gf_mul(d, 9)) << 24
            | (_gf_mul(a, 9) ^ _gf_mul(b, 14) ^ _gf_mul(c, 11) ^ _gf_mul(d, 13)) << 16
            | (_gf_mul(a, 13) ^ _gf_mul(b, 9) ^ _gf_mul(c, 14) ^ _gf_mul(d, 11)) << 8
            | (_gf_mul(a, 11) ^ _gf_mul(b, 13) ^ _gf_mul(c, 9) ^ _gf_mul(d, 14)))


def _decrypt_block(rk, block):
    """Decrypt one 16-byte block with expanded round keys rk.
    Equivalent inverse cipher: middle round keys (words 4..55) are
    InvMixColumns-transformed; first/last round keys are used as-is."""
    td0, td1, td2, td3 = _TD
    rk = list(rk[:4]) + [_inv_mix_column(w) for w in rk[4:56]] + list(rk[56:])
    s0 = int.from_bytes(block[0:4], "big") ^ rk[56]
    s1 = int.from_bytes(block[4:8], "big") ^ rk[57]
    s2 = int.from_bytes(block[8:12], "big") ^ rk[58]
    s3 = int.from_bytes(block[12:16], "big") ^ rk[59]
    for rnd in range(13, 0, -1):
        k = 4 * rnd
        t0 = td0[(s0 >> 24) & 0xFF] ^ td1[(s3 >> 16) & 0xFF] ^ td2[(s2 >> 8) & 0xFF] ^ td3[s1 & 0xFF] ^ rk[k]
        t1 = td0[(s1 >> 24) & 0xFF] ^ td1[(s0 >> 16) & 0xFF] ^ td2[(s3 >> 8) & 0xFF] ^ td3[s2 & 0xFF] ^ rk[k + 1]
        t2 = td0[(s2 >> 24) & 0xFF] ^ td1[(s1 >> 16) & 0xFF] ^ td2[(s0 >> 8) & 0xFF] ^ td3[s3 & 0xFF] ^ rk[k + 2]
        t3 = td0[(s3 >> 24) & 0xFF] ^ td1[(s2 >> 16) & 0xFF] ^ td2[(s1 >> 8) & 0xFF] ^ td3[s0 & 0xFF] ^ rk[k + 3]
        s0, s1, s2, s3 = t0, t1, t2, t3
    # Final round: InvSubBytes + InvShiftRows + AddRoundKey(rk[0..3]).
    # InvShiftRows shifts row r RIGHT by r: out column i, row r takes
    # state byte r of column (i-r) mod 4.
    words = (s0, s1, s2, s3)
    out = bytearray(16)
    for i in range(4):
        rk_w = rk[i]
        out[4 * i] = _INV_SBOX[(words[i] >> 24) & 0xFF] ^ ((rk_w >> 24) & 0xFF)
        out[4 * i + 1] = _INV_SBOX[(words[(i - 1) % 4] >> 16) & 0xFF] ^ ((rk_w >> 16) & 0xFF)
        out[4 * i + 2] = _INV_SBOX[(words[(i - 2) % 4] >> 8) & 0xFF] ^ ((rk_w >> 8) & 0xFF)
        out[4 * i + 3] = _INV_SBOX[words[(i - 3) % 4] & 0xFF] ^ (rk_w & 0xFF)
    return bytes(out)


# ---------------------------------------------------------------------------
# GCM (NIST SP 800-38D). GHASH over GF(2^128), x^128+x^7+x^2+x+1.
# ---------------------------------------------------------------------------
_GHASH_R = 0xE1000000000000000000000000000000


def _gf128_mul(x, y):
    """Multiply in GF(2^128) (bit-reflected representation per NIST).
    Bits of x are processed MSB-first (x_0 = most significant bit)."""
    z = 0
    v = y
    for i in range(128):
        if (x >> (127 - i)) & 1:
            z ^= v
        if v & 1:
            v = (v >> 1) ^ _GHASH_R
        else:
            v >>= 1
    return z


def _ghash(h, data):
    """GHASH over data (multiple of 16 bytes after padding by caller)."""
    y = 0
    for i in range(0, len(data), 16):
        block = int.from_bytes(data[i:i + 16], "big")
        y = _gf128_mul(y ^ block, h)
    return y


def _inc32(counter_block):
    """Increment the low 32 bits of a 16-byte counter block (big-endian)."""
    ctr = int.from_bytes(counter_block[12:16], "big")
    ctr = (ctr + 1) & 0xFFFFFFFF
    return counter_block[:12] + ctr.to_bytes(4, "big")


def _gcm_crypt(rk, iv, data):
    """GCTR: encrypt/decrypt (same operation) under iv. Returns bytes."""
    j0 = iv + b"\x00\x00\x00\x01"
    cb = _inc32(j0)
    out = bytearray()
    for i in range(0, len(data), 16):
        chunk = data[i:i + 16]
        ks = _encrypt_block(rk, cb)
        out.extend(a ^ b for a, b in zip(chunk, ks))
        cb = _inc32(cb)
    return bytes(out)


def _gcm_tag(rk, iv, ciphertext, aad=b""):
    """Compute the 16-byte GCM authentication tag."""
    h = int.from_bytes(_encrypt_block(rk, b"\x00" * 16), "big")
    j0 = iv + b"\x00\x00\x00\x01"
    s = _ghash(h, _pad16(aad) + _pad16(ciphertext)
               + (len(aad) * 8).to_bytes(8, "big")
               + (len(ciphertext) * 8).to_bytes(8, "big"))
    tag_int = s ^ int.from_bytes(_encrypt_block(rk, j0), "big")
    return tag_int.to_bytes(16, "big")


def _pad16(b):
    if len(b) % 16 == 0:
        return b
    return b + b"\x00" * (16 - len(b) % 16)


# ---------------------------------------------------------------------------
# Public envelope API
# ---------------------------------------------------------------------------

def load_key_from_env():
    """Load the 32-byte key from PERSONALIZATION_EVENTS_KEY (base64).
    Raises ValueError if missing/malformed. The value is NEVER logged."""
    raw = os.environ.get(KEY_ENV, "")
    if not raw:
        raise ValueError(
            f"{KEY_ENV} is not set — the owner supplies the 32-byte base64 "
            "key via env only (never hardcoded, never in chat).")
    try:
        key = base64.b64decode(raw, validate=True)
    except Exception:
        raise ValueError(f"{KEY_ENV} is not valid base64.")
    if len(key) != 32:
        raise ValueError(
            f"{KEY_ENV} must decode to 32 bytes (AES-256); got {len(key)}.")
    return key


def encrypt_events_payload(plaintext, key):
    """AES-256-GCM encrypt per ENCRYPTION_SPEC.md. Returns the ASCII
    envelope bytes: base64(iv) + b"." + base64(ciphertext || tag).
    Fresh random IV every call."""
    if len(key) != 32:
        raise ValueError("key must be 32 bytes (AES-256)")
    iv = secrets.token_bytes(IV_LEN)
    rk = _expand_key(key)
    ct = _gcm_crypt(rk, iv, plaintext)
    tag = _gcm_tag(rk, iv, ct)
    return (base64.b64encode(iv) + b"." + base64.b64encode(ct + tag))


def decrypt_events_payload(blob, key):
    """Decrypt a spec envelope (ASCII base64(iv).base64(ct||tag)).
    Leading/trailing whitespace is stripped first (a trailing newline is
    tolerated). Raises ValueError on bad format, bad length, or tag
    mismatch (tampered/truncated) — never silently yields data."""
    if len(key) != 32:
        raise ValueError("key must be 32 bytes (AES-256)")
    try:
        text = blob.decode("ascii").strip()
    except Exception:
        raise ValueError("envelope is not ASCII text")
    parts = text.split(".", 1)
    if len(parts) != 2:
        raise ValueError("envelope has no '.' separator (want base64(iv).base64(ct||tag))")
    try:
        iv = base64.b64decode(parts[0], validate=True)
        ct_tag = base64.b64decode(parts[1], validate=True)
    except Exception:
        raise ValueError("envelope base64 is malformed")
    if len(iv) != IV_LEN:
        raise ValueError(f"IV must be {IV_LEN} bytes, got {len(iv)}")
    if len(ct_tag) < TAG_LEN:
        raise ValueError("ciphertext+tag too short")
    ct, tag = ct_tag[:-TAG_LEN], ct_tag[-TAG_LEN:]
    rk = _expand_key(key)
    expect = _gcm_tag(rk, iv, ct)
    # constant-time compare
    diff = 0
    for a, b in zip(tag, expect):
        diff |= a ^ b
    if diff:
        raise ValueError("GCM tag mismatch — file tampered or wrong key")
    return _gcm_crypt(rk, iv, ct)


def events_jsonl_bytes(rows):
    """Serialize event rows (list of dicts) to compact UTF-8 JSONL bytes,
    one object per line, no trailing blank line."""
    return ("\n".join(json.dumps(r, ensure_ascii=False, separators=(",", ":"))
                      for r in rows)).encode("utf-8")


def count_jsonl_rows(data):
    """Count non-empty lines in a JSONL byte string."""
    return sum(1 for line in data.split(b"\n") if line.strip())


def jsonl_ids(data):
    """Sorted list of `id` values (as strings) from a JSONL byte string.
    Used by the verify-before-delete gate: the decrypted file's id list
    must equal the Neon snapshot's id list (ENCRYPTION_SPEC.md step 6 —
    a row-count match alone is not enough). Sorting is lexicographic on
    the string form — the Neon side MUST build its expected list with
    the same conversion (sorted(str(id) for id in neon_ids))."""
    ids = []
    for line in data.split(b"\n"):
        line = line.strip()
        if not line:
            continue
        ids.append(str(json.loads(line.decode("utf-8")).get("id")))
    return sorted(ids)


# ---------------------------------------------------------------------------
# Self-test: NIST vectors. Run: python3 events_crypto.py
# ---------------------------------------------------------------------------

def self_test():
    ok = True

    def check(name, cond):
        nonlocal ok
        print(f"  {'PASS' if cond else 'FAIL'}  {name}")
        ok = ok and cond

    # FIPS-197 AES-256 ECB vector (Appendix C.3):
    # key 000102...1f, pt 00112233...ff -> ct 8ea2b7ca516745bfeafc49904b496089
    rk = _expand_key(bytes(range(32)))
    ct = _encrypt_block(rk, bytes.fromhex("00112233445566778899aabbccddeeff"))
    check("FIPS-197 AES-256 encrypt block",
          ct.hex() == "8ea2b7ca516745bfeafc49904b496089")
    pt = _decrypt_block(rk, ct)
    check("FIPS-197 AES-256 decrypt block",
          pt.hex() == "00112233445566778899aabbccddeeff")

    # NIST GCM test vector (McGrew & Viega, AES-256, zero key/IV, 16B zero PT):
    # CT cea7403d4d606b6e074ec5d3baf39d18, Tag d0d1c8a799996bf0265b98b5d48ab919
    key0 = b"\x00" * 32
    iv0 = b"\x00" * 12
    pt0 = b"\x00" * 16
    rk0 = _expand_key(key0)
    ct0 = _gcm_crypt(rk0, iv0, pt0)
    tag0 = _gcm_tag(rk0, iv0, ct0)
    check("NIST GCM-256 zero-vector ciphertext",
          ct0.hex() == "cea7403d4d606b6e074ec5d3baf39d18")
    check("NIST GCM-256 zero-vector tag",
          tag0.hex() == "d0d1c8a799996bf0265b98b5d48ab919")

    # NIST GCM test vector, empty plaintext, zero key/IV:
    # Tag 530f8afbc74536b9a963b4f1c4cb738b
    tag_empty = _gcm_tag(rk0, iv0, b"")
    check("NIST GCM-256 empty-plaintext tag",
          tag_empty.hex() == "530f8afbc74536b9a963b4f1c4cb738b")

    # Round-trip on realistic JSONL + tamper detection + IV uniqueness.
    import time
    rows = [{"id": i + 1, "user_id": "u-1", "book_slug": "كتاب-النبي",
             "book_id": "b-1", "event_type": "view",
             "created_at": "2026-12-09T00:01:00Z"} for i in range(50)]
    data = events_jsonl_bytes(rows)
    key = bytes(range(32))  # test-only key, NOT a real key
    blob1 = encrypt_events_payload(data, key)
    blob2 = encrypt_events_payload(data, key)
    # Spec envelope: ASCII "base64(iv).base64(ct||tag)", one line.
    # base64(12B)=16 chars; base64(len(data)+16B)=4*ceil((len+16)/3) chars.
    import math as _math
    expect_len = 16 + 1 + 4 * _math.ceil((len(data) + 16) / 3)
    check("envelope is ASCII, one line, dot-separated",
          blob1.decode("ascii").count(".") == 1
          and b"\n" not in blob1 and len(blob1) == expect_len)
    check("envelope IV part is 16 chars (base64 of 12 bytes)",
          len(blob1.decode("ascii").split(".")[0]) == 16)
    check("fresh random IV each call",
          blob1.split(b".")[0] != blob2.split(b".")[0])
    check("round-trip decrypt == plaintext",
          decrypt_events_payload(blob1, key) == data)
    check("row count survives round-trip",
          count_jsonl_rows(decrypt_events_payload(blob1, key)) == 50)
    check("id list survives round-trip",
          jsonl_ids(decrypt_events_payload(blob1, key))
          == sorted(str(i) for i in range(1, 51)))  # string sort, same on both sides of the gate
    check("trailing newline tolerated on decrypt",
          decrypt_events_payload(blob1 + b"\n", key) == data)
    tampered = bytearray(blob1)
    tampered[20] ^= 0x01
    try:
        decrypt_events_payload(bytes(tampered), key)
        check("tampered ciphertext rejected", False)
    except ValueError:
        check("tampered ciphertext rejected", True)
    try:
        decrypt_events_payload(blob1, b"\x01" * 32)
        check("wrong key rejected", False)
    except ValueError:
        check("wrong key rejected", True)
    try:
        decrypt_events_payload(blob1[:-5], key)
        check("truncated blob rejected", False)
    except ValueError:
        check("truncated blob rejected", True)
    try:
        decrypt_events_payload(b"not-an-envelope", key)
        check("missing dot separator rejected", False)
    except ValueError:
        check("missing dot separator rejected", True)

    # Timing on 1 MiB (GHASH is the slow part in pure Python).
    big = b"A" * (1024 * 1024)
    t0 = time.time()
    blob_big = encrypt_events_payload(big, key)
    enc_s = time.time() - t0
    t0 = time.time()
    assert decrypt_events_payload(blob_big, key) == big
    dec_s = time.time() - t0
    print(f"  INFO  1 MiB encrypt {enc_s:.1f}s, decrypt {dec_s:.1f}s "
          f"(pure Python; daily events files are far smaller)")
    print("SELF-TEST: " + ("ALL PASS" if ok else "FAILURES — DO NOT USE"))
    return ok


if __name__ == "__main__":
    raise SystemExit(0 if self_test() else 1)
