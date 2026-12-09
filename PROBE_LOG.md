# Live probe log — send-fcm-push contract verification

## Probe 1 — 2026-12-09 ~00:05 UTC (from this VM, curl)

Purpose: verify the deployed `send-fcm-push` Edge Function answers the
documented contract, without sending a message to any real user.

Request (headers redacted — none sent beyond Content-Type):

```
POST https://gqkxdyuswwdxcphbzomu.supabase.co/functions/v1/send-fcm-push
Content-Type: application/json

{
  "user_id": "6754ddbe-508e-48cd-aa9a-82fbec664db8",   // random uuid4, generated for this probe; NOT a real user
  "title": "اختبار آمن — تجاهل",
  "message": "هذا إشعار اختبار آمن لمستخدم غير موجود.",
  "target_url": "/",
  "type": "test_probe"
}
```

Notes:

- **No auth headers were sent** (no `apikey`, no `Authorization`) and the
  call still returned HTTP 200. The function is therefore callable without
  credentials — see the security note below.
- `send_to_all` was **not** set (never used in tests).
- The `user_id` was a fresh random UUID, never the real user id, so no
  token row could match even if tokens existed.

Response:

```
HTTP 200
{"success":true,"sent":0,"skipped":"no tokens"}
```

Result: **PASS.** Exactly the expected safe outcome — zero messages sent
to anyone, consistent with `public.fcm_tokens` having 0 rows. This matches
the prior live probes reported for a real user_id.

## Security note (pre-existing, not introduced by this job)

The probe proves the deployed function accepts unauthenticated calls: anyone
who knows the function URL can POST a `user_id` (or `send_to_all: true`) with
an arbitrary title/message and the function will send it to whatever tokens
exist. The admin broadcast UI (`PushBroadcastManager.tsx`) already relies on
this path. Recommendation for the owner (out of scope for this job, do **not**
change silently): enable JWT verification for `send-fcm-push` in
`supabase/config.toml` (`[functions.send-fcm-push] verify_jwt = true`) and
have callers pass the anon key, or add a shared-secret header check inside
the function — and re-test the admin broadcast UI afterwards. Until then,
the URL itself is the only gate, so do not publish it more widely than
necessary (it is already referenced in this repo's workflow as the default
`FCM_FUNCTION_URL`, which is acceptable: the URL is public by construction
once the site's client code calls the function).
