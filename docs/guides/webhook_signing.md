# Webhook signing and verification

When `--webhook-secret` (or `PRISM_WEBHOOK_SECRET`) is configured, every Prism
webhook request carries an HMAC-SHA256 signature. Receivers can verify that the
payload was produced by someone who knows the shared secret and that it was not
modified in transit.

## Headers and canonical signing format

| Header | Value |
|---|---|
| `X-Prism-Timestamp` | Current Unix time in **decimal seconds** (UTC), for example `1700000000` |
| `X-Prism-Signature` | `sha256=<hex>` — lowercase hexadecimal HMAC-SHA256 |
| `X-Prism-Delivery` | Delivery idempotency key for this request/batch |

The signature is computed over the **exact raw request body bytes**:

```
canonical = X-Prism-Timestamp + "." + raw_body
signature = "sha256=" + hex(HMAC-SHA256(secret, canonical))
```

The secret is never included in the body, any header, or logs. The timestamp is
the one sent in the `X-Prism-Timestamp` header of the same request. Both signed
batch requests (`{"batch_id":...,"timestamp":...,"events":[...]}`) and alerts
sent through `EmitJSON` use the same canonical format.

## Test vector

For secret `secret`, timestamp `1700000000`, and body `{"hello":"world"}`:

```
canonical = 1700000000.{"hello":"world"}
signature = sha256=654f06c856baf080af3fa272934823257a542d35cf1f88099338f850a60601a4
```

## Verifying in Go

Prism exports helpers in `pkg/sink/webhook.go`:

```go
body, _ := io.ReadAll(r.Body)
if !sink.VerifyWebhookRequest(r, []byte(secret), body) {
    http.Error(w, "invalid signature", http.StatusUnauthorized)
    return
}
```

`VerifyWebhookRequest` reads `X-Prism-Timestamp` and `X-Prism-Signature` and
calls `VerifyWebhookSignature(secret, timestamp, body, signature)`. Verification
uses `hmac.Equal` (constant time), rejects an empty secret, missing timestamp,
missing signature, a missing `sha256=` prefix, a malformed/truncated digest and
any body or timestamp mismatch.

To verify manually:

```go
timestamp := r.Header.Get(sink.HeaderWebhookTimestamp)
signature := r.Header.Get(sink.HeaderWebhookSignature)
expected := sink.SignWebhook([]byte(secret), timestamp, body)
// use sink.VerifyWebhookSignature for constant-time comparison
ok := sink.VerifyWebhookSignature([]byte(secret), timestamp, body, signature)
```

## Verifying in another language

```python
import hmac, hashlib

def verify(secret: bytes, timestamp: str, body: bytes, signature: str, max_skew: int = 300) -> bool:
    import time
    try:
        ts = int(timestamp)
    except ValueError:
        return False
    if abs(time.time() - ts) > max_skew:
        return False
    expected = "sha256=" + hmac.new(secret, timestamp.encode() + b"." + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)
```

Always compute the MAC over the raw request bytes read from the wire; do not
re-serialize parsed JSON, because property order or whitespace changes would
change the signed bytes.

## Replay protection expectations

The signature proves authenticity and integrity, not freshness by itself.
Receivers should:

1. **Reject stale timestamps.** Allow a small clock skew (for example 5
   minutes) and reject requests whose `X-Prism-Timestamp` is outside that
   window. This bounds how long a captured request can be replayed.
2. **Track seen signatures/delivery IDs for the window.** Keep a short-lived
   cache of `X-Prism-Delivery` (or the signature value) and reject duplicates
   inside the replay window. `X-Prism-Delivery` is also the idempotency key for
   at-least-once delivery: a retry or recovery can legitimately resend the same
   batch.
3. **Tolerate retries.** Prism retries failed deliveries with exponential
   backoff (default 100ms to 5s with ±20% jitter, configurable with
   `--webhook-initial-backoff` and `--webhook-max-backoff`) and honours
   `Retry-After` (capped by max backoff). Each attempt is sent with the body it
   signs, a current `X-Prism-Timestamp`, and a matching `X-Prism-Signature`; a
   permanent 4xx other than 408/425/429 is not retried. Verify each request
   independently instead of assuming a retry repeats an earlier timestamp or
   signature.
4. **Use TLS.** Signatures protect integrity and authenticity, not
   confidentiality. Terminate HTTPS in front of the receiver.
5. **Rotate secrets carefully.** During rotation, accept the old and new secret
   for a short overlap window, then retire the old secret.

## Configuration and legacy compatibility

| Flag | Default | Description |
|---|---|---|
| `--webhook-secret` | — | HMAC-SHA256 secret; also `PRISM_WEBHOOK_SECRET`, `--webhook-secret-file`, or `@/path/to/file` |
| `--webhook-request-timeout` | `10s` | timeout for one HTTP request |
| `--webhook-batch-timeout` | `250ms` | flush a partial batch after this interval (`--webhook-timeout` is a deprecated alias) |
| `--webhook-max-retries` | `3` | retries after the first attempt (`-1` disables retries) |
| `--webhook-initial-backoff` | `100ms` | wait before the first retry, doubled per attempt |
| `--webhook-max-backoff` | `5s` | cap on one retry wait |
| `--webhook-concurrency` | `4` | concurrent batch workers |

If no secret is configured, webhook requests remain unsigned (no
`X-Prism-Signature` header) for backwards compatibility with existing
configurations; `X-Prism-Timestamp` is still sent. Configure a secret whenever
receivers must verify origin. `VerifyWebhookSignature` always returns false for
an empty secret, so an unconfigured receiver cannot accidentally accept a
forged empty-secret signature.

The secret is never printed in errors, dry-run output, or configuration dumps;
use environment variables or secret files to keep it out of shell history and
process listings.
