# Postmortem: Payments Webhook Retry Storm and DLQ Saturation

service: payments-webhook
owner: billing-infra
doc_type: postmortem

## Summary

On 2026-10-03, `payments-webhook` accumulated 42,000 failed settlement callbacks in `PAYMENTS_WEBHOOK_DLQ` over 45 minutes when an upstream payment processor returned `504 Gateway Timeout` responses and aggressive fixed-interval retries amplified outbound concurrency.

## Root Cause

`payments-webhook` retried `502`/`504` gateway errors every 2 seconds without jitter or an inflight semaphore. When PSP latency crossed 10 seconds, retry amplification exhausted worker HTTP connection pools and caused healthy webhook endpoints to time out and enter the dead-letter queue.

## Remediation

- Capped outbound concurrency (`WEBHOOK_MAX_INFLIGHT=32`) and switched to exponential backoff with full jitter (`2s` to `120s`).
- Added dual-secret HMAC signature verification support so secret rotations never drop in-flight callbacks.
- Built an idempotent DLQ replay tool keyed on `provider_event_id`.
