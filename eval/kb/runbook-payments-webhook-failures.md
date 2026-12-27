# Payments Webhook Delivery Failures and DLQ Saturation

service: payments-webhook
owner: billing-infra
doc_type: runbook

## Diagnostics

When `payments-webhook` triggers `webhook failures`, `DLQ spike`, `HMAC signature verification failed`, or upstream payment processor `502`/`504` timeout alerts:

```bash
kubectl -n billing logs deploy/payments-webhook --tail=200 | grep -E "hmac_mismatch|psp_timeout|504|dlq_publish"
nats stream info PAYMENTS_WEBHOOK_DLQ
```

Inspect `payments_webhook_delivery_duration_seconds` p99 latency and check whether failures isolate to a single PSP gateway endpoint or affect all settlement callbacks.

## Mitigation

1. If failures are caused by an upstream PSP gateway timeout (`504 Gateway Timeout`), increase worker backoff jitter and cap concurrent outbound webhook dispatches (`WEBHOOK_MAX_INFLIGHT=32`) to stop retry storms.
2. If failures are caused by `HMAC signature verification failed` after a secret rotation, enable dual-secret verification (`WEBHOOK_PREVIOUS_SECRET_ENABLED=true`) so both active and previous signing keys validate cleanly.
3. Replay quarantined events from `PAYMENTS_WEBHOOK_DLQ` using idempotent event IDs once delivery success rate exceeds `99.5%`.

## Rollback

Revert recent `payments-webhook` deployment or signing-secret configuration changes:

```bash
kubectl -n billing rollout undo deploy/payments-webhook
kubectl -n billing rollout status deploy/payments-webhook --timeout=120s
```

Verify DLQ ingress rate drops to zero and pending settlement callbacks drain within 10 minutes.
