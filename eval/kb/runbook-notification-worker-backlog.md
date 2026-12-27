# Notification Worker Queue Backlog and Provider Rate Limiting

service: notification-worker
owner: messaging-platform
doc_type: runbook

## Diagnostics

When `notification-worker` reports `queue backlog`, `consumer lag`, `DLQ spike`, `SMTP 421/429 throttling`, or `OOMKilled` worker restarts:

```bash
kubectl -n messaging logs deploy/notification-worker --tail=200 | grep -E "smtp_429|push_throttled|dlq_routed|oom|consumer_lag"
nats consumer info NOTIFICATIONS notification-workers
```

Check `notification_delivery_retries_total` broken down by channel (`email`, `sms`, `push`) to determine whether a single downstream provider is rate-limiting or rejecting payloads.

## Mitigation

1. Enable per-channel token-bucket throttling (`EMAIL_RATE_LIMIT_PER_SEC=80`) and switch overflow traffic to the secondary SMTP relay (`SMTP_FAILOVER_ENABLED=true`).
2. Quarantine malformed marketing template payloads into `notifications.dlq` so transactional order-confirmation messages are not head-of-line blocked.
3. Scale `notification-worker` replicas (`kubectl -n messaging scale deploy/notification-worker --replicas=10`) while monitoring outbound provider error rates.

## Rollback

If backlog or memory growth started immediately after a template engine or worker release:

```bash
kubectl -n messaging rollout undo deploy/notification-worker
kubectl -n messaging rollout status deploy/notification-worker --timeout=120s
```

Confirm consumer lag drains below `500` messages and transactional delivery p95 latency returns under `5s`.
