# Checkout API PostgreSQL Connection Pool Exhaustion

service: checkout-api
owner: commerce-platform
doc_type: runbook

## Diagnostics

When `checkout-api` reports `connection pool exhausted`, `PgBouncer client_wait_timeout`, or elevated `503 Service Unavailable` responses during checkout submission, verify active database connections and lock contention first:

```bash
kubectl -n commerce logs deploy/checkout-api --tail=200 | grep -E "pool_exhausted|SQLSTATE 53300|checkout_orders"
psql "$CHECKOUT_RO_DSN" -c "SELECT state, wait_event_type, count(*) FROM pg_stat_activity WHERE application_name = 'checkout-api' GROUP BY 1, 2;"
```

Check Grafana panel `Checkout API / PgBouncer Pool Saturation` for `cl_waiting > 50` or `maxwait > 2s` and inspect `pg_locks` for unindexed migrations or long-running transactions holding `AccessExclusiveLock` on `checkout_orders`.

## Mitigation

1. Temporarily raise `PGBOUNCER_DEFAULT_POOL_SIZE` from `60` to `90` via the runtime configmap if primary Postgres CPU is below 70%.
2. Terminate idle-in-transaction sessions older than 60 seconds:

```sql
SELECT pg_terminate_backend(pid)
FROM pg_stat_activity
WHERE application_name = 'checkout-api'
  AND state = 'idle in transaction'
  AND now() - state_change > interval '60 seconds';
```

3. Enable circuit-breaker shedding for non-critical cart recommendation queries (`FEATURE_CART_RECOMMENDATIONS=false`) to reserve connections for order placement.

## Rollback

If connection pool saturation started immediately after a `checkout-api` release or schema migration:

```bash
kubectl -n commerce rollout undo deploy/checkout-api
kubectl -n commerce rollout status deploy/checkout-api --timeout=120s
```

Confirm `cl_waiting` drops to `0` and `checkout-api` 5xx error rate returns below `0.1%` over 5 consecutive minutes.
