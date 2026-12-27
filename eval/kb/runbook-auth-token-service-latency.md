# Auth Token Service Session Cache Miss Storm and High Latency

service: auth-token-service
owner: identity-platform
doc_type: runbook

## Diagnostics

When `auth-token-service` reports `high latency`, `p99 spike`, `OAuth token introspection timeouts`, or `Redis session cache miss` surges:

```bash
kubectl -n identity logs deploy/auth-token-service --tail=200 | grep -E "redis_timeout|cache_miss|introspection_slow|p99"
redis-cli -h auth-redis.internal INFO stats | grep -E "keyspace_hits|keyspace_misses|evicted_keys"
```

Check whether Redis memory eviction (`evicted_keys` rising) or a broken cache key prefix after a release is forcing every token validation to fall back to primary PostgreSQL.

## Mitigation

1. Increase local in-process LRU token introspection cache TTL from `5s` to `30s` (`TOKEN_LOCAL_CACHE_TTL_SEC=30`) to absorb read spikes while Redis stabilizes.
2. If Redis primary is saturated, fail over to the warm replica and disable non-essential session metadata writes.
3. Scale `auth-token-service` replicas horizontally (`kubectl -n identity scale deploy/auth-token-service --replicas=12`) if CPU throttling is observed.

## Rollback

If cache key invalidation or serialization changes were introduced in the latest release:

```bash
kubectl -n identity rollout undo deploy/auth-token-service
kubectl -n identity rollout status deploy/auth-token-service --timeout=120s
```

Confirm Redis cache hit ratio recovers above `95%` and token introspection p99 latency drops below `25ms`.
