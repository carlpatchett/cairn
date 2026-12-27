# Search Indexer Indexing Lag and Stale Catalog Results

service: search-indexer
owner: discovery-platform
doc_type: runbook

## Diagnostics

When `search-indexer` alerts on `indexing lag`, `search lag`, `stale results`, `bulk upsert throttling`, or `shard rebalancing`:

```bash
kubectl -n discovery logs deploy/search-indexer --tail=200 | grep -E "bulk_rejected|429|indexing_lag|shard_relocating|oom"
curl -fsS http://opensearch.internal:9200/_cat/shards?v | grep -v STARTED
```

Inspect `search_indexer_consumer_lag_messages` and OpenSearch thread-pool `write` queue rejections (`_nodes/stats/thread_pool`) to distinguish cluster backpressure from worker crashes.

## Mitigation

1. Reduce bulk batch size (`INDEXER_BULK_BATCH_SIZE=250`) and increase flush interval (`INDEXER_FLUSH_INTERVAL_MS=2000`) to relieve OpenSearch `429 Too Many Requests` write-queue throttling.
2. Pause non-critical full-catalog backfill jobs so real-time product price and stock updates catch up first.
3. If `search-indexer` pods are `OOMKilled` during large document ingestion, raise memory limit to `2Gi` and cap `MAX_DOC_PAYLOAD_BYTES=524288`.

## Rollback

If indexing lag or OOM crashes began after an analyzer mapping or pipeline deployment:

```bash
kubectl -n discovery rollout undo deploy/search-indexer
kubectl -n discovery rollout status deploy/search-indexer --timeout=120s
```

Verify consumer lag trends monotonically downward and catalog freshness returns under `30s`.
