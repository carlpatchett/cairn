# Postmortem: Search Indexer Bulk Ingest OOMKilled CrashLoop

service: search-indexer
owner: discovery-platform
doc_type: postmortem

## Summary

On 2026-11-05, `search-indexer` pods entered `OOMKilled` `CrashLoopBackOff` during a seasonal catalog backfill, resulting in 90 minutes of `indexing lag` and `stale results` for newly published product listings.

## Root Cause

`search-indexer` buffered 2,000 full product JSON documents per bulk request in memory without bounding payload byte size. When a bulk backfill emitted multi-megabyte merchant descriptions, worker RSS exceeded the `1Gi` container memory limit and pods restarted continuously before checkpointing consumer offsets.

## Remediation

- Reduced default `INDEXER_BULK_BATCH_SIZE` to `250` and added a strict `MAX_DOC_PAYLOAD_BYTES=524288` guard with size-based flush triggers.
- Separated real-time catalog updates and bulk backfill jobs onto independent NATS JetStream subjects so backfills cannot starve live indexing.
- Added container memory-pressure alerts at 80% RSS utilization.
