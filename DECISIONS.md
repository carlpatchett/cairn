# Architecture Decision Log (DECISIONS.md)

Single-line architectural decisions for Cairn (`github.com/carlpatchett/cairn`).

- **ADR-001 (2026-12-27)**: Use PostgreSQL 16 (`tsvector` + `pgvector`) transactional outbox + NATS JetStream (`WorkQueuePolicy`, `Nats-Msg-Id` dedup, DLQ) + async Python workers instead of Postgres-only polling or Temporal.
- **ADR-002 (2026-12-27)**: Zero LangChain/LlamaIndex dependencies; implement hybrid RRF SQL, outbox relay, JetStream consumers, Pydantic v2 extraction, and citation guardrails directly over `psycopg` v3, `nats-py`, `httpx`, `fastapi`, and `opentelemetry-sdk`.
- **ADR-003 (2026-12-27)**: Fix embedding dimensionality at `VECTOR(256)` (`CAIRN_EMBED_DIM=256`) across both `OfflineDeterministicEmbedder` and live OpenAI/Gemini adapters so offline and live modes share one schema and HNSW index.
- **ADR-004 (2026-12-27)**: Keep `cairn-api` decoupled from NATS (no NATS client; `/readyz` checks PostgreSQL only) so API instances stay ready and durably buffer incidents in `outbox_events` during broker outages; `cairn-relay` and `cairn-worker` check both PostgreSQL and NATS on their readiness probes.
- **ADR-005 (2026-12-27)**: Enforce deterministic verbatim quote & runbook-anchor verification with at most 1 bounded LLM repair retry; quarantine persistent violations to `NEEDS_HUMAN_REVIEW` with stripped unverified fields to guarantee `0.0%` unverified citations on `TRIAGED` verdicts.
- **ADR-006 (2026-12-27)**: Use native Kustomize (`deploy/k8s/base` + `deploy/k8s/overlays/local`) instead of Helm for Kubernetes packaging, and run `cairn-eval` directly against an isolated PostgreSQL `cairn_eval` schema.
- **ADR-007 (2026-12-27)**: Use RFC 9562 UUIDv7 primary keys for incidents and opaque base64url `(created_at, id)` keyset cursors for `O(log N)` pagination, returning RFC 9457 `application/problem+json` on API errors.
- **ADR-008 (2026-12-27)**: Package all four runtime entrypoints (`cairn-api`, `cairn-relay`, `cairn-worker`, `cairn-seed`) in a single multi-stage `python:3.12-slim` image running as numeric non-root UID `10001` (`cairn`) so Kubernetes `runAsNonRoot: true` verification passes without per-service image drift.
