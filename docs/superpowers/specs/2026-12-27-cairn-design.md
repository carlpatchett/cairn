# Cairn — Engineering Incident & Postmortem Triage Platform (Design Specification)

## 1. Intent & Why

**Cairn** (`github.com/carlpatchett/cairn`, local `/Users/carlpatchett/repos/cairn`, `MIT` license) is Carl Patchett's flagship **pure-Python** portfolio repository. It complements **Kay** (Go coding-agent runtime), **Harrier-6** (Go + ONNX multimodal Trust & Safety API), and **Haruspex** (`.NET 10` + Python/DuckDB/FastAPI tabular ML platform) by closing the two remaining public portfolio gaps against his CV:

1. **Gap 1 — Distributed, Event-Driven Cloud Infrastructure**: Demonstrates multi-service event-driven Python systems with `FastAPI`, `PostgreSQL 16` (`tsvector` + `pgvector` + transactional outbox), **NATS JetStream** work-queue leases/dedup/DLQ, `O(log N)` keyset pagination, **OpenTelemetry** W3C `traceparent` propagation across broker boundaries, Docker Compose, and Kubernetes (`Kustomize` + `kind`).
2. **Gap 2 — Production Python LLM / GenAI Backend Engineering**: Demonstrates an end-to-end production LLM workflow — ingesting unstructured engineering incident reports, retrieving relevant postmortems & runbooks via hybrid PostgreSQL search (Reciprocal Rank Fusion), clustering active duplicate incidents, running tiered routing (fast Tier-1 deterministic router → Tier-2 strict Pydantic LLM extraction), enforcing **deterministic verbatim quote & runbook-anchor verification** (`0.0%` hallucinated citations), and gating accuracy/recall/cost in CI via a reproducible 50+ case evaluation harness.

---

## 2. Goals, Non-Goals, and Anti-Goals

### Goals
- **Pure Python 3.12+ workspace**: Managed with `uv`, enforced by `ruff`, `mypy --strict`, and `pytest` (unit tests, real PostgreSQL + NATS JetStream integration tests, and CI eval gate).
- **Zero-API-key reproducibility out of the box**: `make test`, `make eval`, `make demo` (Docker Compose), and `make k8s-smoke` (`kind` + Kustomize) run completely offline with `$0.00` external API spend via:
  - `OfflineDeterministicEmbedder` (L2-normalized hashing/n-gram embeddings in `VECTOR(256)`), and
  - `RuleBackedReplayLLMProvider` (exercising the exact same JSON/Pydantic parsing and deterministic citation guardrail pipeline, including adversarial hallucination cases that trigger repair and quarantine paths).
- **Live LLM & Embedding Adapters**: Pluggable `LLMProvider` (`CAIRN_LLM_PROVIDER=offline|gemini|openai|anthropic`) and `EmbeddingProvider` (`CAIRN_EMBED_PROVIDER=offline|openai|gemini`) over `httpx.AsyncClient` with bounded retries and token/cost accounting.
- **Auditable Engineering Hygiene**: Single-line `DECISIONS.md` ADR log and machine-generated `eval/results/baseline_scorecard.md` produced directly by `make eval`.

### Non-Goals
- No React/Next.js web UI — OpenAPI 3.1 `/docs`, CLI commands, JSON responses, and Markdown scorecards keep focus 100% on backend/platform & AI-systems engineering.
- No multi-GB PyTorch/CUDA local model images — containers stay slim (`python:3.12-slim`) and build in <30s on OrbStack/`kind` and GitHub Actions.
- No SaaS multi-tenant OAuth/billing UI — provide clean optional Bearer token auth (`CAIRN_API_TOKEN`) and correlation/trace headers.

### Anti-Goals (Failure Conditions)
- **No LangChain / LlamaIndex wrappers** hiding retrieval SQL, broker loops, prompting, or validation logic. All SQL (`tsvector` + `pgvector` RRF), outbox relay, JetStream consumers, Pydantic schemas, and citation-offset validators are written cleanly from first principles (`psycopg` v3 async, `nats-py`, `httpx`, `pydantic` v2, `fastapi`, `opentelemetry-sdk`).
- **No hand-fabricated metrics** in `README.md` — every reported number must come from committed `make eval` commands.
- **Zero employer-specific content** — all seeded runbooks, postmortems, and synthetic eval incidents use generic cloud microservice scenarios (`checkout-api`, `payments-webhook`, `auth-token-service`, `search-indexer`, `notification-worker`).

---

## 3. Constraints

- **Local Environment**: macOS arm64 with `uv` (`0.13.x`), `cpython-3.12.16`, OrbStack `docker`, `kubectl`, and `kind`. `helm` is **not** installed locally, so Kubernetes packaging uses native **Kustomize** (`deploy/k8s/base` + `deploy/k8s/overlays/local`, applied via `kubectl apply -k`).
- **CI Environment**: GitHub Actions Ubuntu runners (`uv`, `ruff`, `mypy --strict`, `pytest` with Postgres + NATS service containers, `docker compose config --quiet`, and `cairn-eval` threshold assertions).
- **Container Image**: Single multi-stage `Dockerfile` (`python:3.12-slim` + `uv sync --frozen --no-dev`) shared by `cairn-api`, `cairn-relay`, `cairn-worker`, and `cairn-seed` via distinct `command:` entrypoints.

---

## 4. Approaches Considered & Chosen

| Approach | Summary | Trade-offs | Status |
|---|---|---|---|
| **Approach 1: Postgres 16 Transactional Outbox + NATS JetStream + Async Workers** | `cairn-api` atomically writes `incidents` + `outbox_events` (`202 Accepted`); `cairn-relay` publishes to NATS JetStream (`WorkQueuePolicy`, `Nats-Msg-Id` dedup, W3C `traceparent` headers); `cairn-worker` pulls leased tasks, runs hybrid retrieval + tiered LLM extraction + citation guardrails, and writes verdicts. | Adds one lightweight ~20MB `nats:2.10-alpine` container, **but** delivers authentic multi-service event-driven architecture (outbox pattern, broker backpressure/DLQ, cross-broker OTel trace propagation, independent K8s worker scaling). | **Chosen by Carl** |
| **Approach 2: Postgres-Only (`FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY`)** | PostgreSQL 16 acts directly as the lease queue without a separate broker. | Simpler ops footprint and single-hop transactional enqueue, **but** provides weaker dedicated message-broker / event-streaming signal for *Event-Driven Architecture*. | Rejected |
| **Approach 3: Temporal Durable Workflows** | Temporal server orchestrates retrieval, extraction, and retry activities. | Heavy local container footprint (`temporalio/auto-setup`) and hides core distributed systems mechanics (outbox, leases, idempotency, backoff) inside a framework. | Rejected |

---

## 5. Decisions Made by Carl vs. Our Proposed Calls

### Decided by Carl
- **Domain**: Engineering Incident & Postmortem Triage.
- **Purpose**: Pure-Python flagship portfolio repository closing distributed systems + production Python LLM backend gaps.
- **Architecture**: Approach 1 — PostgreSQL 16 Transactional Outbox + NATS JetStream + Async Python Workers.

### Proposed Calls (Reviewable by Carl)
- **Name & Location**: `Cairn` at `github.com/carlpatchett/cairn` (local `/Users/carlpatchett/repos/cairn`, `MIT` license).
- **Package Structure**: Single `pyproject.toml` with modular `src/cairn/` subpackages (`api`, `relay`, `worker`, `triage`, `retrieval`, `llm`, `guardrails`, `telemetry`, `store`, `eval`, `cli`) and 5 console entrypoints (`cairn-api`, `cairn-relay`, `cairn-worker`, `cairn-eval`, `cairn-seed`).
- **Infra Images**: `pgvector/pgvector:pg16`, `nats:2.10-alpine`, and optional `jaegertracing/all-in-one:latest` (OTLP receiver on `:4318`, UI on `:16686` via Compose `--profile observability`).
- **Embedding Dimension**: `VECTOR(256)` (`CAIRN_EMBED_DIM=256`, truncated/projected or Matryoshka-requested for live providers) so offline and live modes share one schema and HNSW index without migrations.
- **Guardrail Failure Policy**: At most **1 bounded LLM repair retry** feeding exact validation failures back to the provider; if unverified claims remain, strip unverified fields, log `unverified_claims`, and mark `incidents.status = 'NEEDS_HUMAN_REVIEW'` (guaranteeing `0.0%` unverified citations on `TRIAGED` verdicts).
- **Outbox Decoupling (`cairn-api` Readiness)**: `cairn-api` maintains **no NATS client**; its `/readyz` checks PostgreSQL only so it stays in Kubernetes service rotation and durably buffers incidents in `outbox_events` during a NATS outage. `cairn-relay` and `cairn-worker` expose their own readiness probes checking both PostgreSQL and NATS.
- **Duplicate Clustering Predicate & Timing**: Active-window (`6h`) candidate cluster context is read before Stage 3, while final cluster assignment/creation runs atomically *after* Stage 3/4 using extracted `primary_service` **AND** `cosine_similarity >= 0.82` (or `>= 0.88` if `primary_service == "unknown"`), escalating cluster severity to the highest severity seen.
- **Eval Execution Boundary**: `cairn-eval` runs directly against a real **PostgreSQL 16 (`pgvector`)** isolated schema (`cairn_eval`) calling the production `TriagePipeline` directly (no diverging in-memory SQL mocks, no broker timing flakiness); NATS JetStream outbox/DLQ/OTel paths are verified by `tests/integration/` and `make k8s-smoke`.

---

## 6. Architecture, Data Model, API Contract & Evaluation Spec

### System Flow

```mermaid
flowchart LR
    Client["HTTP Client / Alertmanager"] -->|"POST /v1/incidents\n(Idempotency-Key)"| API["cairn-api\n(FastAPI + OTel)"]
    API -->|"Single Postgres Tx:\n1. INSERT incidents\n2. INSERT outbox_events (traceparent)\n3. NOTIFY cairn_outbox"| PG[("PostgreSQL 16\ntsvector + pgvector")]
    PG -->|"LISTEN + 500ms SKIP LOCKED poll"| Relay["cairn-relay\n(Outbox Publisher)"]
    Relay -->|"Publish incidents.triage\n(Nats-Msg-Id + traceparent)"| NATS["NATS JetStream\nCAIRN_INCIDENTS WorkQueue"]
    NATS -->|"Pull batch + AckWait 30s\nMaxDeliver 3 -> incidents.dlq"| Worker["cairn-worker\n(Async Pipeline + OTel)"]
    Worker -->|"1. Hybrid RRF Search + Cluster Dedup\n2. Tier-1 Router -> Tier-2 Pydantic LLM\n3. Verbatim Quote & Anchor Guardrail\n4. Atomic Verdict + Citations Tx"| PG
```

### PostgreSQL 16 Schema (`src/cairn/store/migrations/`)
1. **`kb_documents`**: `id UUID PK`, `slug TEXT UNIQUE`, `doc_type TEXT CHECK (doc_type IN ('runbook','postmortem'))`, `service TEXT`, `title TEXT`, `raw_markdown TEXT`, `created_at TIMESTAMPTZ`.
2. **`kb_chunks`**: `id UUID PK`, `document_id UUID REFERENCES kb_documents(id) ON DELETE CASCADE`, `doc_slug TEXT`, `section_anchor TEXT`, `heading TEXT`, `content TEXT`, `search_tsv TSVECTOR GENERATED ALWAYS AS (to_tsvector('english', coalesce(heading,'') || ' ' || content)) STORED`, `embedding VECTOR(256)` — indexed with `GIN(search_tsv)` and `HNSW(embedding vector_cosine_ops)`.
3. **`incident_clusters`**: `id UUID PK`, `primary_service TEXT`, `severity TEXT`, `title TEXT`, `centroid_embedding VECTOR(256)`, `incident_count INT DEFAULT 1`, `first_seen_at TIMESTAMPTZ`, `last_seen_at TIMESTAMPTZ`.
4. **`incidents`**: `id UUID PK` (UUIDv7), `idempotency_key TEXT UNIQUE NULL`, `source TEXT`, `service_hint TEXT NULL`, `title TEXT`, `body TEXT`, `metadata JSONB DEFAULT '{}'`, `embedding VECTOR(256) NULL`, `status TEXT CHECK (status IN ('PENDING','PROCESSING','TRIAGED','NEEDS_HUMAN_REVIEW','FAILED'))`, `cluster_id UUID NULL REFERENCES incident_clusters(id)`, `error_message TEXT NULL`, `created_at TIMESTAMPTZ`, `updated_at TIMESTAMPTZ` — indexed on `(created_at DESC, id DESC)` for `O(log N)` keyset pagination and `(status, created_at DESC)`.
5. **`outbox_events`**: `id UUID PK`, `aggregate_id UUID REFERENCES incidents(id) ON DELETE CASCADE`, `topic TEXT`, `payload JSONB`, `traceparent TEXT NULL`, `created_at TIMESTAMPTZ`, `published_at TIMESTAMPTZ NULL` — partial index `CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at) WHERE published_at IS NULL`.
6. **`triage_verdicts`**: `incident_id UUID PK REFERENCES incidents(id) ON DELETE CASCADE`, `severity TEXT CHECK (severity IN ('SEV-1','SEV-2','SEV-3','SEV-4'))`, `category TEXT`, `primary_service TEXT`, `suspected_change TEXT NULL`, `blast_radius TEXT`, `is_duplicate BOOLEAN`, `matched_postmortem_slug TEXT NULL`, `recommended_runbook_ref TEXT NULL`, `summary TEXT`, `routing_tier TEXT CHECK (routing_tier IN ('tier1_fast','tier2_llm'))`, `model_name TEXT`, `prompt_tokens INT`, `completion_tokens INT`, `estimated_cost_usd DOUBLE PRECISION`, `latency_ms DOUBLE PRECISION`, `guardrail_passed BOOLEAN`, `guardrail_repairs INT DEFAULT 0`, `unverified_claims JSONB DEFAULT '[]'`, `created_at TIMESTAMPTZ`.
7. **`incident_citations`**: `id BIGSERIAL PK`, `incident_id UUID REFERENCES incidents(id) ON DELETE CASCADE`, `field_name TEXT`, `source_kind TEXT CHECK (source_kind IN ('incident_body','kb_chunk'))`, `source_ref TEXT`, `verbatim_quote TEXT`, `char_start INT`, `char_end INT`.

### HTTP API Contract (`cairn-api`, OpenAPI 3.1, RFC 9457 `application/problem+json` errors)
- `POST /v1/incidents` — Optional `Idempotency-Key` header (replays existing `202` response if already seen). Atomically inserts `incidents` + `outbox_events` + `pg_notify('cairn_outbox', ...)`. Returns `202 Accepted` with `Location: /v1/incidents/{id}`.
- `GET /v1/incidents/{id}` — Returns full incident, current status, `cluster_id`, `triage_verdict` (when triaged/human-review), and verified `citations[]`.
- `GET /v1/incidents?limit=25&cursor=<b64url>&status=&service=` — `O(log N)` keyset pagination over `(created_at DESC, id DESC)`.
- `GET /v1/clusters?limit=25&cursor=<b64url>` — Active/recent deduplicated incident clusters with incident counts and latest severity.
- `POST /v1/kb/documents` — Ingests a markdown runbook or postmortem, splits by markdown headings into section anchors (`doc_slug#section_anchor`), computes embeddings, and upserts `kb_documents` + `kb_chunks`.
- `GET /healthz` (liveness) & `GET /readyz` (verifies PostgreSQL connectivity only — `cairn-api` intentionally has no NATS client so it remains ready and durably buffers incidents in `outbox_events` during broker outages; `cairn-relay` and `cairn-worker` expose separate readiness probes checking both PostgreSQL and NATS).
- Optional Bearer auth (`CAIRN_API_TOKEN`); open locally when unset, enforced on `/v1/*` when set.

### NATS JetStream & OpenTelemetry Contract
- **Stream**: `CAIRN_INCIDENTS` (`subjects=["incidents.triage"]`, `retention=WorkQueuePolicy`, `duplicate_window=120s`).
- **Dead-Letter Stream**: `CAIRN_DLQ` (`subjects=["incidents.dlq"]`, `retention=LimitsPolicy`).
- **Consumer**: Durable pull consumer `cairn-triage-workers` (`AckWait=30s`, `MaxDeliver=3`, `MaxAckPending=64`).
- **Idempotency & DLQ**: Worker checks `incidents.status` before processing (`TRIAGED` / `NEEDS_HUMAN_REVIEW` -> immediate `ack()`). On unhandled transient errors before `MaxDeliver`, `nak(delay=backoff)`; on attempt `>= MaxDeliver`, publishes failure payload to `incidents.dlq`, sets `incidents.status = 'FAILED'`, and `ack()`s.
- **Distributed Tracing**: `cairn-api` injects W3C `traceparent` into `outbox_events.traceparent`; `cairn-relay` copies it into NATS message headers; `cairn-worker` extracts parent context so a single trace spans HTTP ingress → outbox wait → NATS delivery → retrieval → LLM call → guardrail verification → DB commit.

### 4-Stage Triage Pipeline & Deterministic Guardrail
1. **Hybrid Retrieval & Candidate Cluster Lookup (PostgreSQL CTEs, `k = 60`)**:
   - Lexical top-20 via `ts_rank_cd(search_tsv, websearch_to_tsquery('english', $1))` + semantic top-20 via `embedding <=> $2`, fused by `score = coalesce(1.0/(60 + r_fts), 0) + coalesce(1.0/(60 + r_vec), 0)`, returning top-5 `kb_chunks` (runbooks + postmortems).
   - Read-only lookup of top active `incident_clusters` (`last_seen_at >= now() - interval '6 hours'`, cosine similarity `>= 0.82`) to provide candidate duplicate context to Stage 2.
2. **Tiered Routing**:
   - **Tier 1 (`FastRouter`)**: Deterministic classifier catches unambiguous benign healthcheck flaps / scheduled maintenance notices (`SEV-4`, `$0.00` LLM spend).
   - **Tier 2 (`StructuredLLMExtractor`)**: Calls configured `LLMProvider` with strict Pydantic JSON schema (`TriageDraft`), incident text, candidate cluster context, and top-5 retrieved `kb_chunks` (with explicit `doc_slug#section_anchor` headers).
3. **Deterministic Verbatim Quote & Anchor Guardrail**:
   - Every `evidence` item with `source_kind == 'incident_body'` must match a verbatim (whitespace-normalized) substring of `title + "\n" + body`, recording exact `(char_start, char_end)`.
   - Every `evidence` item with `source_kind == 'kb_chunk'`, `recommended_runbook_ref`, and `matched_postmortem_slug` must match an exact chunk/anchor present in the top-5 retrieved chunks.
   - `suspected_change` (when non-null) must appear verbatim in the incident text.
   - On any violation: **1 repair retry** passing the exact list of failed assertions back to `LLMProvider`. If still failing, null out unverified fields, set `guardrail_passed = false`, persist `unverified_claims`, and mark `status = 'NEEDS_HUMAN_REVIEW'`.
4. **Atomic Cluster Assignment & Verdict Commit**:
   - Inside a single PostgreSQL transaction, matches an active cluster (`last_seen_at >= now() - interval '6 hours'`) where `(primary_service = extracted.primary_service AND cosine_similarity >= 0.82)` — or `cosine_similarity >= 0.88` when `primary_service == "unknown"`.
   - Links to the matched cluster (`is_duplicate = true`, updating `incident_count`, running-mean `centroid_embedding`, `last_seen_at`, and escalating cluster `severity` to the highest severity seen) or inserts a new cluster, then writes `triage_verdicts`, `incident_citations`, and updates `incidents.status` + `cluster_id`.

### CI Evaluation Harness (`cairn-eval` / `make eval`)
- Runs directly against a real **PostgreSQL 16 (`pgvector`)** database/schema (`cairn_eval`, reset and seeded before each run) invoking the production `TriagePipeline` directly — exercising the exact production RRF and clustering SQL without NATS timing flakiness. Full `cairn-api` → `outbox_events` → `cairn-relay` → NATS JetStream → `cairn-worker` → DLQ/OTel behavior is verified separately by `tests/integration/` and `make k8s-smoke`.
- Committed corpus of **>= 50 realistic multi-service incidents** (`eval/corpus/incidents.jsonl`) + **>= 12 markdown runbooks & postmortems** (`eval/kb/`), including:
  - True `SEV-1`..`SEV-4` incidents across `checkout-api`, `payments-webhook`, `auth-token-service`, `search-indexer`, `notification-worker`.
  - Duplicate incident pairs (phrased differently, e.g., Alertmanager payload vs. engineer Slack dump).
  - Adversarial hallucination injection tests verifying that fabricated quotes or non-existent runbook anchors are caught by the guardrail (repairing or quarantining to `NEEDS_HUMAN_REVIEW` with **`0.0%` unverified citations** on `TRIAGED` verdicts).
- Emits `eval/results/baseline_scorecard.json` + `eval/results/baseline_scorecard.md` and enforces CI quality gates (`severity_accuracy >= 0.85`, `retrieval_recall_at_3 >= 0.85`, `cluster_f1 >= 0.80`, `unverified_citation_rate == 0.0`).

---

## 7. What's Left to the Builder

- Internal helper file breakdown inside each `src/cairn/<subpackage>/` directory.
- Authoring the 12+ realistic markdown runbooks/postmortems (`eval/kb/`) and 50+ labeled incidents (`eval/corpus/incidents.jsonl`).
- Tuning the deterministic token/n-gram hashing weights in `OfflineDeterministicEmbedder` and Tier-1/replay rules in `RuleBackedReplayLLMProvider` so offline `make eval` passes all CI thresholds cleanly without hardcoding incident IDs.
- Exact Kustomize CPU/memory requests/limits for single-node local `kind` (`deploy/k8s/overlays/local`) and GitHub Actions workflow steps (`.github/workflows/ci.yml`).
