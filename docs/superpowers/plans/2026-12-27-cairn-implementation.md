# Cairn Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build **Cairn**, a pure-Python 3.12 distributed Engineering Incident & Postmortem Triage Platform pairing FastAPI, PostgreSQL 16 (`tsvector` + `pgvector` + transactional outbox), NATS JetStream lease workers, OpenTelemetry distributed tracing, deterministic verbatim citation guardrails, and an offline-reproducible 50+ case CI evaluation harness.

**Architecture:** `cairn-api` persists incoming incidents and `outbox_events` atomically in PostgreSQL 16 (`202 Accepted`) with zero NATS client coupling. `cairn-relay` publishes unpublished outbox rows to NATS JetStream (`CAIRN_INCIDENTS` `WorkQueue`) with `Nats-Msg-Id` deduplication and W3C `traceparent` headers, while `cairn-worker` pulls leased tasks, runs PostgreSQL Reciprocal Rank Fusion (`tsvector` + `pgvector`) retrieval, routes through a Tier-1 fast filter or Tier-2 structured Pydantic LLM extractor, deterministically verifies every verbatim quote and runbook anchor (1 bounded repair retry before `NEEDS_HUMAN_REVIEW`), and atomically assigns active-window duplicate clusters and verdicts.

**Architecture Diagram:**

```mermaid
graph TD
    subgraph "Ingress Control Plane"
        API["cairn-api (FastAPI + OTel)"]
    end

    subgraph "Durable Storage & Hybrid Search"
        PG[("PostgreSQL 16\ntsvector + pgvector + outbox_events")]
    end

    subgraph "Event-Driven Messaging"
        Relay["cairn-relay (LISTEN + SKIP LOCKED)"]
        NATS["NATS JetStream\nCAIRN_INCIDENTS + CAIRN_DLQ"]
    end

    subgraph "Async Triage & Verification"
        Worker["cairn-worker (Pull Consumer + OTel)"]
        Pipe["TriagePipeline\n(RRF -> Tier1/Tier2 -> Guardrail -> Cluster)"]
    end

    subgraph "Offline CI Quality Gate"
        Eval["cairn-eval (Isolated cairn_eval schema)"]
    end

    API -->|"Atomic tx + NOTIFY"| PG
    PG -->|"Unpublished outbox"| Relay
    Relay -->|"incidents.triage + traceparent"| NATS
    NATS -->|"AckWait 30s / MaxDeliver 3"| Worker
    Worker --> Pipe
    Pipe -->|"Verdicts + Citations + Clusters"| PG
    Eval -->|"Direct pipeline run"| Pipe
```

**Tech Stack:** `Python 3.12`, `uv`, `FastAPI`, `Pydantic v2`, `psycopg[binary,pool]` v3 async, `pgvector`, `nats-py`, `httpx`, `opentelemetry-sdk` / `opentelemetry-instrumentation-fastapi`, `pytest` / `pytest-asyncio`, `ruff`, `mypy --strict`, `Docker Compose`, `Kubernetes (Kustomize + kind)`.

**Spec:** [2026-12-27-cairn-design.md](file:///Users/carlpatchett/repos/cairn/docs/superpowers/specs/2026-12-27-cairn-design.md)

## Global Constraints

- Pure Python `>=3.12` managed via `uv`, passing `uv run ruff check src tests` and `uv run mypy --strict src tests`.
- Zero LangChain or LlamaIndex dependencies; all SQL, outbox relay, JetStream consumers, Pydantic schemas, and citation validators written from first principles.
- Embedding vector dimension fixed at `VECTOR(256)` (`CAIRN_EMBED_DIM=256`) across offline and live providers.
- `cairn-api` maintains zero NATS client dependency; `GET /readyz` checks PostgreSQL only.
- Guardrail enforces `0.0%` unverified citations on `TRIAGED` verdicts (at most 1 repair retry, then strip unverified fields and set `status = 'NEEDS_HUMAN_REVIEW'`).
- Zero employer-specific names or schemas; all seeded KB docs and eval incidents model generic cloud services (`checkout-api`, `payments-webhook`, `auth-token-service`, `search-indexer`, `notification-worker`).
- Kubernetes manifests use native Kustomize (`deploy/k8s/base` + `deploy/k8s/overlays/local`) without requiring `helm`.

## Review Focus

1. **Malformed or tampered base64url pagination cursors** on `GET /v1/incidents` or `GET /v1/clusters` must raise `InvalidCursorError` mapped to `400 application/problem+json`, never `500` (pinned in Task 1 & Task 5).
2. **Empty/symbol-only strings in `OfflineDeterministicEmbedder` and duplicate section headings in markdown runbooks** (`## Rollback` appearing twice) must produce finite zero-safe vectors (no `NaN`/`ZeroDivisionError` breaking `pgvector` HNSW) and unique anchors (`rollback`, `rollback-2`) (pinned in Task 2).
3. **Punctuation-heavy stack traces yielding zero PostgreSQL `websearch_to_tsquery` lexical matches** must still return semantic `pgvector` hits via `FULL OUTER JOIN` in `hybrid_rrf_search` without syntax errors or dropped rows (pinned in Task 3).
4. **Repeated or concurrent `POST /v1/incidents` with the same `Idempotency-Key`** must insert exactly one `incidents` row and **one** `outbox_events` row, returning `(existing_incident, created=False)` on replay (pinned in Task 3 & Task 5).
5. **Multi-line whitespace-wrapped quotes and hallucinated runbook anchors (`doc_slug#nonexistent`) from an LLM** must map back to exact `(char_start, char_end)` slices in raw incident text when valid, and trigger 1 repair retry followed by `NEEDS_HUMAN_REVIEW` quarantine (`unverified_citation_rate == 0.0`) when invalid (pinned in Task 4).

---

### Task 1: Project Scaffold, Config, Domain/Pydantic Schemas, UUIDv7 & Keyset Cursors

**Files:**
- Create: `pyproject.toml`, `LICENSE`, `.gitignore`, `DECISIONS.md`
- Create: `src/cairn/__init__.py`, `src/cairn/config.py`, `src/cairn/ids.py`, `src/cairn/models.py`
- Test: `tests/unit/test_models_and_cursors.py`

**Interfaces:**
- Consumes: none (foundation layer)
- Produces:
  - `Settings` (`pydantic_settings.BaseSettings` with `CAIRN_` env prefix: `database_url`, `nats_url`, `llm_provider`, `embed_provider`, `embed_dim=256`, `api_token`, `otlp_endpoint`, `api_host`, `api_port`, `relay_probe_port=8081`, `worker_probe_port=8082`, `gemini_api_key`, `openai_api_key`, `openai_base_url`, `anthropic_api_key`, `llm_model`, `embed_model`)
  - `new_uuid7() -> UUID`, `encode_cursor(created_at: datetime, record_id: UUID) -> str`, `decode_cursor(cursor: str) -> tuple[datetime, UUID]`, `InvalidCursorError(ValueError)`
  - Enums/Literals & Models: `Severity` (`"SEV-1" | "SEV-2" | "SEV-3" | "SEV-4"`), `SEVERITY_RANK: dict[Severity, int]`, `IncidentStatus` (`"PENDING" | "PROCESSING" | "TRIAGED" | "NEEDS_HUMAN_REVIEW" | "FAILED"`), `RoutingTier` (`"tier1_fast" | "tier2_llm"`), `SourceKind` (`"incident_body" | "kb_chunk"`), `DocType` (`"runbook" | "postmortem"`), `EvidenceDraft`, `TriageDraft`, `VerifiedCitation`, `TriageVerdict`, `IncidentRecord`, `OutboxEvent`, `RetrievedKBChunk`, `CandidateCluster`, `IncidentCreateRequest`, `IncidentAcceptedResponse`, `IncidentDetailResponse`, `PaginatedIncidentsResponse`, `ClusterSummary`, `PaginatedClustersResponse`, `KBDocumentUpsertRequest`, `KBDocumentUpsertResponse`, `ProblemDetails`

- [ ] **Step 1: Initialize package metadata and dev toolchain**
  Create `pyproject.toml` (Python `>=3.12`, dependencies: `fastapi`, `uvicorn[standard]`, `pydantic>=2.9`, `pydantic-settings>=2.5`, `psycopg[binary,pool]>=3.2`, `pgvector>=0.3`, `nats-py>=2.9`, `httpx>=0.27`, `opentelemetry-api`, `opentelemetry-sdk`, `opentelemetry-exporter-otlp-proto-http`, `opentelemetry-instrumentation-fastapi`; dev deps: `pytest`, `pytest-asyncio`, `ruff`, `mypy`; scripts: `cairn-api`, `cairn-relay`, `cairn-worker`, `cairn-eval`, `cairn-seed` pointing to `cairn.cli:*`; strict `mypy` & `ruff` config), `LICENSE` (MIT, Carl Patchett 2026), `.gitignore`, and `DECISIONS.md` (recording initial architectural decisions). Run `uv sync --python 3.12`.

- [ ] **Step 2: Write the failing unit tests in `tests/unit/test_models_and_cursors.py`**

```python
from datetime import UTC, datetime
import pytest
from cairn.config import Settings
from cairn.ids import InvalidCursorError, decode_cursor, encode_cursor, new_uuid7
from cairn.models import ProblemDetails, SEVERITY_RANK, TriageDraft

def test_uuid7_monotonic_and_version_7() -> None:
    u1, u2 = new_uuid7(), new_uuid7()
    assert u1.version == 7 and u2.version == 7
    assert u1 != u2

def test_cursor_roundtrip_and_invalid_cursors_raise() -> None:
    ts = datetime(2026, 12, 27, 15, 0, 0, tzinfo=UTC)
    rid = new_uuid7()
    token = encode_cursor(ts, rid)
    assert decode_cursor(token) == (ts, rid)
    for bad in ["", "not-base64!!!", "e30", "aW52YWxpZA=="]:
        with pytest.raises(InvalidCursorError):
            decode_cursor(bad)

def test_severity_rank_and_problem_details_defaults() -> None:
    assert SEVERITY_RANK["SEV-1"] < SEVERITY_RANK["SEV-4"]
    p = ProblemDetails(title="Bad Request", status=400, detail="Invalid cursor")
    assert p.type == "about:blank" and p.status == 400
    assert Settings().embed_dim == 256
```

- [ ] **Step 3: Run test to verify it fails**
  Run: `uv run pytest tests/unit/test_models_and_cursors.py -v`
  Expected: FAIL (`ModuleNotFoundError: No module named 'cairn'`).

- [ ] **Step 4: Implement `src/cairn/{__init__,config,ids,models}.py`**
  Implement RFC 9562 `new_uuid7()`, URL-safe JSON/pipe base64url keyset cursor encoding/decoding raising `InvalidCursorError` on any malformed/missing-field payload, `Settings` (`CAIRN_` prefix, default `database_url="postgresql://cairn:cairn@127.0.0.1:5439/cairn"`, `nats_url="nats://127.0.0.1:4229"`), and strict Pydantic v2 models matching the exact spec tables and API responses.

- [ ] **Step 5: Run tests, lint, and strict typecheck**
  Run: `uv run pytest tests/unit/test_models_and_cursors.py -v && uv run ruff check src tests && uv run mypy --strict src tests`
  Expected: PASS, 0 lint errors, 0 mypy errors.

- [ ] **Step 6: Commit**
  `git add pyproject.toml uv.lock LICENSE .gitignore DECISIONS.md src/cairn tests/unit/test_models_and_cursors.py && git commit -m "feat: scaffold Cairn package, config, UUIDv7, cursors, and domain models"`

---

### Task 2: OpenTelemetry W3C Trace Propagation, Embedding Providers & Markdown KB Chunker

**Files:**
- Create: `src/cairn/telemetry.py`, `src/cairn/embeddings.py`, `src/cairn/kb_chunker.py`
- Test: `tests/unit/test_telemetry_embeddings_chunker.py`

**Interfaces:**
- Consumes: `Settings` (`src/cairn/config.py`)
- Produces:
  - `configure_telemetry(service_name: str, otlp_endpoint: str | None = None) -> TracerProvider`
  - `current_traceparent() -> str | None`
  - `extract_parent_context(traceparent: str | None) -> Context`
  - `EmbeddingProvider` (`Protocol`: `async def embed(self, texts: Sequence[str]) -> list[list[float]]`)
  - `OfflineDeterministicEmbedder(dim: int = 256)`
  - `OpenAIEmbeddingProvider(api_key: str, model: str, dim: int = 256, base_url: str = "https://api.openai.com/v1")`
  - `GeminiEmbeddingProvider(api_key: str, model: str, dim: int = 256)`
  - `build_embedding_provider(settings: Settings) -> EmbeddingProvider`
  - `KBChunkDraft(doc_slug: str, section_anchor: str, heading: str, content: str)`
  - `chunk_markdown(doc_slug: str, raw_markdown: str) -> list[KBChunkDraft]`

- [ ] **Step 1: Write the failing unit tests in `tests/unit/test_telemetry_embeddings_chunker.py`**

```python
import math
import pytest
from opentelemetry import trace
from cairn.embeddings import OfflineDeterministicEmbedder
from cairn.kb_chunker import chunk_markdown
from cairn.telemetry import configure_telemetry, current_traceparent, extract_parent_context

@pytest.mark.asyncio
async def test_offline_embedder_dim_similarity_and_empty_safety() -> None:
    emb = OfflineDeterministicEmbedder(dim=256)
    vecs = await emb.embed([
        "checkout-api 502 Stripe webhook pool exhausted",
        "Stripe webhook connection pool exhaustion on checkout-api",
        "auth-token-service JWKS rotation TLS expiry",
        "",
        "!!! --- \n\t",
    ])
    assert all(len(v) == 256 and all(math.isfinite(x) for x in v) for v in vecs)
    def dot(a: list[float], b: list[float]) -> float:
        return sum(x * y for x, y in zip(a, b, strict=True))
    assert dot(vecs[0], vecs[1]) > dot(vecs[0], vecs[2])
    assert dot(vecs[3], vecs[3]) > 0.0  # non-zero unit fallback for HNSW cosine safety

def test_chunk_markdown_disambiguates_duplicate_headings() -> None:
    md = "# Payments Runbook\nIntro text.\n## Rollback\nFirst rollback.\n## Rollback\nSecond rollback.\n"
    chunks = chunk_markdown("payments-runbook", md)
    anchors = [c.section_anchor for c in chunks]
    assert anchors == ["payments-runbook", "rollback", "rollback-2"]

def test_w3c_traceparent_roundtrip() -> None:
    provider = configure_telemetry("cairn-test", otlp_endpoint=None)
    tracer = provider.get_tracer("cairn-test")
    with tracer.start_as_current_span("ingress") as parent:
        tp = current_traceparent()
        assert tp is not None and tp.startswith("00-")
        parent_trace_id = parent.get_span_context().trace_id
    ctx = extract_parent_context(tp)
    with tracer.start_as_current_span("worker", context=ctx) as child:
        assert child.get_span_context().trace_id == parent_trace_id
```

- [ ] **Step 2: Run test to verify it fails**
  Run: `uv run pytest tests/unit/test_telemetry_embeddings_chunker.py -v`
  Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `src/cairn/{telemetry,embeddings,kb_chunker}.py`**
  - `OfflineDeterministicEmbedder`: Hash lowercase word unigrams, word bigrams, and character 3-grams with signed BLAKE2b feature hashing into `dim=256`, then L2-normalize; if the input yields zero tokens/norm `0.0`, emit a deterministic finite unit basis vector `[1.0, 0.0, ...]` so `pgvector` cosine distance never encounters `NaN`.
  - `chunk_markdown`: Split on `#`/`##`/`###` headings outside fenced code blocks, slugify headings to lowercase hyphenated anchors, and append `-2`, `-3`, ... on duplicate anchors within a document.
  - `telemetry.py`: Use `opentelemetry.trace.propagation.tracecontext.TraceContextTextMapPropagator` for W3C `traceparent` injection/extraction and optional OTLP HTTP exporter when `otlp_endpoint` is set.

- [ ] **Step 4: Run tests, lint, and strict typecheck**
  Run: `uv run pytest tests/unit/test_telemetry_embeddings_chunker.py -v && uv run ruff check src tests && uv run mypy --strict src tests`
  Expected: PASS.

- [ ] **Step 5: Commit**
  `git add src/cairn/telemetry.py src/cairn/embeddings.py src/cairn/kb_chunker.py tests/unit/test_telemetry_embeddings_chunker.py && git commit -m "feat: add OTel W3C propagation, deterministic/live embedders, and markdown KB chunker"`

---

### Task 3: Docker Compose Infra, PostgreSQL 16 (`pgvector` + `tsvector`) Migrations & Repository

**Files:**
- Create: `docker-compose.yml`
- Create: `src/cairn/store/__init__.py`, `src/cairn/store/migrations/001_init.sql`, `src/cairn/store/repository.py`
- Test: `tests/integration/conftest.py`, `tests/integration/test_repository_postgres.py`

**Interfaces:**
- Consumes: `models.py`, `ids.py`, `kb_chunker.KBChunkDraft`
- Produces:
  - `CairnRepository(pool: AsyncConnectionPool)` with async methods:
    - `apply_migrations(schema: str = "public") -> None`
    - `ping() -> bool`
    - `upsert_kb_document(slug: str, doc_type: DocType, service: str, title: str, raw_markdown: str, chunks: Sequence[tuple[KBChunkDraft, Sequence[float]]]) -> UUID`
    - `ingest_incident_with_outbox(req: IncidentCreateRequest, idempotency_key: str | None, traceparent: str | None) -> tuple[IncidentRecord, bool]`
    - `claim_unpublished_outbox_batch(limit: int = 32) -> list[OutboxEvent]`
    - `mark_outbox_published(outbox_ids: Sequence[UUID]) -> None`
    - `get_incident_for_processing(incident_id: UUID) -> IncidentRecord | None`
    - `set_incident_processing(incident_id: UUID, embedding: Sequence[float]) -> bool`
    - `hybrid_rrf_search(query_text: str, query_embedding: Sequence[float], top_k: int = 5, rrf_k: int = 60) -> list[RetrievedKBChunk]`
    - `find_candidate_clusters(embedding: Sequence[float], window_hours: int = 6, min_similarity: float = 0.82, limit: int = 3) -> list[CandidateCluster]`
    - `commit_triage_verdict_and_cluster(incident_id: UUID, incident_title: str, embedding: Sequence[float], verdict: TriageVerdict, citations: Sequence[VerifiedCitation], final_status: IncidentStatus, window_hours: int = 6) -> tuple[UUID, bool]`
    - `mark_incident_failed(incident_id: UUID, error_message: str) -> None`
    - `get_incident_detail(incident_id: UUID) -> IncidentDetailResponse | None`
    - `list_incidents_keyset(limit: int = 25, cursor: str | None = None, status: IncidentStatus | None = None, service: str | None = None) -> PaginatedIncidentsResponse`
    - `list_clusters_keyset(limit: int = 25, cursor: str | None = None) -> PaginatedClustersResponse`

- [ ] **Step 1: Create `docker-compose.yml` and start PostgreSQL 16 (`pgvector`) + NATS JetStream**
  Define `postgres` (`pgvector/pgvector:pg16`, mapped to host `127.0.0.1:5439:5432` with healthcheck), `nats` (`nats:2.10-alpine` with `-js -m 8222`, mapped to `127.0.0.1:4229:4222` & `127.0.0.1:8229:8222`), optional `jaeger` (`jaegertracing/all-in-one:latest`, `--profile observability`), and app service definitions (`cairn-seed`, `cairn-api`, `cairn-relay`, `cairn-worker` under `--profile app`). Bring up infra: `docker compose up -d postgres nats`.

- [ ] **Step 2: Write the failing PostgreSQL integration tests in `tests/integration/conftest.py` and `tests/integration/test_repository_postgres.py`**
  Pin these behaviors against real PostgreSQL 16:
  - `test_ingest_idempotency_key_creates_single_incident_and_single_outbox` (Review Focus #4: two calls with same `idempotency_key` return `(inc, True)` then `(inc, False)` with `COUNT(outbox_events) == 1`).
  - `test_hybrid_rrf_search_handles_punctuation_stacktrace_with_zero_fts_hits` (Review Focus #3: raw punctuation-heavy traceback still returns ranked vector hits via `FULL OUTER JOIN`).
  - `test_commit_verdict_clusters_only_on_service_and_similarity_and_escalates_severity` (same service + cosine `>= 0.82` merges & escalates `SEV-3 -> SEV-1`; same service + unrelated embedding creates separate cluster).
  - `test_keyset_pagination_incidents_and_clusters` (verifies descending `(created_at, id)` order with no duplicates/gaps across pages).

- [ ] **Step 3: Run integration test to verify it fails**
  Run: `uv run pytest tests/integration/test_repository_postgres.py -v`
  Expected: FAIL (`ModuleNotFoundError: No module named 'cairn.store'`).

- [ ] **Step 4: Implement `001_init.sql` and `src/cairn/store/repository.py`**
  - Create all 7 tables from the spec (`kb_documents`, `kb_chunks` with `GIN(search_tsv)` & `HNSW(embedding vector_cosine_ops)`, `incident_clusters`, `incidents` with `(created_at DESC, id DESC)`, `outbox_events` with partial index `WHERE published_at IS NULL`, `triage_verdicts`, `incident_citations`).
  - In `ingest_incident_with_outbox`: use `INSERT INTO incidents ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING *`; only insert `outbox_events` and call `SELECT pg_notify('cairn_outbox', ...)` when a new row was inserted.
  - In `hybrid_rrf_search`: sanitize `query_text` (strip non-word noise / cap tokens), compute `fts` top-20 CTE and `vec` top-20 CTE, fuse via `FULL OUTER JOIN` with `COALESCE(1.0 / (%s + fts.r), 0.0) + COALESCE(1.0 / (%s + vec.r), 0.0)`.
  - In `commit_triage_verdict_and_cluster`: execute in a single transaction matching active 6h cluster on `(primary_service = %s AND (1 - (centroid_embedding <=> %s)) >= 0.82)` (or `>= 0.88` when `primary_service == "unknown"`), updating running-mean normalized centroid and escalating `severity` via `SEVERITY_RANK`.

- [ ] **Step 5: Run integration tests, lint, and strict typecheck**
  Run: `uv run pytest tests/integration/test_repository_postgres.py -v && uv run ruff check src tests && uv run mypy --strict src tests`
  Expected: PASS.

- [ ] **Step 6: Commit**
  `git add docker-compose.yml src/cairn/store tests/integration/conftest.py tests/integration/test_repository_postgres.py && git commit -m "feat: add Postgres 16 pgvector schema, hybrid RRF search, outbox, and clustering repository"`

---

### Task 4: Tier-1 Fast Router, Pluggable LLM Adapters, Citation Guardrail & `TriagePipeline`

**Files:**
- Create: `src/cairn/triage/__init__.py`, `src/cairn/triage/router.py`, `src/cairn/triage/pipeline.py`
- Create: `src/cairn/llm/__init__.py`, `src/cairn/llm/providers.py`
- Create: `src/cairn/guardrails/__init__.py`, `src/cairn/guardrails/citations.py`
- Test: `tests/unit/test_guardrails_and_router.py`, `tests/unit/test_triage_pipeline.py`

**Interfaces:**
- Consumes: `models.py`, `embeddings.EmbeddingProvider`, `store.repository.CairnRepository`, `telemetry.py`
- Produces:
  - `FastRouter.try_route(title: str, body: str, service_hint: str | None, metadata: dict[str, Any]) -> TriageDraft | None`
  - `LLMCompletion(draft: TriageDraft, model_name: str, prompt_tokens: int, completion_tokens: int, estimated_cost_usd: float)`
  - `LLMProvider` (`Protocol`: `async def extract_triage(self, incident_title: str, incident_body: str, service_hint: str | None, retrieved_chunks: Sequence[RetrievedKBChunk], candidate_clusters: Sequence[CandidateCluster], repair_errors: Sequence[str] | None = None) -> LLMCompletion`)
  - `RuleBackedReplayLLMProvider`, `OpenAICompatibleLLMProvider`, `GeminiLLMProvider`, `AnthropicLLMProvider`, `build_llm_provider(settings: Settings) -> LLMProvider`
  - `GuardrailResult(passed: bool, verified_citations: list[VerifiedCitation], sanitized_draft: TriageDraft, errors: list[str])`
  - `verify_triage_draft(draft: TriageDraft, incident_text: str, retrieved_chunks: Sequence[RetrievedKBChunk]) -> GuardrailResult`
  - `TriagePipeline(repo: CairnRepository, embedder: EmbeddingProvider, llm: LLMProvider, router: FastRouter | None = None)` with `async def process_incident(self, incident_id: UUID) -> TriageVerdict`

- [ ] **Step 1: Write the failing unit tests in `tests/unit/test_guardrails_and_router.py` and `tests/unit/test_triage_pipeline.py`**
  Pin these behaviors:
  - `test_fast_router_routes_benign_healthcheck_flap_to_sev4_without_llm` and `test_fast_router_escalates_real_outage_to_none`.
  - `test_verify_triage_draft_maps_multiline_whitespace_quote_offsets` (Review Focus #5: whitespace-collapsed quote matches across newlines and records exact `(char_start, char_end)` in raw `incident_text`).
  - `test_verify_triage_draft_rejects_hallucinated_anchor_and_suspected_change` (Review Focus #5: fabricated `doc_slug#missing`, fabricated `kb_chunk` quote, or non-verbatim `suspected_change` fails guardrail and populates `errors`).
  - `test_pipeline_repairs_once_on_hallucination_and_quarantines_if_still_invalid` (verifies `LLMProvider.extract_triage` is called at most twice — initial + 1 repair — and if repair still hallucinates, strips unverified fields, sets `guardrail_passed=False`, `status='NEEDS_HUMAN_REVIEW'`, and persists `0` unverified citations).

- [ ] **Step 2: Run unit tests to verify they fail**
  Run: `uv run pytest tests/unit/test_guardrails_and_router.py tests/unit/test_triage_pipeline.py -v`
  Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `router.py`, `providers.py`, `citations.py`, and `pipeline.py`**
  - `verify_triage_draft`: Build whitespace-normalized index map back to raw string indices so multi-line quotes match verbatim and produce accurate `(char_start, char_end)` offsets. Validate `recommended_runbook_ref` (`f"{c.doc_slug}#{c.section_anchor}"`), `matched_postmortem_slug`, `kb_chunk` quotes against retrieved top-K chunks, and `suspected_change` verbatim against `incident_text`.
  - `RuleBackedReplayLLMProvider`: Extracts severity, category, primary service, verbatim release/deploy/PR `suspected_change` tokens, blast radius, and verbatim evidence quotes from the incident text and top retrieved `kb_chunks` using general domain heuristics (zero hardcoded incident IDs), and honors `repair_errors` when repairing.
  - Live providers (`GeminiLLMProvider`, `OpenAICompatibleLLMProvider`, `AnthropicLLMProvider`): Call native REST endpoints via `httpx.AsyncClient` with JSON schema instructions, bounded exponential backoff on `429`/`5xx`, Pydantic validation of output, and token/cost accounting.

- [ ] **Step 4: Run unit tests, lint, and strict typecheck**
  Run: `uv run pytest tests/unit/test_guardrails_and_router.py tests/unit/test_triage_pipeline.py -v && uv run ruff check src tests && uv run mypy --strict src tests`
  Expected: PASS.

- [ ] **Step 5: Commit**
  `git add src/cairn/triage src/cairn/llm src/cairn/guardrails tests/unit/test_guardrails_and_router.py tests/unit/test_triage_pipeline.py && git commit -m "feat: add Tier-1 router, pluggable LLM providers, citation guardrail, and TriagePipeline"`

---

### Task 5: FastAPI Control Plane (`cairn-api`), Outbox Relay (`cairn-relay`), JetStream Worker (`cairn-worker`) & CLI

**Files:**
- Create: `src/cairn/api/__init__.py`, `src/cairn/api/app.py`
- Create: `src/cairn/relay/__init__.py`, `src/cairn/relay/service.py`
- Create: `src/cairn/worker/__init__.py`, `src/cairn/worker/service.py`
- Create: `src/cairn/cli.py`
- Test: `tests/unit/test_api_errors_and_auth.py`, `tests/integration/test_end_to_end_pipeline.py`

**Interfaces:**
- Consumes: `Settings`, `CairnRepository`, `TriagePipeline`, `EmbeddingProvider`, `chunk_markdown`, `telemetry.py`
- Produces:
  - `create_app(settings: Settings, repo: CairnRepository | None = None, embedder: EmbeddingProvider | None = None) -> FastAPI`
  - `OutboxRelay(settings: Settings, repo: CairnRepository)` (`run_once() -> int`, `run_forever(stop_event: asyncio.Event) -> None`, readiness probe on `relay_probe_port`)
  - `TriageWorker(settings: Settings, repo: CairnRepository, pipeline: TriagePipeline)` (`ensure_streams(js) -> None`, `run_forever(stop_event: asyncio.Event) -> None`, readiness probe on `worker_probe_port`)
  - CLI entrypoints in `src/cairn/cli.py`: `run_api`, `run_relay`, `run_worker`, `run_seed`, `run_eval`

- [ ] **Step 1: Write the failing unit & end-to-end integration tests**
  - `tests/unit/test_api_errors_and_auth.py`:
    - Invalid cursor on `GET /v1/incidents?cursor=bad` and `GET /v1/clusters?cursor=bad` returns `400` with `Content-Type: application/problem+json` (Review Focus #1).
    - Optional `CAIRN_API_TOKEN` enforces `401 application/problem+json` on `/v1/*` while leaving `/healthz` and `/readyz` unauthenticated.
  - `tests/integration/test_end_to_end_pipeline.py` (real Postgres 16 + real NATS JetStream):
    - Full flow: `POST /v1/kb/documents` → `POST /v1/incidents` (`202 Accepted` + `Location` + `Idempotency-Key` replay returns same ID with 1 outbox row) → `cairn-relay` → NATS `CAIRN_INCIDENTS` → `cairn-worker` → `GET /v1/incidents/{id}` returns `TRIAGED` with verified citations and matching W3C `trace_id` between API and Worker OTel spans.
    - **Broker outage resilience**: With `cairn-relay` stopped and no NATS connection in `cairn-api`, `GET /readyz` returns `200 OK` and `POST /v1/incidents` returns `202 Accepted`; starting `cairn-relay` drains `outbox_events` and completes triage.
    - **Poison-pill DLQ**: Failing pipeline exhausts `MaxDeliver=3`, publishes message to `CAIRN_DLQ` (`incidents.dlq`), and marks `incidents.status == 'FAILED'`.

- [ ] **Step 2: Run tests to verify they fail**
  Run: `uv run pytest tests/unit/test_api_errors_and_auth.py tests/integration/test_end_to_end_pipeline.py -v`
  Expected: FAIL (`ModuleNotFoundError`).

- [ ] **Step 3: Implement `api/app.py`, `relay/service.py`, `worker/service.py`, and `cli.py`**
  - Verify `src/cairn/api/app.py` has **zero `nats` imports** and `/readyz` checks `await repo.ping()` only.
  - In `relay/service.py`: use `LISTEN cairn_outbox` + `500ms` `SKIP LOCKED` fallback poll; publish to `incidents.triage` with `headers={"Nats-Msg-Id": str(ev.id), "traceparent": ev.traceparent}` (when non-null).
  - In `worker/service.py`: ensure `CAIRN_INCIDENTS` (`WorkQueuePolicy`, `duplicate_window=120s`) and `CAIRN_DLQ` (`LimitsPolicy`), pull from `cairn-triage-workers` (`AckWait=30s`, `MaxDeliver=3`, `MaxAckPending=64`), extract W3C parent context from NATS headers, skip already-terminal incidents, route `num_delivered >= MaxDeliver` errors to `incidents.dlq` + `mark_incident_failed`, and serve lightweight async HTTP `/healthz` + `/readyz` (checking Postgres + NATS) on `:8081` (relay) and `:8082` (worker).

- [ ] **Step 4: Run unit & integration tests, lint, and strict typecheck**
  Run: `uv run pytest tests/unit tests/integration -v && uv run ruff check src tests && uv run mypy --strict src tests`
  Expected: PASS.

- [ ] **Step 5: Commit**
  `git add src/cairn/api src/cairn/relay src/cairn/worker src/cairn/cli.py tests/unit/test_api_errors_and_auth.py tests/integration/test_end_to_end_pipeline.py && git commit -m "feat: add FastAPI control plane, outbox relay, JetStream worker, and CLI"`

---

### Task 6: Seeded KB (12 Docs), Golden Eval Corpus (54 Incidents) & CI Evaluation Harness (`cairn-eval`)

**Files:**
- Create: `eval/kb/*.md` (12 realistic markdown runbooks & postmortems across `checkout-api`, `payments-webhook`, `auth-token-service`, `search-indexer`, `notification-worker`)
- Create: `eval/corpus/incidents.jsonl` (54 labeled incidents covering `SEV-1`..`SEV-4`, differently-phrased duplicate pairs, Tier-1 noise flaps, and adversarial hallucination cases)
- Create: `src/cairn/eval/__init__.py`, `src/cairn/eval/harness.py`
- Generate: `eval/results/baseline_scorecard.json`, `eval/results/baseline_scorecard.md`
- Test: `tests/integration/test_eval_harness.py`

**Interfaces:**
- Consumes: `Settings`, `CairnRepository`, `TriagePipeline`, `OfflineDeterministicEmbedder`, `RuleBackedReplayLLMProvider`, `chunk_markdown`
- Produces:
  - `EvalScorecard` (Pydantic model: `total_cases`, `severity_accuracy`, `retrieval_recall_at_3`, `cluster_f1`, `unverified_citation_rate`, `adversarial_catch_rate`, `tier1_routed_count`, `p50_latency_ms`, `p95_latency_ms`, `total_estimated_cost_usd`, `passed_gates`)
  - `run_evaluation(settings: Settings, kb_dir: Path, corpus_path: Path, output_dir: Path) -> EvalScorecard`

- [ ] **Step 1: Author the 12 realistic KB docs (`eval/kb/*.md`) and 54-case golden corpus (`eval/corpus/incidents.jsonl`)**
  Cover all 5 generic services (`checkout-api`, `payments-webhook`, `auth-token-service`, `search-indexer`, `notification-worker`) with realistic runbook sections/anchors (`#rollback`, `#diagnostics`, `#mitigation`), historical postmortems, 10+ differently-phrased duplicate pairs (Alertmanager JSON/text vs. engineer Slack dump), Tier-1 benign healthcheck flaps, and 4 adversarial hallucination probe cases.

- [ ] **Step 2: Write the failing eval integration test in `tests/integration/test_eval_harness.py`**

```python
from pathlib import Path
import pytest
from cairn.config import Settings
from cairn.eval.harness import run_evaluation

@pytest.mark.asyncio
async def test_offline_eval_harness_passes_all_ci_gates(tmp_path: Path) -> None:
    scorecard = await run_evaluation(
        settings=Settings(),
        kb_dir=Path("eval/kb"),
        corpus_path=Path("eval/corpus/incidents.jsonl"),
        output_dir=tmp_path,
    )
    assert scorecard.total_cases >= 50
    assert scorecard.severity_accuracy >= 0.85
    assert scorecard.retrieval_recall_at_3 >= 0.85
    assert scorecard.cluster_f1 >= 0.80
    assert scorecard.unverified_citation_rate == 0.0
    assert scorecard.adversarial_catch_rate == 1.0
    assert scorecard.passed_gates is True
    assert (tmp_path / "baseline_scorecard.md").exists()
```

- [ ] **Step 3: Run test to verify it fails**
  Run: `uv run pytest tests/integration/test_eval_harness.py -v`
  Expected: FAIL (`ModuleNotFoundError: No module named 'cairn.eval'`).

- [ ] **Step 4: Implement `src/cairn/eval/harness.py` and wire `cairn-eval` / `cairn-seed` in `cli.py`**
  Reset and apply migrations in an isolated PostgreSQL schema `cairn_eval` (`DROP SCHEMA IF EXISTS cairn_eval CASCADE; CREATE SCHEMA cairn_eval; SET search_path TO cairn_eval, public;`), seed `eval/kb/*.md`, run `TriagePipeline` across all 54 incidents plus an adversarial hallucinating provider wrapper over the 4 probe cases, compute pairwise duplicate `cluster_f1`, `retrieval_recall_at_3`, `severity_accuracy`, `unverified_citation_rate`, and write `baseline_scorecard.json` + `baseline_scorecard.md`. Exit non-zero in `cairn-eval` CLI if `not scorecard.passed_gates`.

- [ ] **Step 5: Run eval harness, generate committed baseline scorecard, and verify**
  Run: `uv run cairn-eval && uv run pytest tests/integration/test_eval_harness.py -v && uv run ruff check src tests && uv run mypy --strict src tests`
  Expected: All gates PASS (`severity_accuracy >= 0.85`, `retrieval_recall_at_3 >= 0.85`, `cluster_f1 >= 0.80`, `unverified_citation_rate == 0.0`) and `eval/results/baseline_scorecard.{json,md}` written.

- [ ] **Step 6: Commit**
  `git add eval src/cairn/eval src/cairn/cli.py tests/integration/test_eval_harness.py && git commit -m "feat: add 54-case golden corpus, 12 KB docs, and Postgres CI eval harness"`

---

### Task 7: Slim Dockerfile, `Makefile`, Kubernetes (`Kustomize` + `kind` Smoke Test), GitHub Actions CI, `README.md` & GitHub Repo Publish

**Files:**
- Create: `Dockerfile`, `.dockerignore`, `Makefile`
- Create: `deploy/k8s/base/{kustomization.yaml,postgres.yaml,nats.yaml,seed-job.yaml,cairn-api.yaml,cairn-relay.yaml,cairn-worker.yaml,networkpolicy.yaml}`
- Create: `deploy/k8s/overlays/local/{kustomization.yaml,api-nodeport-patch.yaml}`
- Create: `scripts/k8s_smoke.sh`, `.github/workflows/ci.yml`, `README.md`
- Modify: `DECISIONS.md`

**Interfaces:**
- Consumes: `cairn-api`, `cairn-relay`, `cairn-worker`, `cairn-seed`, `cairn-eval` CLI entrypoints & `eval/results/baseline_scorecard.md`
- Produces: Reproducible single-command local Compose demo, `kind` + Kustomize E2E smoke test, GitHub Actions CI workflow, and public `github.com/carlpatchett/cairn` repository

- [ ] **Step 1: Create multi-stage slim `Dockerfile`, `.dockerignore`, and `Makefile`**
  - `Dockerfile`: `python:3.12-slim` + `uv` builder stage (`uv sync --frozen --no-dev`), non-root runtime user `cairn`, shared across all 4 service commands.
  - `Makefile`: targets `install`, `lint`, `typecheck`, `test`, `eval`, `demo`, `k8s-up`, `k8s-smoke`, `k8s-down`.

- [ ] **Step 2: Create Kustomize manifests (`deploy/k8s/base` + `deploy/k8s/overlays/local`) and `scripts/k8s_smoke.sh`**
  - Include liveness/readiness probes (`cairn-api` `/readyz` Postgres-only; `cairn-relay` `:8081/readyz`; `cairn-worker` `:8082/readyz`), `kb-seed` Job, and `NetworkPolicy`.
  - `scripts/k8s_smoke.sh`: builds & loads `cairn:local` into `kind`, applies `kubectl apply -k deploy/k8s/overlays/local`, waits for deployments + seed Job, submits two duplicate incidents + one benign Tier-1 incident via `POST /v1/incidents` (`Idempotency-Key`), polls `GET /v1/incidents/{id}` until `TRIAGED`, asserts verified citations, duplicate cluster count `== 2`, and `400 application/problem+json` on an invalid cursor.

- [ ] **Step 3: Create `.github/workflows/ci.yml` and flagship `README.md`**
  - `.github/workflows/ci.yml`: Postgres 16 (`pgvector/pgvector:pg16`) + NATS (`nats:2.10-alpine -js`) service containers running `ruff`, `mypy --strict`, `pytest`, `cairn-eval`, and `docker compose config --quiet`.
  - `README.md`: Architecture Mermaid diagram, quick start (`make demo`, `make eval`, `make k8s-smoke`), API examples, and exact regenerated scorecard table copied verbatim from `eval/results/baseline_scorecard.md`.

- [ ] **Step 4: Run full verification suite end-to-end**
  Run: `make lint && make typecheck && make test && make eval && make k8s-smoke && make k8s-down`
  Expected: Exit 0 across all checks (lint, mypy strict, unit + integration tests, eval gates, and live `kind` Kubernetes smoke test).

- [ ] **Step 5: Commit & publish public repository to GitHub**
  `git add Dockerfile .dockerignore Makefile deploy scripts .github README.md DECISIONS.md && git commit -m "feat: add Docker, Kustomize/kind smoke test, GitHub Actions CI, and README"`
  Publish with `gh repo create carlpatchett/cairn --public --source=. --remote=origin --push --description "Pure-Python distributed engineering incident & postmortem triage platform: FastAPI, PostgreSQL 16 (pgvector + outbox), NATS JetStream, OpenTelemetry, deterministic citation guardrails, and K8s"`.
