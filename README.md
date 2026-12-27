# Cairn

**Pure-Python distributed engineering incident & postmortem triage platform.**

Cairn ingests unstructured engineering incident reports (Alertmanager, PagerDuty, Slack, or HTTP API), persists them via a PostgreSQL 16 transactional outbox, dispatches work over NATS JetStream, retrieves relevant runbooks and postmortems using hybrid PostgreSQL search (`tsvector` + `pgvector` Reciprocal Rank Fusion), clusters active duplicate incidents, executes tiered extraction (deterministic Tier-1 fast router → Tier-2 strict Pydantic LLM extraction), and enforces **deterministic verbatim quote & runbook-anchor verification** (`0.0%` unverified citations on `TRIAGED` verdicts).

Zero LangChain/LlamaIndex wrappers. Zero API keys required to run the full stack, integration tests, evaluation harness, or Kubernetes smoke test locally (`$0.00` spend in default offline mode), with pluggable live adapters for Gemini, OpenAI, and Anthropic.

---

## Architecture

```mermaid
flowchart LR
    Client["HTTP Client / Alertmanager"] -->|"POST /v1/incidents\n(Idempotency-Key)"| API["cairn-api\n(FastAPI + OTel)"]
    API -->|"Single Postgres Tx:\n1. INSERT incidents\n2. INSERT outbox_events (traceparent)\n3. NOTIFY cairn_outbox"| PG[("PostgreSQL 16\ntsvector + pgvector")]
    PG -->|"LISTEN + 500ms SKIP LOCKED poll"| Relay["cairn-relay\n(Outbox Publisher)"]
    Relay -->|"Publish incidents.triage\n(Nats-Msg-Id + traceparent)"| NATS["NATS JetStream\nCAIRN_INCIDENTS WorkQueue"]
    NATS -->|"Pull batch + AckWait 30s\nMaxDeliver 3 -> incidents.dlq"| Worker["cairn-worker\n(Async Pipeline + OTel)"]
    Worker -->|"1. Hybrid RRF Search + Cluster Dedup\n2. Tier-1 Router -> Tier-2 Pydantic LLM\n3. Verbatim Quote & Anchor Guardrail\n4. Atomic Verdict + Citations Tx"| PG
```

### Core Components

- **`cairn-api`** (`FastAPI`, `:8000`): OpenAPI 3.1 control plane with RFC 9562 UUIDv7 IDs, `Idempotency-Key` replay, `O(log N)` base64url keyset pagination, RFC 9457 `application/problem+json` error responses, and optional Bearer token auth (`CAIRN_API_TOKEN`). Intentionally holds **no NATS client** so `/readyz` checks PostgreSQL only and API pods stay ready to durably buffer incidents during broker outages.
- **`cairn-relay`** (`:8081/readyz`): Uses PostgreSQL `LISTEN cairn_outbox` with a `500ms` `FOR UPDATE SKIP LOCKED` fallback poll to publish outbox rows to NATS JetStream (`Nats-Msg-Id` dedup + W3C `traceparent` header propagation).
- **`cairn-worker`** (`:8082/readyz`): Durable JetStream pull consumer (`WorkQueuePolicy`, `AckWait=30s`, `MaxDeliver=3`, exponential backoff `nak`, `CAIRN_DLQ` dead-lettering) running the 4-stage `TriagePipeline`.
- **`cairn-seed`**: Applies PostgreSQL 16 migrations and indexes markdown runbooks/postmortems (`eval/kb/`) into `kb_documents` + `kb_chunks` with heading-derived section anchors (`doc_slug#section_anchor`).
- **`cairn-eval`**: Runs the 54-case golden & adversarial corpus directly against an isolated PostgreSQL `cairn_eval` schema, emitting `eval/results/baseline_scorecard.{json,md}` and failing CI if any quality gate regresses.

See [DECISIONS.md](DECISIONS.md) for the Architecture Decision Log.

---

## Quick Start

### Prerequisites

- Python `>=3.12` and [`uv`](https://docs.astral.sh/uv/)
- Docker & Docker Compose
- Optional for Kubernetes smoke test: [`kind`](https://kind.sigs.k8s.io/) and `kubectl`

### 1. Run the Full Local Stack (Docker Compose)

```bash
make demo
```

This builds the slim multi-stage `cairn:local` image and starts `postgres`, `nats`, `cairn-seed`, `cairn-api`, `cairn-relay`, and `cairn-worker`:

- OpenAPI 3.1 docs: `http://127.0.0.1:8000/docs`
- Readiness probes: `http://127.0.0.1:8000/readyz`, `http://127.0.0.1:8081/readyz`, `http://127.0.0.1:8082/readyz`
- Optional Jaeger tracing UI (`--profile observability`):

```bash
CAIRN_OTLP_ENDPOINT=http://jaeger:4318/v1/traces docker compose --profile app --profile observability up -d
# Open http://127.0.0.1:16686
```

### 2. Run Lint, Strict Typecheck, Unit + Integration Tests, and Eval Gates

```bash
make install
make lint
make typecheck
make test
make eval
```

### 3. Run the Kubernetes (`Kustomize` + `kind`) End-to-End Smoke Test

```bash
make k8s-smoke
make k8s-down
```

`make k8s-smoke` creates a local `kind` cluster (`cairn-local`), builds and loads `cairn:local`, applies `deploy/k8s/overlays/local` (deployments, readiness/liveness probes, `kb-seed` Job, and `NetworkPolicy`), submits two duplicate incidents plus one benign Tier-1 incident, asserts verified citations, duplicate cluster count `== 2`, Tier-1 fast routing, and `400 application/problem+json` on an invalid cursor.

---

## API Examples

### Submit an Incident (`POST /v1/incidents`)

```bash
curl -i -X POST http://127.0.0.1:8000/v1/incidents \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: alert-checkout-503-001" \
  -d '{
    "source": "alertmanager",
    "service_hint": "checkout-api",
    "title": "[FIRING] checkout-api PgBouncer connection pool exhausted (503 errors)",
    "body": "Alertmanager firing for checkout-api in us-east-1: PgBouncer connection pool exhausted with SQLSTATE 53300 and cl_waiting=310 on checkout_orders after release v3.21.0. 503 Service Unavailable affecting 45% of checkout requests.",
    "metadata": {"alertname": "CheckoutDbPoolExhausted", "region": "us-east-1"}
  }'
```

Returns `202 Accepted` with `Location: /v1/incidents/{id}`. Replaying the same `Idempotency-Key` returns the existing incident without duplicating outbox events.

### Poll Triage Verdict & Verified Citations (`GET /v1/incidents/{id}`)

```bash
curl -s http://127.0.0.1:8000/v1/incidents/<incident_id> | jq
```

Returns the incident record, `triage_verdict` (`severity`, `primary_service`, `routing_tier`, `recommended_runbook_ref`, `matched_postmortem_slug`, `guardrail_passed`, `estimated_cost_usd`, `latency_ms`), and deterministically verified `citations[]` with exact `(char_start, char_end)` offsets.

### Keyset Pagination & Deduplicated Clusters

```bash
# Keyset-paginated incident listing
curl -s "http://127.0.0.1:8000/v1/incidents?limit=25&status=TRIAGED" | jq

# Active/recent deduplicated incident clusters
curl -s "http://127.0.0.1:8000/v1/clusters?limit=25" | jq

# Invalid cursor returns RFC 9457 400 application/problem+json
curl -i "http://127.0.0.1:8000/v1/incidents?cursor=not-a-valid-cursor"
```

### Ingest a Runbook or Postmortem (`POST /v1/kb/documents`)

```bash
curl -s -X POST http://127.0.0.1:8000/v1/kb/documents \
  -H "Content-Type: application/json" \
  -d '{
    "slug": "runbook-checkout-api-db-pool",
    "doc_type": "runbook",
    "service": "checkout-api",
    "title": "Checkout API PgBouncer Pool Exhaustion",
    "raw_markdown": "# Checkout API PgBouncer Pool Exhaustion\n\n## Immediate Mitigation\nInspect `cl_waiting` on PgBouncer and roll back recent deploys."
  }' | jq
```

---

## Baseline Evaluation Scorecard

Generated directly by `make eval` (`eval/results/baseline_scorecard.md`) against PostgreSQL 16 (`pgvector`) over 12 seeded runbooks/postmortems and 54 labeled incidents (including duplicate pairs, benign Tier-1 flaps/maintenance notices, and 4 adversarial hallucination probes):

- **Overall CI Gate Status:** **PASS**
- **Seeded KB Documents:** `12`
- **Evaluated Incidents:** `54`
- **Tier-1 Fast-Routed Count:** `6`
- **Latency (p50 / p95):** `3.585 ms` / `5.007 ms`
- **Total Estimated LLM Cost:** `$0.000000`

| Metric | Observed | Gate Threshold | Status |
|---|---:|---:|:---:|
| Total Eval Cases | `54` | `>= 50` | **PASS** |
| Severity Accuracy | `0.9444` | `>= 0.8500` | **PASS** |
| Retrieval Recall@3 | `1.0000` | `>= 0.8500` | **PASS** |
| Pairwise Cluster F1 | `0.8571` | `>= 0.8000` | **PASS** |
| Unverified Citation Rate | `0.0000` | `== 0.0000` | **PASS** |
| Adversarial Catch Rate | `1.0000` | `== 1.0000` | **PASS** |

---

## Configuration

All services read `CAIRN_*` environment variables (via `pydantic-settings`):

| Variable | Default | Description |
|---|---|---|
| `CAIRN_DATABASE_URL` | `postgresql://cairn:cairn@127.0.0.1:5439/cairn` | PostgreSQL 16 (`pgvector`) connection string |
| `CAIRN_NATS_URL` | `nats://127.0.0.1:4229` | NATS JetStream server URL (`cairn-relay` & `cairn-worker` only) |
| `CAIRN_LLM_PROVIDER` | `offline` | `offline` \| `gemini` \| `openai` \| `anthropic` |
| `CAIRN_EMBED_PROVIDER` | `offline` | `offline` \| `openai` \| `gemini` |
| `CAIRN_EMBED_DIM` | `256` | Fixed vector dimensionality (`VECTOR(256)`) across offline and live providers |
| `CAIRN_API_TOKEN` | *(unset)* | Optional Bearer token enforced on `/v1/*` when set |
| `CAIRN_OTLP_ENDPOINT` | *(unset)* | Optional OTLP HTTP traces endpoint (e.g. `http://127.0.0.1:4318/v1/traces`) |
| `CAIRN_GEMINI_API_KEY` / `CAIRN_OPENAI_API_KEY` / `CAIRN_ANTHROPIC_API_KEY` | *(unset)* | Provider API key when using a live LLM or embedding backend |

---

## License

MIT — see [LICENSE](LICENSE).
