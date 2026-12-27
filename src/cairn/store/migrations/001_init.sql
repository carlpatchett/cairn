-- Cairn initial PostgreSQL 16 schema (pgvector + tsvector + transactional outbox).
-- Note: `CREATE EXTENSION IF NOT EXISTS vector;` is executed in `public` before
-- this migration runs so isolated schemas (e.g. `cairn_eval`) resolve VECTOR(256).

CREATE TABLE IF NOT EXISTS kb_documents (
    id UUID PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    doc_type TEXT NOT NULL CHECK (doc_type IN ('runbook', 'postmortem')),
    service TEXT NOT NULL,
    title TEXT NOT NULL,
    raw_markdown TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS kb_chunks (
    id UUID PRIMARY KEY,
    document_id UUID NOT NULL REFERENCES kb_documents(id) ON DELETE CASCADE,
    doc_slug TEXT NOT NULL,
    section_anchor TEXT NOT NULL,
    heading TEXT NOT NULL,
    content TEXT NOT NULL,
    search_tsv TSVECTOR GENERATED ALWAYS AS (
        to_tsvector('english', coalesce(heading, '') || ' ' || content)
    ) STORED,
    embedding VECTOR(256) NOT NULL,
    UNIQUE (document_id, section_anchor)
);

CREATE INDEX IF NOT EXISTS idx_kb_chunks_search_tsv
    ON kb_chunks USING GIN (search_tsv);

CREATE INDEX IF NOT EXISTS idx_kb_chunks_embedding_hnsw
    ON kb_chunks USING hnsw (embedding vector_cosine_ops);

CREATE INDEX IF NOT EXISTS idx_kb_chunks_document_id
    ON kb_chunks (document_id);

CREATE TABLE IF NOT EXISTS incident_clusters (
    id UUID PRIMARY KEY,
    primary_service TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('SEV-1', 'SEV-2', 'SEV-3', 'SEV-4')),
    title TEXT NOT NULL,
    centroid_embedding VECTOR(256) NOT NULL,
    incident_count INT NOT NULL DEFAULT 1,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_incident_clusters_keyset
    ON incident_clusters (last_seen_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_incident_clusters_active
    ON incident_clusters (primary_service, last_seen_at DESC);

CREATE TABLE IF NOT EXISTS incidents (
    id UUID PRIMARY KEY,
    idempotency_key TEXT UNIQUE NULL,
    source TEXT NOT NULL,
    service_hint TEXT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    embedding VECTOR(256) NULL,
    status TEXT NOT NULL CHECK (
        status IN ('PENDING', 'PROCESSING', 'TRIAGED', 'NEEDS_HUMAN_REVIEW', 'FAILED')
    ),
    cluster_id UUID NULL REFERENCES incident_clusters(id),
    error_message TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_incidents_keyset
    ON incidents (created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_incidents_status_created
    ON incidents (status, created_at DESC);

CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY,
    aggregate_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    topic TEXT NOT NULL,
    payload JSONB NOT NULL,
    traceparent TEXT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until TIMESTAMPTZ NULL,
    published_at TIMESTAMPTZ NULL
);

ALTER TABLE outbox_events
    ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ NULL;

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events (created_at)
    WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS triage_verdicts (
    incident_id UUID PRIMARY KEY REFERENCES incidents(id) ON DELETE CASCADE,
    severity TEXT NOT NULL CHECK (severity IN ('SEV-1', 'SEV-2', 'SEV-3', 'SEV-4')),
    category TEXT NOT NULL,
    primary_service TEXT NOT NULL,
    suspected_change TEXT NULL,
    blast_radius TEXT NOT NULL,
    is_duplicate BOOLEAN NOT NULL,
    matched_postmortem_slug TEXT NULL,
    recommended_runbook_ref TEXT NULL,
    summary TEXT NOT NULL,
    routing_tier TEXT NOT NULL CHECK (routing_tier IN ('tier1_fast', 'tier2_llm')),
    model_name TEXT NOT NULL,
    prompt_tokens INT NOT NULL,
    completion_tokens INT NOT NULL,
    estimated_cost_usd DOUBLE PRECISION NOT NULL,
    latency_ms DOUBLE PRECISION NOT NULL,
    guardrail_passed BOOLEAN NOT NULL,
    guardrail_repairs INT NOT NULL DEFAULT 0,
    unverified_claims JSONB NOT NULL DEFAULT '[]'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS incident_citations (
    id BIGSERIAL PRIMARY KEY,
    incident_id UUID NOT NULL REFERENCES incidents(id) ON DELETE CASCADE,
    field_name TEXT NOT NULL,
    source_kind TEXT NOT NULL CHECK (source_kind IN ('incident_body', 'kb_chunk')),
    source_ref TEXT NOT NULL,
    verbatim_quote TEXT NOT NULL,
    char_start INT NOT NULL,
    char_end INT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_incident_citations_incident_id
    ON incident_citations (incident_id);
