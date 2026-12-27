"""PostgreSQL 16 (pgvector + tsvector) repository for Cairn."""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from uuid import UUID

from psycopg import sql
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from cairn.ids import decode_cursor, encode_cursor, new_uuid7
from cairn.kb_chunker import KBChunkDraft
from cairn.models import (
    SEVERITY_RANK,
    CandidateCluster,
    ClusterSummary,
    DocType,
    IncidentCreateRequest,
    IncidentDetailResponse,
    IncidentRecord,
    IncidentStatus,
    OutboxEvent,
    PaginatedClustersResponse,
    PaginatedIncidentsResponse,
    RetrievedKBChunk,
    RoutingTier,
    Severity,
    SourceKind,
    TriageVerdict,
    VerifiedCitation,
)

_MIGRATIONS_DIR = Path(__file__).parent / "migrations"
_SCHEMA_NAME_RE = re.compile(r"^[a-z_][a-z0-9_]*$")
_FTS_TOKEN_RE = re.compile(r"[a-zA-Z0-9]+")
_FTS_BOOL_WORDS = frozenset({"or", "and", "not"})
_MAX_FTS_TOKENS = 32


def _format_vector(vec: Sequence[float]) -> str:
    """Serialize a float sequence as a pgvector literal (`[v0,v1,...]`)."""
    return "[" + ",".join(f"{float(x):.8f}" for x in vec) + "]"


def _parse_vector(raw: str) -> list[float]:
    """Parse a pgvector text literal (`[v0,v1,...]`) into a list of floats."""
    stripped = raw.strip()
    if stripped.startswith("[") and stripped.endswith("]"):
        stripped = stripped[1:-1]
    if not stripped:
        return []
    return [float(part) for part in stripped.split(",")]


def _normalize_vector(vec: Sequence[float]) -> list[float]:
    """L2-normalize a vector, returning the original values if zero-norm."""
    values = [float(x) for x in vec]
    norm = math.sqrt(sum(x * x for x in values))
    if norm == 0.0 or not math.isfinite(norm):
        return values
    return [x / norm for x in values]


def _sanitize_fts_query(query_text: str) -> str:
    """Strip punctuation noise, boolean keywords, and cap tokens for websearch_to_tsquery."""
    tokens = [
        tok for tok in _FTS_TOKEN_RE.findall(query_text) if tok.lower() not in _FTS_BOOL_WORDS
    ][:_MAX_FTS_TOKENS]
    return " OR ".join(tokens)


def _row_to_incident(row: tuple[Any, ...]) -> IncidentRecord:
    return IncidentRecord(
        id=row[0],
        idempotency_key=row[1],
        source=row[2],
        service_hint=row[3],
        title=row[4],
        body=row[5],
        metadata=dict(row[6]) if isinstance(row[6], dict) else {},
        status=cast(IncidentStatus, row[7]),
        cluster_id=row[8],
        error_message=row[9],
        created_at=row[10],
        updated_at=row[11],
    )


def _row_to_verdict(row: tuple[Any, ...]) -> TriageVerdict:
    raw_claims = row[18]
    claims = [str(c) for c in raw_claims] if isinstance(raw_claims, list) else []
    return TriageVerdict(
        incident_id=row[0],
        severity=cast(Severity, row[1]),
        category=row[2],
        primary_service=row[3],
        suspected_change=row[4],
        blast_radius=row[5],
        is_duplicate=bool(row[6]),
        matched_postmortem_slug=row[7],
        recommended_runbook_ref=row[8],
        summary=row[9],
        routing_tier=cast(RoutingTier, row[10]),
        model_name=row[11],
        prompt_tokens=int(row[12]),
        completion_tokens=int(row[13]),
        estimated_cost_usd=float(row[14]),
        latency_ms=float(row[15]),
        guardrail_passed=bool(row[16]),
        guardrail_repairs=int(row[17]),
        unverified_claims=claims,
        created_at=row[19],
    )


class CairnRepository:
    """Async PostgreSQL 16 repository encapsulating schema, RRF search, outbox, and clustering."""

    def __init__(self, pool: AsyncConnectionPool[Any]) -> None:
        self._pool = pool

    async def apply_migrations(self, schema: str = "public") -> None:
        """Apply SQL migrations into ``schema``, ensuring pgvector exists in ``public``."""
        if not _SCHEMA_NAME_RE.fullmatch(schema):
            raise ValueError(f"Invalid PostgreSQL schema name: {schema!r}")

        migration_sql = (_MIGRATIONS_DIR / "001_init.sql").read_text(encoding="utf-8")

        async with self._pool.connection() as conn:
            # Ensure pgvector is installed in public before switching search_path
            await conn.execute("SET LOCAL search_path TO public")
            await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            if schema != "public":
                await conn.execute(
                    sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema))
                )
            await conn.execute(
                sql.SQL("SET LOCAL search_path TO {}, public").format(sql.Identifier(schema))
            )
            await conn.execute(migration_sql)
            await conn.commit()

    async def ping(self) -> bool:
        """Verify PostgreSQL connectivity."""
        try:
            async with self._pool.connection() as conn:
                cur = await conn.execute("SELECT 1")
                row = await cur.fetchone()
                return row is not None and row[0] == 1
        except Exception:
            return False

    async def upsert_kb_document(
        self,
        slug: str,
        doc_type: DocType,
        service: str,
        title: str,
        raw_markdown: str,
        chunks: Sequence[tuple[KBChunkDraft, Sequence[float]]],
    ) -> UUID:
        """Upsert a KB document and replace its indexed chunks atomically."""
        doc_id = new_uuid7()
        now = datetime.now(UTC)

        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                INSERT INTO kb_documents (
                    id, slug, doc_type, service, title, raw_markdown, created_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (slug) DO UPDATE SET
                    doc_type = EXCLUDED.doc_type,
                    service = EXCLUDED.service,
                    title = EXCLUDED.title,
                    raw_markdown = EXCLUDED.raw_markdown
                RETURNING id
                """,
                (doc_id, slug, doc_type, service, title, raw_markdown, now),
            )
            row = await cur.fetchone()
            assert row is not None
            persisted_doc_id = cast(UUID, row[0])

            await conn.execute(
                "DELETE FROM kb_chunks WHERE document_id = %s",
                (persisted_doc_id,),
            )

            for draft, embedding in chunks:
                await conn.execute(
                    """
                    INSERT INTO kb_chunks (
                        id, document_id, doc_slug, section_anchor, heading, content, embedding
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s::vector)
                    """,
                    (
                        new_uuid7(),
                        persisted_doc_id,
                        draft.doc_slug,
                        draft.section_anchor,
                        draft.heading,
                        draft.content,
                        _format_vector(embedding),
                    ),
                )

            await conn.commit()
            return persisted_doc_id

    async def ingest_incident_with_outbox(
        self,
        req: IncidentCreateRequest,
        idempotency_key: str | None,
        traceparent: str | None,
    ) -> tuple[IncidentRecord, bool]:
        """Atomically insert an incident and outbox event, honoring Idempotency-Key."""
        incident_id = new_uuid7()
        now = datetime.now(UTC)

        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                INSERT INTO incidents (
                    id, idempotency_key, source, service_hint, title, body,
                    metadata, status, created_at, updated_at
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'PENDING', %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING
                    id, idempotency_key, source, service_hint, title, body,
                    metadata, status, cluster_id, error_message, created_at, updated_at
                """,
                (
                    incident_id,
                    idempotency_key,
                    req.source,
                    req.service_hint,
                    req.title,
                    req.body,
                    Jsonb(req.metadata),
                    now,
                    now,
                ),
            )
            inserted_row = await cur.fetchone()

            if inserted_row is not None:
                incident = _row_to_incident(inserted_row)
                outbox_id = new_uuid7()
                payload: dict[str, Any] = {
                    "incident_id": str(incident.id),
                    "source": incident.source,
                    "service_hint": incident.service_hint,
                }
                await conn.execute(
                    """
                    INSERT INTO outbox_events (
                        id, aggregate_id, topic, payload, traceparent, created_at
                    )
                    VALUES (%s, %s, 'incidents.triage', %s, %s, %s)
                    """,
                    (outbox_id, incident.id, Jsonb(payload), traceparent, now),
                )
                await conn.execute("SELECT pg_notify('cairn_outbox', %s)", (str(outbox_id),))
                await conn.commit()
                return incident, True

            cur_existing = await conn.execute(
                """
                SELECT
                    id, idempotency_key, source, service_hint, title, body,
                    metadata, status, cluster_id, error_message, created_at, updated_at
                FROM incidents
                WHERE idempotency_key = %s
                """,
                (idempotency_key,),
            )
            existing_row = await cur_existing.fetchone()
            await conn.commit()
            if existing_row is None:
                raise RuntimeError(
                    f"Idempotency conflict occurred for key {idempotency_key!r} but row not found"
                )
            return _row_to_incident(existing_row), False

    async def claim_unpublished_outbox_batch(self, limit: int = 32) -> list[OutboxEvent]:
        """Atomically lease up to ``limit`` unpublished outbox events using SKIP LOCKED."""
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                WITH claimed AS (
                    SELECT id
                    FROM outbox_events
                    WHERE published_at IS NULL
                      AND (locked_until IS NULL OR locked_until < now())
                    ORDER BY created_at ASC, id ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE outbox_events o
                SET locked_until = now() + interval '15 seconds'
                FROM claimed
                WHERE o.id = claimed.id
                RETURNING
                    o.id, o.aggregate_id, o.topic, o.payload,
                    o.traceparent, o.created_at, o.published_at
                """,
                (limit,),
            )
            rows = await cur.fetchall()
            await conn.commit()

        events = [
            OutboxEvent(
                id=row[0],
                aggregate_id=row[1],
                topic=row[2],
                payload=dict(row[3]) if isinstance(row[3], dict) else {},
                traceparent=row[4],
                created_at=row[5],
                published_at=row[6],
            )
            for row in rows
        ]
        events.sort(key=lambda ev: (ev.created_at, ev.id))
        return events

    async def mark_outbox_published(self, outbox_ids: Sequence[UUID]) -> None:
        """Mark the given outbox event IDs as published."""
        if not outbox_ids:
            return
        async with self._pool.connection() as conn:
            await conn.execute(
                """
                UPDATE outbox_events
                SET published_at = now()
                WHERE id = ANY(%s)
                  AND published_at IS NULL
                """,
                (list(outbox_ids),),
            )
            await conn.commit()

    async def get_incident_for_processing(self, incident_id: UUID) -> IncidentRecord | None:
        """Fetch an incident record by ID for worker triage processing."""
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT
                    id, idempotency_key, source, service_hint, title, body,
                    metadata, status, cluster_id, error_message, created_at, updated_at
                FROM incidents
                WHERE id = %s
                """,
                (incident_id,),
            )
            row = await cur.fetchone()
        return _row_to_incident(row) if row is not None else None

    async def set_incident_processing(
        self,
        incident_id: UUID,
        embedding: Sequence[float],
    ) -> bool:
        """Transition a PENDING/PROCESSING incident to PROCESSING and store its embedding."""
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                UPDATE incidents
                SET status = 'PROCESSING',
                    embedding = %s::vector,
                    updated_at = now()
                WHERE id = %s
                  AND status IN ('PENDING', 'PROCESSING')
                RETURNING id
                """,
                (_format_vector(embedding), incident_id),
            )
            row = await cur.fetchone()
            await conn.commit()
        return row is not None

    async def hybrid_rrf_search(
        self,
        query_text: str,
        query_embedding: Sequence[float],
        top_k: int = 5,
        rrf_k: int = 60,
    ) -> list[RetrievedKBChunk]:
        """Hybrid lexical (tsvector) + semantic (pgvector) Reciprocal Rank Fusion search."""
        sanitized = _sanitize_fts_query(query_text)
        vec_literal = _format_vector(query_embedding)

        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                WITH fts AS (
                    SELECT
                        c.id AS chunk_id,
                        ROW_NUMBER() OVER (
                            ORDER BY
                                ts_rank_cd(
                                    c.search_tsv,
                                    websearch_to_tsquery('english', %s)
                                ) DESC,
                                c.id ASC
                        ) AS r
                    FROM kb_chunks c
                    WHERE %s <> ''
                      AND c.search_tsv @@ websearch_to_tsquery('english', %s)
                    ORDER BY
                        ts_rank_cd(
                            c.search_tsv,
                            websearch_to_tsquery('english', %s)
                        ) DESC,
                        c.id ASC
                    LIMIT 20
                ),
                vec_top AS (
                    SELECT
                        c.id AS chunk_id,
                        c.embedding <=> %s::vector AS dist
                    FROM kb_chunks c
                    ORDER BY c.embedding <=> %s::vector ASC
                    LIMIT 20
                ),
                vec AS (
                    SELECT
                        chunk_id,
                        ROW_NUMBER() OVER (ORDER BY dist ASC, chunk_id ASC) AS r
                    FROM vec_top
                ),
                fused AS (
                    SELECT
                        COALESCE(fts.chunk_id, vec.chunk_id) AS chunk_id,
                        (
                            COALESCE(1.0 / (%s + fts.r), 0.0)
                            + COALESCE(1.0 / (%s + vec.r), 0.0)
                        )::double precision AS rrf_score
                    FROM fts
                    FULL OUTER JOIN vec ON fts.chunk_id = vec.chunk_id
                )
                SELECT
                    c.id,
                    c.document_id,
                    c.doc_slug,
                    d.doc_type,
                    d.service,
                    c.section_anchor,
                    c.heading,
                    c.content,
                    fused.rrf_score
                FROM fused
                JOIN kb_chunks c ON c.id = fused.chunk_id
                JOIN kb_documents d ON d.id = c.document_id
                ORDER BY fused.rrf_score DESC, c.id ASC
                LIMIT %s
                """,
                (
                    sanitized,
                    sanitized,
                    sanitized,
                    sanitized,
                    vec_literal,
                    vec_literal,
                    rrf_k,
                    rrf_k,
                    top_k,
                ),
            )
            rows = await cur.fetchall()

        return [
            RetrievedKBChunk(
                chunk_id=row[0],
                document_id=row[1],
                doc_slug=row[2],
                doc_type=cast(DocType, row[3]),
                service=row[4],
                section_anchor=row[5],
                heading=row[6],
                content=row[7],
                rrf_score=float(row[8]),
            )
            for row in rows
        ]

    async def find_candidate_clusters(
        self,
        embedding: Sequence[float],
        window_hours: int = 6,
        min_similarity: float = 0.82,
        limit: int = 3,
    ) -> list[CandidateCluster]:
        """Find active clusters within ``window_hours`` above ``min_similarity``."""
        vec_literal = _format_vector(embedding)

        async with self._pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT
                    id,
                    primary_service,
                    severity,
                    title,
                    incident_count,
                    (1.0 - (centroid_embedding <=> %s::vector))::double precision AS similarity,
                    last_seen_at
                FROM incident_clusters
                WHERE last_seen_at >= now() - make_interval(hours => %s)
                  AND (1.0 - (centroid_embedding <=> %s::vector)) >= %s
                ORDER BY similarity DESC, last_seen_at DESC, id DESC
                LIMIT %s
                """,
                (vec_literal, window_hours, vec_literal, min_similarity, limit),
            )
            rows = await cur.fetchall()

        return [
            CandidateCluster(
                cluster_id=row[0],
                primary_service=row[1],
                severity=cast(Severity, row[2]),
                title=row[3],
                incident_count=int(row[4]),
                similarity=float(row[5]),
                last_seen_at=row[6],
            )
            for row in rows
        ]

    async def commit_triage_verdict_and_cluster(
        self,
        incident_id: UUID,
        incident_title: str,
        embedding: Sequence[float],
        verdict: TriageVerdict,
        citations: Sequence[VerifiedCitation],
        final_status: IncidentStatus,
        window_hours: int = 6,
    ) -> tuple[UUID, bool]:
        """Atomically assign/create an incident cluster and persist verdict + citations."""
        similarity_threshold = 0.88 if verdict.primary_service == "unknown" else 0.82
        norm_embedding = _normalize_vector(embedding)
        vec_literal = _format_vector(norm_embedding)

        async with self._pool.connection() as conn:
            cur_inc = await conn.execute(
                """
                SELECT status, cluster_id
                FROM incidents
                WHERE id = %s
                FOR UPDATE
                """,
                (incident_id,),
            )
            inc_row = await cur_inc.fetchone()
            if inc_row is not None and inc_row[1] is not None:
                existing_cluster_id = cast(UUID, inc_row[1])
                cur_existing_verdict = await conn.execute(
                    "SELECT is_duplicate FROM triage_verdicts WHERE incident_id = %s",
                    (incident_id,),
                )
                existing_verdict_row = await cur_existing_verdict.fetchone()
                existing_is_duplicate = (
                    bool(existing_verdict_row[0]) if existing_verdict_row is not None else False
                )
                await conn.commit()
                return existing_cluster_id, existing_is_duplicate

            cur = await conn.execute(
                """
                SELECT
                    id,
                    severity,
                    incident_count,
                    centroid_embedding::text
                FROM incident_clusters
                WHERE primary_service = %s
                  AND last_seen_at >= now() - make_interval(hours => %s)
                  AND (1.0 - (centroid_embedding <=> %s::vector)) >= %s
                ORDER BY
                    (1.0 - (centroid_embedding <=> %s::vector)) DESC,
                    last_seen_at DESC,
                    id DESC
                LIMIT 1
                FOR UPDATE
                """,
                (
                    verdict.primary_service,
                    window_hours,
                    vec_literal,
                    similarity_threshold,
                    vec_literal,
                ),
            )
            match = await cur.fetchone()

            if match is not None:
                cluster_id = cast(UUID, match[0])
                existing_severity = cast(Severity, match[1])
                existing_count = int(match[2])
                existing_centroid = _parse_vector(str(match[3]))

                new_count = existing_count + 1
                if len(existing_centroid) == len(norm_embedding):
                    blended = [
                        (existing_centroid[idx] * existing_count + norm_embedding[idx]) / new_count
                        for idx in range(len(norm_embedding))
                    ]
                    new_centroid = _normalize_vector(blended)
                else:
                    new_centroid = norm_embedding

                escalated_severity: Severity = (
                    verdict.severity
                    if SEVERITY_RANK[verdict.severity] < SEVERITY_RANK[existing_severity]
                    else existing_severity
                )

                await conn.execute(
                    """
                    UPDATE incident_clusters
                    SET severity = %s,
                        centroid_embedding = %s::vector,
                        incident_count = %s,
                        last_seen_at = now()
                    WHERE id = %s
                    """,
                    (
                        escalated_severity,
                        _format_vector(new_centroid),
                        new_count,
                        cluster_id,
                    ),
                )
                is_duplicate = True
            else:
                cluster_id = new_uuid7()
                await conn.execute(
                    """
                    INSERT INTO incident_clusters (
                        id, primary_service, severity, title, centroid_embedding,
                        incident_count, first_seen_at, last_seen_at
                    )
                    VALUES (%s, %s, %s, %s, %s::vector, 1, now(), now())
                    """,
                    (
                        cluster_id,
                        verdict.primary_service,
                        verdict.severity,
                        incident_title,
                        vec_literal,
                    ),
                )
                is_duplicate = False

            await conn.execute(
                """
                INSERT INTO triage_verdicts (
                    incident_id, severity, category, primary_service, suspected_change,
                    blast_radius, is_duplicate, matched_postmortem_slug,
                    recommended_runbook_ref, summary, routing_tier, model_name,
                    prompt_tokens, completion_tokens, estimated_cost_usd, latency_ms,
                    guardrail_passed, guardrail_repairs, unverified_claims, created_at
                )
                VALUES (
                    %s, %s, %s, %s, %s,
                    %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s,
                    %s, %s, %s, %s
                )
                ON CONFLICT (incident_id) DO UPDATE SET
                    severity = EXCLUDED.severity,
                    category = EXCLUDED.category,
                    primary_service = EXCLUDED.primary_service,
                    suspected_change = EXCLUDED.suspected_change,
                    blast_radius = EXCLUDED.blast_radius,
                    is_duplicate = EXCLUDED.is_duplicate,
                    matched_postmortem_slug = EXCLUDED.matched_postmortem_slug,
                    recommended_runbook_ref = EXCLUDED.recommended_runbook_ref,
                    summary = EXCLUDED.summary,
                    routing_tier = EXCLUDED.routing_tier,
                    model_name = EXCLUDED.model_name,
                    prompt_tokens = EXCLUDED.prompt_tokens,
                    completion_tokens = EXCLUDED.completion_tokens,
                    estimated_cost_usd = EXCLUDED.estimated_cost_usd,
                    latency_ms = EXCLUDED.latency_ms,
                    guardrail_passed = EXCLUDED.guardrail_passed,
                    guardrail_repairs = EXCLUDED.guardrail_repairs,
                    unverified_claims = EXCLUDED.unverified_claims,
                    created_at = EXCLUDED.created_at
                """,
                (
                    incident_id,
                    verdict.severity,
                    verdict.category,
                    verdict.primary_service,
                    verdict.suspected_change,
                    verdict.blast_radius,
                    is_duplicate,
                    verdict.matched_postmortem_slug,
                    verdict.recommended_runbook_ref,
                    verdict.summary,
                    verdict.routing_tier,
                    verdict.model_name,
                    verdict.prompt_tokens,
                    verdict.completion_tokens,
                    verdict.estimated_cost_usd,
                    verdict.latency_ms,
                    verdict.guardrail_passed,
                    verdict.guardrail_repairs,
                    Jsonb(verdict.unverified_claims),
                    verdict.created_at,
                ),
            )

            await conn.execute(
                "DELETE FROM incident_citations WHERE incident_id = %s",
                (incident_id,),
            )

            for citation in citations:
                await conn.execute(
                    """
                    INSERT INTO incident_citations (
                        incident_id, field_name, source_kind, source_ref,
                        verbatim_quote, char_start, char_end
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        incident_id,
                        citation.field_name,
                        citation.source_kind,
                        citation.source_ref,
                        citation.verbatim_quote,
                        citation.char_start,
                        citation.char_end,
                    ),
                )

            await conn.execute(
                """
                UPDATE incidents
                SET status = %s,
                    cluster_id = %s,
                    error_message = NULL,
                    updated_at = now()
                WHERE id = %s
                """,
                (final_status, cluster_id, incident_id),
            )

            await conn.commit()
            return cluster_id, is_duplicate

    async def mark_incident_failed(self, incident_id: UUID, error_message: str) -> None:
        """Mark an incident as FAILED with the recorded error message."""
        async with self._pool.connection() as conn:
            await conn.execute(
                """
                UPDATE incidents
                SET status = 'FAILED',
                    error_message = %s,
                    updated_at = now()
                WHERE id = %s
                """,
                (error_message, incident_id),
            )
            await conn.commit()

    async def get_incident_detail(self, incident_id: UUID) -> IncidentDetailResponse | None:
        """Fetch an incident with its optional triage verdict and verified citations."""
        async with self._pool.connection() as conn:
            cur_inc = await conn.execute(
                """
                SELECT
                    id, idempotency_key, source, service_hint, title, body,
                    metadata, status, cluster_id, error_message, created_at, updated_at
                FROM incidents
                WHERE id = %s
                """,
                (incident_id,),
            )
            inc_row = await cur_inc.fetchone()
            if inc_row is None:
                return None

            cur_verdict = await conn.execute(
                """
                SELECT
                    incident_id, severity, category, primary_service, suspected_change,
                    blast_radius, is_duplicate, matched_postmortem_slug,
                    recommended_runbook_ref, summary, routing_tier, model_name,
                    prompt_tokens, completion_tokens, estimated_cost_usd, latency_ms,
                    guardrail_passed, guardrail_repairs, unverified_claims, created_at
                FROM triage_verdicts
                WHERE incident_id = %s
                """,
                (incident_id,),
            )
            verdict_row = await cur_verdict.fetchone()

            cur_cit = await conn.execute(
                """
                SELECT
                    id, field_name, source_kind, source_ref, verbatim_quote, char_start, char_end
                FROM incident_citations
                WHERE incident_id = %s
                ORDER BY id ASC
                """,
                (incident_id,),
            )
            cit_rows = await cur_cit.fetchall()

        citations = [
            VerifiedCitation(
                id=int(r[0]),
                field_name=r[1],
                source_kind=cast(SourceKind, r[2]),
                source_ref=r[3],
                verbatim_quote=r[4],
                char_start=int(r[5]),
                char_end=int(r[6]),
            )
            for r in cit_rows
        ]
        return IncidentDetailResponse(
            incident=_row_to_incident(inc_row),
            triage_verdict=_row_to_verdict(verdict_row) if verdict_row is not None else None,
            citations=citations,
        )

    async def list_incidents_keyset(
        self,
        limit: int = 25,
        cursor: str | None = None,
        status: IncidentStatus | None = None,
        service: str | None = None,
    ) -> PaginatedIncidentsResponse:
        """List incidents in descending (created_at, id) keyset order."""
        clauses: list[str] = []
        params: list[Any] = []

        if status is not None:
            clauses.append("i.status = %s")
            params.append(status)
        if service is not None:
            clauses.append("(i.service_hint = %s OR v.primary_service = %s)")
            params.extend([service, service])
        if cursor is not None:
            cursor_ts, cursor_id = decode_cursor(cursor)
            clauses.append("(i.created_at, i.id) < (%s, %s)")
            params.extend([cursor_ts, cursor_id])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit + 1)

        query = f"""
            SELECT
                i.id, i.idempotency_key, i.source, i.service_hint, i.title, i.body,
                i.metadata, i.status, i.cluster_id, i.error_message, i.created_at, i.updated_at
            FROM incidents i
            LEFT JOIN triage_verdicts v ON v.incident_id = i.id
            {where_sql}
            ORDER BY i.created_at DESC, i.id DESC
            LIMIT %s
        """

        async with self._pool.connection() as conn:
            cur = await conn.execute(query, params)
            rows = await cur.fetchall()

        has_more = len(rows) > limit
        page_rows = rows[:limit]
        items = [_row_to_incident(r) for r in page_rows]
        next_cursor = (
            encode_cursor(items[-1].created_at, items[-1].id) if has_more and items else None
        )
        return PaginatedIncidentsResponse(items=items, next_cursor=next_cursor)

    async def list_clusters_keyset(
        self,
        limit: int = 25,
        cursor: str | None = None,
    ) -> PaginatedClustersResponse:
        """List incident clusters in descending (last_seen_at, id) keyset order."""
        clauses: list[str] = []
        params: list[Any] = []

        if cursor is not None:
            cursor_ts, cursor_id = decode_cursor(cursor)
            clauses.append("(last_seen_at, id) < (%s, %s)")
            params.extend([cursor_ts, cursor_id])

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit + 1)

        query = f"""
            SELECT
                id, primary_service, severity, title, incident_count, first_seen_at, last_seen_at
            FROM incident_clusters
            {where_sql}
            ORDER BY last_seen_at DESC, id DESC
            LIMIT %s
        """

        async with self._pool.connection() as conn:
            cur = await conn.execute(query, params)
            rows = await cur.fetchall()

        has_more = len(rows) > limit
        page_rows = rows[:limit]
        items = [
            ClusterSummary(
                id=r[0],
                primary_service=r[1],
                severity=cast(Severity, r[2]),
                title=r[3],
                incident_count=int(r[4]),
                first_seen_at=r[5],
                last_seen_at=r[6],
            )
            for r in page_rows
        ]
        next_cursor = (
            encode_cursor(items[-1].last_seen_at, items[-1].id) if has_more and items else None
        )
        return PaginatedClustersResponse(items=items, next_cursor=next_cursor)
