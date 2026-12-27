"""PostgreSQL 16 (pgvector + tsvector) repository integration tests."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import pytest
from psycopg_pool import AsyncConnectionPool

from cairn.embeddings import OfflineDeterministicEmbedder
from cairn.kb_chunker import chunk_markdown
from cairn.models import (
    IncidentCreateRequest,
    TriageVerdict,
    VerifiedCitation,
)
from cairn.store.repository import CairnRepository


def _unit_vec(index: int, dim: int = 256) -> list[float]:
    vec = [0.0] * dim
    vec[index] = 1.0
    return vec


def _make_verdict(
    incident_id: UUID,
    *,
    severity: str = "SEV-3",
    primary_service: str = "checkout-api",
    is_duplicate: bool = False,
) -> TriageVerdict:
    return TriageVerdict(
        incident_id=incident_id,
        severity=severity,  # type: ignore[arg-type]
        category="latency_spike",
        primary_service=primary_service,
        suspected_change="deploy-2026-12-27",
        blast_radius="checkout requests in us-east-1",
        is_duplicate=is_duplicate,
        matched_postmortem_slug=None,
        recommended_runbook_ref="checkout-db-pool#mitigation",
        summary="Connection pool exhaustion causing elevated 503 responses.",
        routing_tier="tier2_llm",
        model_name="offline-replay",
        prompt_tokens=120,
        completion_tokens=45,
        estimated_cost_usd=0.0,
        latency_ms=12.5,
        guardrail_passed=True,
        guardrail_repairs=0,
        unverified_claims=[],
        created_at=datetime.now(UTC),
    )


@pytest.mark.asyncio
async def test_ingest_idempotency_key_creates_single_incident_and_single_outbox(
    repo: CairnRepository,
    pg_pool: AsyncConnectionPool[Any],
) -> None:
    """Two calls with the same idempotency_key return (inc, True) then (inc, False)
    and leave exactly one outbox_events row.
    """
    req = IncidentCreateRequest(
        source="alertmanager",
        service_hint="checkout-api",
        title="checkout-api 503 spike",
        body="PoolTimeoutError after deploy-2026-12-27 in us-east-1",
        metadata={"env": "prod"},
    )
    traceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

    first_inc, created_first = await repo.ingest_incident_with_outbox(
        req=req,
        idempotency_key="idem-checkout-001",
        traceparent=traceparent,
    )
    second_inc, created_second = await repo.ingest_incident_with_outbox(
        req=req,
        idempotency_key="idem-checkout-001",
        traceparent=traceparent,
    )

    assert created_first is True
    assert created_second is False
    assert second_inc.id == first_inc.id
    assert first_inc.status == "PENDING"

    async with pg_pool.connection() as conn:
        cur = await conn.execute("SELECT COUNT(*) FROM incidents")
        inc_row = await cur.fetchone()
        assert inc_row is not None and inc_row[0] == 1

        cur2 = await conn.execute("SELECT COUNT(*) FROM outbox_events")
        outbox_row = await cur2.fetchone()
        assert outbox_row is not None and outbox_row[0] == 1

    batch = await repo.claim_unpublished_outbox_batch(limit=10)
    assert len(batch) == 1
    assert batch[0].aggregate_id == first_inc.id
    assert batch[0].traceparent == traceparent
    await repo.mark_outbox_published([batch[0].id])
    assert await repo.claim_unpublished_outbox_batch(limit=10) == []


@pytest.mark.asyncio
async def test_hybrid_rrf_search_handles_punctuation_stacktrace_with_zero_fts_hits(
    repo: CairnRepository,
) -> None:
    """Raw punctuation-heavy traceback with zero lexical matches still returns
    ranked vector hits via FULL OUTER JOIN without crashing websearch_to_tsquery.
    """
    embedder = OfflineDeterministicEmbedder(dim=256)
    runbook_md = (
        "# Checkout DB Pool Runbook\n\n"
        "## Mitigation\n"
        "Restart stuck worker pods and raise max_connections when pool saturates.\n\n"
        "## Rollback\n"
        "Revert the latest release tag via ArgoCD.\n"
    )
    drafts = chunk_markdown("checkout-db-pool", runbook_md)
    embeddings = await embedder.embed([f"{d.heading}\n{d.content}" for d in drafts])
    await repo.upsert_kb_document(
        slug="checkout-db-pool",
        doc_type="runbook",
        service="checkout-api",
        title="Checkout DB Pool Runbook",
        raw_markdown=runbook_md,
        chunks=list(zip(drafts, embeddings, strict=True)),
    )

    # Punctuation-heavy stacktrace with tokens that do not exist in the KB text
    raw_traceback = (
        'Traceback (most recent call last): "<<<!!!???&&&|||$$$>>>" '
        "zxqv_998877::foo->bar[0xDEADBEEF] != () {} ;;;"
    )
    query_vec = embeddings[0]
    results = await repo.hybrid_rrf_search(
        query_text=raw_traceback,
        query_embedding=query_vec,
        top_k=5,
        rrf_k=60,
    )

    assert len(results) >= 1
    assert results[0].doc_slug == "checkout-db-pool"
    assert results[0].rrf_score > 0.0
    assert results[0].ref == f"{results[0].doc_slug}#{results[0].section_anchor}"


@pytest.mark.asyncio
async def test_commit_verdict_clusters_only_on_service_and_similarity_and_escalates_severity(
    repo: CairnRepository,
) -> None:
    """Same service + cosine >= 0.82 merges & escalates SEV-3 -> SEV-1;
    same service + orthogonal embedding creates a separate cluster.
    """
    vec_a = _unit_vec(0)
    vec_b = _unit_vec(1)

    req1 = IncidentCreateRequest(
        source="alertmanager",
        service_hint="checkout-api",
        title="checkout-api latency spike",
        body="PoolTimeoutError in checkout-api",
    )
    inc1, _ = await repo.ingest_incident_with_outbox(req1, None, None)
    assert await repo.set_incident_processing(inc1.id, vec_a) is True

    citation1 = VerifiedCitation(
        field_name="summary",
        source_kind="incident_body",
        source_ref=str(inc1.id),
        verbatim_quote="PoolTimeoutError",
        char_start=0,
        char_end=16,
    )
    cluster_id_1, is_dup_1 = await repo.commit_triage_verdict_and_cluster(
        incident_id=inc1.id,
        incident_title=inc1.title,
        embedding=vec_a,
        verdict=_make_verdict(inc1.id, severity="SEV-3", primary_service="checkout-api"),
        citations=[citation1],
        final_status="TRIAGED",
    )
    assert is_dup_1 is False

    candidates = await repo.find_candidate_clusters(vec_a, window_hours=6, min_similarity=0.82)
    assert len(candidates) == 1
    assert candidates[0].cluster_id == cluster_id_1

    # Second incident: same service, identical vector (cosine = 1.0 >= 0.82), SEV-1 escalation
    req2 = IncidentCreateRequest(
        source="slack",
        service_hint="checkout-api",
        title="checkout-api hard outage",
        body="PoolTimeoutError across all checkout pods",
    )
    inc2, _ = await repo.ingest_incident_with_outbox(req2, None, None)
    await repo.set_incident_processing(inc2.id, vec_a)
    cluster_id_2, is_dup_2 = await repo.commit_triage_verdict_and_cluster(
        incident_id=inc2.id,
        incident_title=inc2.title,
        embedding=vec_a,
        verdict=_make_verdict(inc2.id, severity="SEV-1", primary_service="checkout-api"),
        citations=[],
        final_status="TRIAGED",
    )
    assert is_dup_2 is True
    assert cluster_id_2 == cluster_id_1

    # Third incident: same service, orthogonal vector (cosine = 0.0 < 0.82) -> new cluster
    req3 = IncidentCreateRequest(
        source="api",
        service_hint="checkout-api",
        title="checkout-api TLS certificate warning",
        body="Certificate expires in 14 days",
    )
    inc3, _ = await repo.ingest_incident_with_outbox(req3, None, None)
    await repo.set_incident_processing(inc3.id, vec_b)
    cluster_id_3, is_dup_3 = await repo.commit_triage_verdict_and_cluster(
        incident_id=inc3.id,
        incident_title=inc3.title,
        embedding=vec_b,
        verdict=_make_verdict(inc3.id, severity="SEV-4", primary_service="checkout-api"),
        citations=[],
        final_status="TRIAGED",
    )
    assert is_dup_3 is False
    assert cluster_id_3 != cluster_id_1

    clusters_page = await repo.list_clusters_keyset(limit=10)
    by_id = {c.id: c for c in clusters_page.items}
    assert by_id[cluster_id_1].incident_count == 2
    assert by_id[cluster_id_1].severity == "SEV-1"
    assert by_id[cluster_id_3].incident_count == 1
    assert by_id[cluster_id_3].severity == "SEV-4"

    detail = await repo.get_incident_detail(inc1.id)
    assert detail is not None
    assert detail.incident.cluster_id == cluster_id_1
    assert detail.triage_verdict is not None
    assert len(detail.citations) == 1
    assert detail.citations[0].verbatim_quote == "PoolTimeoutError"


@pytest.mark.asyncio
async def test_keyset_pagination_incidents_and_clusters(
    repo: CairnRepository,
) -> None:
    """Descending (created_at, id) keyset pagination returns every item once
    with no duplicates or gaps across pages.
    """
    created_ids: list[UUID] = []
    cluster_ids: list[UUID] = []
    for i in range(5):
        req = IncidentCreateRequest(
            source="api",
            service_hint="payments-webhook",
            title=f"Incident {i}",
            body=f"Details for incident {i}",
        )
        inc, created = await repo.ingest_incident_with_outbox(req, None, None)
        assert created is True
        created_ids.append(inc.id)

        vec = _unit_vec(i + 10)
        await repo.set_incident_processing(inc.id, vec)
        cid, _ = await repo.commit_triage_verdict_and_cluster(
            incident_id=inc.id,
            incident_title=inc.title,
            embedding=vec,
            verdict=_make_verdict(inc.id, severity="SEV-3", primary_service="payments-webhook"),
            citations=[],
            final_status="TRIAGED",
        )
        cluster_ids.append(cid)

    # Paginate incidents 2 at a time
    seen_incidents: list[UUID] = []
    cursor: str | None = None
    pages = 0
    while True:
        page = await repo.list_incidents_keyset(limit=2, cursor=cursor)
        pages += 1
        seen_incidents.extend(item.id for item in page.items)
        if page.next_cursor is None:
            break
        cursor = page.next_cursor

    assert pages == 3
    assert len(seen_incidents) == 5
    assert len(set(seen_incidents)) == 5
    assert set(seen_incidents) == set(created_ids)

    # Paginate clusters 2 at a time
    seen_clusters: list[UUID] = []
    c_cursor: str | None = None
    c_pages = 0
    while True:
        c_page = await repo.list_clusters_keyset(limit=2, cursor=c_cursor)
        c_pages += 1
        seen_clusters.extend(item.id for item in c_page.items)
        if c_page.next_cursor is None:
            break
        c_cursor = c_page.next_cursor

    assert c_pages == 3
    assert len(seen_clusters) == 5
    assert len(set(seen_clusters)) == 5
    assert set(seen_clusters) == set(cluster_ids)


@pytest.mark.asyncio
async def test_isolated_schema_migration_and_helper_methods(
    repo: CairnRepository,
    pg_pool: AsyncConnectionPool[Any],
) -> None:
    """Verify isolated schema migration (e.g. cairn_eval), ping, mark_failed, and filters."""
    assert await repo.ping() is True

    await repo.apply_migrations(schema="cairn_eval_test")
    try:
        async with pg_pool.connection() as conn:
            cur = await conn.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = 'cairn_eval_test'
                """
            )
            row = await cur.fetchone()
            assert row is not None and row[0] == 7
    finally:
        async with pg_pool.connection() as conn:
            await conn.execute("DROP SCHEMA IF EXISTS cairn_eval_test CASCADE")
            await conn.commit()

    req = IncidentCreateRequest(
        source="api",
        service_hint="search-indexer",
        title="Indexer OOM",
        body="Container killed with exit code 137",
    )
    inc, _ = await repo.ingest_incident_with_outbox(req, None, None)
    fetched = await repo.get_incident_for_processing(inc.id)
    assert fetched is not None and fetched.id == inc.id

    await repo.mark_incident_failed(inc.id, "upstream timeout")
    detail = await repo.get_incident_detail(inc.id)
    assert detail is not None
    assert detail.incident.status == "FAILED"
    assert detail.incident.error_message == "upstream timeout"

    filtered = await repo.list_incidents_keyset(status="FAILED", service="search-indexer")
    assert [item.id for item in filtered.items] == [inc.id]


@pytest.mark.asyncio
async def test_hybrid_rrf_search_fuses_fts_and_vector_despite_noise_tokens(
    repo: CairnRepository,
) -> None:
    """Query with matching KB terms plus extra noise/boolean tokens produces a fused
    FTS + vector RRF score strictly greater than a vector-only rank-1 score.
    """
    embedder = OfflineDeterministicEmbedder(dim=256)
    runbook_md = (
        "# Checkout DB Pool Runbook\n\n"
        "## Mitigation\n"
        "Restart stuck worker pods and raise max_connections when pool saturates.\n"
    )
    drafts = chunk_markdown("checkout-db-pool", runbook_md)
    embeddings = await embedder.embed([f"{d.heading}\n{d.content}" for d in drafts])
    await repo.upsert_kb_document(
        slug="checkout-db-pool",
        doc_type="runbook",
        service="checkout-api",
        title="Checkout DB Pool Runbook",
        raw_markdown=runbook_md,
        chunks=list(zip(drafts, embeddings, strict=True)),
    )

    noisy_query = (
        "2026-12-27T16:40:00Z deploy-998877 AND NOT OR "
        "max_connections pool saturates zxqv_unseen_token"
    )
    rrf_k = 60
    results = await repo.hybrid_rrf_search(
        query_text=noisy_query,
        query_embedding=embeddings[0],
        top_k=5,
        rrf_k=rrf_k,
    )

    assert len(results) >= 1
    assert results[0].doc_slug == "checkout-db-pool"
    assert results[0].rrf_score > 1.0 / (rrf_k + 1)


@pytest.mark.asyncio
async def test_commit_triage_verdict_and_cluster_is_idempotent_on_redelivery(
    repo: CairnRepository,
) -> None:
    """Calling commit_triage_verdict_and_cluster twice for the same incident_id
    does not inflate incident_count or flip is_duplicate.
    """
    vec = _unit_vec(7)
    req = IncidentCreateRequest(
        source="alertmanager",
        service_hint="checkout-api",
        title="checkout-api redelivery test",
        body="PoolTimeoutError during worker redelivery",
    )
    inc, _ = await repo.ingest_incident_with_outbox(req, None, None)
    await repo.set_incident_processing(inc.id, vec)

    verdict = _make_verdict(inc.id, severity="SEV-2", primary_service="checkout-api")
    cluster_id_1, is_dup_1 = await repo.commit_triage_verdict_and_cluster(
        incident_id=inc.id,
        incident_title=inc.title,
        embedding=vec,
        verdict=verdict,
        citations=[],
        final_status="TRIAGED",
    )
    cluster_id_2, is_dup_2 = await repo.commit_triage_verdict_and_cluster(
        incident_id=inc.id,
        incident_title=inc.title,
        embedding=vec,
        verdict=verdict,
        citations=[],
        final_status="TRIAGED",
    )

    assert cluster_id_1 == cluster_id_2
    assert is_dup_1 is False
    assert is_dup_2 is False

    clusters = await repo.list_clusters_keyset(limit=10)
    matched = [c for c in clusters.items if c.id == cluster_id_1]
    assert len(matched) == 1
    assert matched[0].incident_count == 1


@pytest.mark.asyncio
async def test_outbox_claim_leases_rows_across_commit(
    repo: CairnRepository,
) -> None:
    """A second immediate claim_unpublished_outbox_batch returns [] while rows are leased."""
    req = IncidentCreateRequest(
        source="api",
        service_hint="auth-token-service",
        title="Token signing latency",
        body="KMS request timeout on auth-token-service",
    )
    inc, created = await repo.ingest_incident_with_outbox(req, None, None)
    assert created is True

    first_claim = await repo.claim_unpublished_outbox_batch(limit=10)
    assert len(first_claim) == 1
    assert first_claim[0].aggregate_id == inc.id

    second_claim = await repo.claim_unpublished_outbox_batch(limit=10)
    assert second_claim == []

    await repo.mark_outbox_published([first_claim[0].id])
    assert await repo.claim_unpublished_outbox_batch(limit=10) == []


