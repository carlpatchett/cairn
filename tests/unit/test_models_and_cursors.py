from datetime import UTC, datetime, timedelta, timezone
from uuid import UUID

import pytest
from pydantic import ValidationError

from cairn.config import Settings
from cairn.ids import InvalidCursorError, decode_cursor, encode_cursor, new_uuid7
from cairn.models import (
    SEVERITY_RANK,
    CandidateCluster,
    ClusterSummary,
    EvidenceDraft,
    IncidentAcceptedResponse,
    IncidentCreateRequest,
    IncidentDetailResponse,
    IncidentRecord,
    KBDocumentUpsertRequest,
    KBDocumentUpsertResponse,
    OutboxEvent,
    PaginatedClustersResponse,
    PaginatedIncidentsResponse,
    ProblemDetails,
    RetrievedKBChunk,
    TriageDraft,
    TriageVerdict,
    VerifiedCitation,
)


def test_uuid7_monotonic_and_version_7() -> None:
    u1, u2 = new_uuid7(), new_uuid7()
    assert u1.version == 7 and u2.version == 7
    assert u1 != u2
    # RFC 9562 variant bits (10xx)
    assert u1.variant == "specified in RFC 4122"
    assert u2.variant == "specified in RFC 4122"
    # Monotonic ordering across rapid consecutive calls
    batch = [new_uuid7() for _ in range(100)]
    assert batch == sorted(batch)
    assert len(set(batch)) == 100


def test_cursor_roundtrip_and_invalid_cursors_raise() -> None:
    ts = datetime(2026, 12, 27, 15, 0, 0, tzinfo=UTC)
    rid = new_uuid7()
    token = encode_cursor(ts, rid)
    assert decode_cursor(token) == (ts, rid)
    for bad in ["", "not-base64!!!", "e30", "aW52YWxpZA==", "eyJ0cyI6Im5vdC1hLWRhdGUifQ"]:
        with pytest.raises(InvalidCursorError):
            decode_cursor(bad)


def test_cursor_normalizes_timezone_to_utc() -> None:
    plus_two = timezone(timedelta(hours=2))
    ts_local = datetime(2026, 12, 27, 17, 0, 0, tzinfo=plus_two)
    rid = new_uuid7()
    token = encode_cursor(ts_local, rid)
    decoded_ts, decoded_id = decode_cursor(token)
    assert decoded_ts == datetime(2026, 12, 27, 15, 0, 0, tzinfo=UTC)
    assert decoded_ts.tzinfo == UTC
    assert decoded_id == rid


def test_severity_rank_and_problem_details_defaults() -> None:
    assert SEVERITY_RANK["SEV-1"] < SEVERITY_RANK["SEV-2"]
    assert SEVERITY_RANK["SEV-2"] < SEVERITY_RANK["SEV-3"]
    assert SEVERITY_RANK["SEV-3"] < SEVERITY_RANK["SEV-4"]
    p = ProblemDetails(title="Bad Request", status=400, detail="Invalid cursor")
    assert p.type == "about:blank" and p.status == 400
    assert Settings().embed_dim == 256


def test_settings_defaults_and_env_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    defaults = Settings()
    assert defaults.database_url == "postgresql://cairn:cairn@127.0.0.1:5439/cairn"
    assert defaults.nats_url == "nats://127.0.0.1:4229"
    assert defaults.embed_dim == 256
    assert defaults.relay_probe_port == 8081
    assert defaults.worker_probe_port == 8082

    monkeypatch.setenv("CAIRN_API_PORT", "9090")
    monkeypatch.setenv("CAIRN_LLM_PROVIDER", "openai")
    monkeypatch.setenv("CAIRN_API_TOKEN", "secret-token")
    overridden = Settings()
    assert overridden.api_port == 9090
    assert overridden.llm_provider == "openai"
    assert overridden.api_token == "secret-token"

    monkeypatch.setenv("CAIRN_API_PORT", "tcp://10.96.242.139:8080")
    assert Settings().api_port == 8000


def test_domain_and_api_models_validate_and_reject_invalid_literals() -> None:
    now = datetime(2026, 12, 27, 15, 0, 0, tzinfo=UTC)
    inc_id = new_uuid7()
    cluster_id = new_uuid7()
    doc_id = new_uuid7()
    chunk_id = new_uuid7()
    outbox_id = new_uuid7()

    ev = EvidenceDraft(
        field_name="severity",
        source_kind="incident_body",
        source_ref="incident_body",
        verbatim_quote="502 Bad Gateway on checkout-api",
    )
    draft = TriageDraft(
        severity="SEV-1",
        category="availability",
        primary_service="checkout-api",
        suspected_change="deploy-2026.12.27",
        blast_radius="all checkout requests",
        is_duplicate=False,
        matched_postmortem_slug=None,
        recommended_runbook_ref="checkout-api-runbook#rollback",
        summary="Checkout API returning 502s after deploy.",
        evidence=[ev],
    )
    assert draft.severity == "SEV-1"

    citation = VerifiedCitation(
        field_name="severity",
        source_kind="incident_body",
        source_ref="incident_body",
        verbatim_quote="502 Bad Gateway on checkout-api",
        char_start=0,
        char_end=31,
    )
    verdict = TriageVerdict(
        incident_id=inc_id,
        severity="SEV-1",
        category="availability",
        primary_service="checkout-api",
        suspected_change="deploy-2026.12.27",
        blast_radius="all checkout requests",
        is_duplicate=False,
        matched_postmortem_slug=None,
        recommended_runbook_ref="checkout-api-runbook#rollback",
        summary="Checkout API returning 502s after deploy.",
        routing_tier="tier2_llm",
        model_name="offline-replay",
        prompt_tokens=100,
        completion_tokens=50,
        estimated_cost_usd=0.0,
        latency_ms=12.5,
        guardrail_passed=True,
        guardrail_repairs=0,
        unverified_claims=[],
        created_at=now,
    )
    record = IncidentRecord(
        id=inc_id,
        idempotency_key="idem-1",
        source="alertmanager",
        service_hint="checkout-api",
        title="502 Bad Gateway on checkout-api",
        body="Error rate spiked to 40% after deploy-2026.12.27.",
        metadata={"region": "us-east-1"},
        status="TRIAGED",
        cluster_id=cluster_id,
        error_message=None,
        created_at=now,
        updated_at=now,
    )
    outbox = OutboxEvent(
        id=outbox_id,
        aggregate_id=inc_id,
        topic="incidents.triage",
        payload={"incident_id": str(inc_id)},
        traceparent="00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        created_at=now,
        published_at=None,
    )
    chunk = RetrievedKBChunk(
        chunk_id=chunk_id,
        document_id=doc_id,
        doc_slug="checkout-api-runbook",
        doc_type="runbook",
        service="checkout-api",
        section_anchor="rollback",
        heading="Rollback",
        content="Run kubectl rollout undo deployment/checkout-api.",
        rrf_score=0.032,
    )
    candidate = CandidateCluster(
        cluster_id=cluster_id,
        primary_service="checkout-api",
        severity="SEV-1",
        title="Checkout 502 spike",
        incident_count=2,
        similarity=0.91,
        last_seen_at=now,
    )
    req = IncidentCreateRequest(
        source="alertmanager",
        service_hint="checkout-api",
        title="502 Bad Gateway on checkout-api",
        body="Error rate spiked to 40%.",
    )
    accepted = IncidentAcceptedResponse(
        id=inc_id,
        status="PENDING",
        location=f"/v1/incidents/{inc_id}",
        created_at=now,
    )
    detail = IncidentDetailResponse(
        incident=record,
        triage_verdict=verdict,
        citations=[citation],
    )
    page_inc = PaginatedIncidentsResponse(items=[record], next_cursor=None)
    summary = ClusterSummary(
        id=cluster_id,
        primary_service="checkout-api",
        severity="SEV-1",
        title="Checkout 502 spike",
        incident_count=2,
        first_seen_at=now,
        last_seen_at=now,
    )
    page_clusters = PaginatedClustersResponse(items=[summary], next_cursor=None)
    kb_req = KBDocumentUpsertRequest(
        slug="checkout-api-runbook",
        doc_type="runbook",
        service="checkout-api",
        title="Checkout API Runbook",
        raw_markdown="# Checkout API Runbook\n## Rollback\nUndo rollout.",
    )
    kb_resp = KBDocumentUpsertResponse(
        id=doc_id,
        slug=kb_req.slug,
        doc_type=kb_req.doc_type,
        chunks_indexed=2,
    )

    assert isinstance(outbox.aggregate_id, UUID)
    assert chunk.ref == "checkout-api-runbook#rollback"
    assert candidate.similarity == 0.91
    assert req.metadata == {}
    assert accepted.status == "PENDING"
    assert detail.triage_verdict is not None
    assert len(page_inc.items) == 1
    assert len(page_clusters.items) == 1
    assert kb_resp.chunks_indexed == 2

    with pytest.raises(ValidationError):
        TriageDraft(
            severity="SEV-99",  # type: ignore[arg-type]
            category="availability",
            primary_service="checkout-api",
            blast_radius="all",
            is_duplicate=False,
            summary="bad severity",
        )
