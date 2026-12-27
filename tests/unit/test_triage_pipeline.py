"""Unit tests for TriagePipeline orchestration, repair retry, and quarantine."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest

from cairn.embeddings import OfflineDeterministicEmbedder
from cairn.llm.providers import LLMCompletion, RuleBackedReplayLLMProvider
from cairn.models import (
    CandidateCluster,
    EvidenceDraft,
    IncidentDetailResponse,
    IncidentRecord,
    IncidentStatus,
    RetrievedKBChunk,
    TriageDraft,
    TriageVerdict,
    VerifiedCitation,
)
from cairn.triage.pipeline import TriagePipeline


class _FakeRepo:
    """In-memory stub implementing the CairnRepository methods used by TriagePipeline."""

    def __init__(
        self,
        incident: IncidentRecord,
        chunks: list[RetrievedKBChunk],
        candidates: list[CandidateCluster] | None = None,
        duplicate_result: bool = False,
        set_processing_result: bool = True,
        existing_verdict: TriageVerdict | None = None,
    ) -> None:
        self.incident = incident
        self.chunks = chunks
        self.candidates = candidates or []
        self.duplicate_result = duplicate_result
        self.set_processing_result = set_processing_result
        self.existing_verdict = existing_verdict
        self.processing_called = False
        self.retrieval_called = False
        self.committed_verdict: TriageVerdict | None = None
        self.committed_citations: list[VerifiedCitation] = []
        self.committed_status: IncidentStatus | None = None
        self.cluster_id = uuid4()

    async def get_incident_for_processing(self, incident_id: UUID) -> IncidentRecord | None:
        if incident_id == self.incident.id:
            return self.incident
        return None

    async def get_incident_detail(self, incident_id: UUID) -> IncidentDetailResponse | None:
        if incident_id != self.incident.id:
            return None
        return IncidentDetailResponse(
            incident=self.incident,
            triage_verdict=self.existing_verdict,
            citations=[],
        )

    async def set_incident_processing(
        self,
        incident_id: UUID,
        embedding: Sequence[float],
    ) -> bool:
        assert incident_id == self.incident.id
        assert len(embedding) > 0
        self.processing_called = True
        return self.set_processing_result

    async def hybrid_rrf_search(
        self,
        query_text: str,
        query_embedding: Sequence[float],
        top_k: int = 5,
        rrf_k: int = 60,
    ) -> list[RetrievedKBChunk]:
        self.retrieval_called = True
        return list(self.chunks[:top_k])

    async def find_candidate_clusters(
        self,
        embedding: Sequence[float],
        window_hours: int = 6,
        min_similarity: float = 0.82,
        limit: int = 3,
    ) -> list[CandidateCluster]:
        return list(self.candidates[:limit])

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
        self.committed_verdict = verdict
        self.committed_citations = list(citations)
        self.committed_status = final_status
        return self.cluster_id, self.duplicate_result


class _RecordingLLM:
    """Stub LLMProvider returning scripted drafts and recording call arguments."""

    def __init__(self, drafts: list[TriageDraft]) -> None:
        self._drafts = drafts
        self.calls: list[Sequence[str] | None] = []

    async def extract_triage(
        self,
        incident_title: str,
        incident_body: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
        candidate_clusters: Sequence[CandidateCluster],
        repair_errors: Sequence[str] | None = None,
    ) -> LLMCompletion:
        idx = min(len(self.calls), len(self._drafts) - 1)
        self.calls.append(repair_errors)
        return LLMCompletion(
            draft=self._drafts[idx],
            model_name="test-llm-v1",
            prompt_tokens=100,
            completion_tokens=40,
            estimated_cost_usd=0.0005,
        )


def _make_incident(
    *,
    title: str = "SEV-2 auth-token-service 500 spike",
    body: str = "JWKS signing key rotation caused 500 errors on /oauth/token.",
    service_hint: str | None = "auth-token-service",
    metadata: dict[str, Any] | None = None,
) -> IncidentRecord:
    now = datetime.now(UTC)
    return IncidentRecord(
        id=uuid4(),
        source="alertmanager",
        service_hint=service_hint,
        title=title,
        body=body,
        metadata=metadata or {},
        status="PENDING",
        created_at=now,
        updated_at=now,
    )


def _make_chunk() -> RetrievedKBChunk:
    return RetrievedKBChunk(
        chunk_id=uuid4(),
        document_id=uuid4(),
        doc_slug="auth-token-runbook",
        doc_type="runbook",
        service="auth-token-service",
        section_anchor="jwks-rotation",
        heading="JWKS Rotation",
        content="Reload JWKS cache and verify active signing key IDs.",
        rrf_score=0.031,
    )


@pytest.mark.asyncio
async def test_pipeline_repairs_once_on_hallucination_and_quarantines_if_still_invalid() -> None:
    incident = _make_incident()
    chunk = _make_chunk()
    repo = _FakeRepo(incident=incident, chunks=[chunk])

    hallucinated_draft = TriageDraft(
        severity="SEV-2",
        category="authentication",
        primary_service="auth-token-service",
        suspected_change="release v99.99.99-fake",
        blast_radius="all token issuance",
        is_duplicate=False,
        matched_postmortem_slug="pm-fabricated",
        recommended_runbook_ref="auth-token-runbook#nonexistent",
        summary="Token issuance failing after fabricated release.",
        evidence=[
            EvidenceDraft(
                field_name="severity",
                source_kind="incident_body",
                source_ref="incident_body",
                verbatim_quote="totally fabricated incident quote",
            ),
            EvidenceDraft(
                field_name="recommended_runbook_ref",
                source_kind="kb_chunk",
                source_ref="auth-token-runbook#nonexistent",
                verbatim_quote="totally fabricated kb quote",
            ),
        ],
    )

    llm = _RecordingLLM(drafts=[hallucinated_draft, hallucinated_draft])
    pipeline = TriagePipeline(
        repo=repo,  # type: ignore[arg-type]
        embedder=OfflineDeterministicEmbedder(dim=256),
        llm=llm,
    )

    verdict = await pipeline.process_incident(incident.id)

    # Called at most twice: initial + 1 bounded repair
    assert len(llm.calls) == 2
    assert llm.calls[0] is None
    assert llm.calls[1] is not None and len(llm.calls[1]) > 0

    # Quarantined with unverified fields stripped and 0 unverified citations persisted
    assert verdict.guardrail_passed is False
    assert verdict.guardrail_repairs == 1
    assert verdict.suspected_change is None
    assert verdict.recommended_runbook_ref is None
    assert verdict.matched_postmortem_slug is None
    assert len(verdict.unverified_claims) > 0
    assert verdict.prompt_tokens == 200
    assert verdict.completion_tokens == 80
    assert repo.committed_status == "NEEDS_HUMAN_REVIEW"
    assert repo.committed_citations == []


@pytest.mark.asyncio
async def test_pipeline_repairs_successfully_on_second_attempt() -> None:
    incident = _make_incident()
    chunk = _make_chunk()
    repo = _FakeRepo(incident=incident, chunks=[chunk])

    bad_draft = TriageDraft(
        severity="SEV-2",
        category="authentication",
        primary_service="auth-token-service",
        suspected_change="fabricated-change",
        blast_radius="token issuance",
        recommended_runbook_ref="auth-token-runbook#missing",
        summary="Token errors.",
        evidence=[],
    )
    good_draft = TriageDraft(
        severity="SEV-2",
        category="authentication",
        primary_service="auth-token-service",
        suspected_change=None,
        blast_radius="token issuance",
        recommended_runbook_ref="auth-token-runbook#jwks-rotation",
        summary="JWKS signing key rotation caused 500 errors.",
        evidence=[
            EvidenceDraft(
                field_name="severity",
                source_kind="incident_body",
                source_ref="incident_body",
                verbatim_quote="JWKS signing key rotation caused 500 errors",
            ),
            EvidenceDraft(
                field_name="recommended_runbook_ref",
                source_kind="kb_chunk",
                source_ref="auth-token-runbook#jwks-rotation",
                verbatim_quote="Reload JWKS cache",
            ),
        ],
    )

    llm = _RecordingLLM(drafts=[bad_draft, good_draft])
    pipeline = TriagePipeline(
        repo=repo,  # type: ignore[arg-type]
        embedder=OfflineDeterministicEmbedder(dim=256),
        llm=llm,
    )

    verdict = await pipeline.process_incident(incident.id)

    assert len(llm.calls) == 2
    assert verdict.guardrail_passed is True
    assert verdict.guardrail_repairs == 1
    assert verdict.unverified_claims == []
    assert verdict.recommended_runbook_ref == "auth-token-runbook#jwks-rotation"
    assert repo.committed_status == "TRIAGED"
    assert len(repo.committed_citations) == 2


@pytest.mark.asyncio
async def test_pipeline_uses_tier1_fast_router_without_calling_llm() -> None:
    incident = _make_incident(
        title="Transient healthcheck flap on notification-worker",
        body="Single liveness probe flap auto-recovered in 3s, no customer impact.",
        service_hint="notification-worker",
    )
    repo = _FakeRepo(incident=incident, chunks=[])
    llm = _RecordingLLM(drafts=[])
    pipeline = TriagePipeline(
        repo=repo,  # type: ignore[arg-type]
        embedder=OfflineDeterministicEmbedder(dim=256),
        llm=llm,
    )

    verdict = await pipeline.process_incident(incident.id)

    assert len(llm.calls) == 0
    assert verdict.routing_tier == "tier1_fast"
    assert verdict.severity == "SEV-4"
    assert verdict.estimated_cost_usd == 0.0
    assert verdict.guardrail_passed is True
    assert repo.committed_status == "TRIAGED"


@pytest.mark.asyncio
async def test_pipeline_happy_path_with_rule_backed_replay_provider() -> None:
    incident = _make_incident()
    chunk = _make_chunk()
    repo = _FakeRepo(incident=incident, chunks=[chunk], duplicate_result=True)
    pipeline = TriagePipeline(
        repo=repo,  # type: ignore[arg-type]
        embedder=OfflineDeterministicEmbedder(dim=256),
        llm=RuleBackedReplayLLMProvider(),
    )

    verdict = await pipeline.process_incident(incident.id)

    assert repo.processing_called is True
    assert verdict.routing_tier == "tier2_llm"
    assert verdict.guardrail_passed is True
    assert verdict.guardrail_repairs == 0
    assert verdict.is_duplicate is True
    assert repo.committed_status == "TRIAGED"
    assert len(repo.committed_citations) >= 1


@pytest.mark.asyncio
async def test_pipeline_short_circuits_already_triaged_incident_without_llm() -> None:
    now = datetime.now(UTC)
    triaged_incident = _make_incident().model_copy(update={"status": "TRIAGED"})
    existing_verdict = TriageVerdict(
        incident_id=triaged_incident.id,
        severity="SEV-2",
        category="authentication",
        primary_service="auth-token-service",
        blast_radius="token issuance",
        is_duplicate=False,
        summary="Previously triaged verdict.",
        routing_tier="tier2_llm",
        model_name="rule-backed-replay-v1",
        prompt_tokens=0,
        completion_tokens=0,
        estimated_cost_usd=0.0,
        latency_ms=12.5,
        guardrail_passed=True,
        guardrail_repairs=0,
        unverified_claims=[],
        created_at=now,
    )

    repo = _FakeRepo(
        incident=triaged_incident,
        chunks=[_make_chunk()],
        existing_verdict=existing_verdict,
    )
    llm = _RecordingLLM(drafts=[])
    pipeline = TriagePipeline(
        repo=repo,  # type: ignore[arg-type]
        embedder=OfflineDeterministicEmbedder(dim=256),
        llm=llm,
    )

    verdict = await pipeline.process_incident(triaged_incident.id)
    assert verdict == existing_verdict
    assert llm.calls == []
    assert repo.retrieval_called is False
    assert repo.committed_verdict is None

    # Also verify short-circuit when set_incident_processing returns False (race condition)
    pending_incident = _make_incident()
    race_verdict = existing_verdict.model_copy(update={"incident_id": pending_incident.id})
    race_repo = _FakeRepo(
        incident=pending_incident,
        chunks=[_make_chunk()],
        set_processing_result=False,
        existing_verdict=race_verdict,
    )
    race_llm = _RecordingLLM(drafts=[])
    race_pipeline = TriagePipeline(
        repo=race_repo,  # type: ignore[arg-type]
        embedder=OfflineDeterministicEmbedder(dim=256),
        llm=race_llm,
    )
    returned = await race_pipeline.process_incident(pending_incident.id)
    assert returned == race_verdict
    assert race_llm.calls == []
    assert race_repo.retrieval_called is False


@pytest.mark.asyncio
async def test_pipeline_raises_lookup_error_when_incident_missing() -> None:
    repo = _FakeRepo(incident=_make_incident(), chunks=[])
    pipeline = TriagePipeline(
        repo=repo,  # type: ignore[arg-type]
        embedder=OfflineDeterministicEmbedder(dim=256),
        llm=RuleBackedReplayLLMProvider(),
    )

    with pytest.raises(LookupError, match="not found"):
        await pipeline.process_incident(uuid4())
