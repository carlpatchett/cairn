"""Domain and HTTP API Pydantic v2 models for Cairn."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, Field

Severity = Literal["SEV-1", "SEV-2", "SEV-3", "SEV-4"]
SEVERITY_RANK: dict[Severity, int] = {
    "SEV-1": 1,
    "SEV-2": 2,
    "SEV-3": 3,
    "SEV-4": 4,
}

IncidentStatus = Literal[
    "PENDING",
    "PROCESSING",
    "TRIAGED",
    "NEEDS_HUMAN_REVIEW",
    "FAILED",
]
RoutingTier = Literal["tier1_fast", "tier2_llm"]
SourceKind = Literal["incident_body", "kb_chunk"]
DocType = Literal["runbook", "postmortem"]


class EvidenceDraft(BaseModel):
    """Unverified evidence quote proposed by the router or LLM."""

    field_name: str = Field(min_length=1)
    source_kind: SourceKind
    source_ref: str = Field(min_length=1)
    verbatim_quote: str = Field(min_length=1)


class TriageDraft(BaseModel):
    """Structured triage proposal produced before deterministic citation verification."""

    severity: Severity
    category: str = Field(min_length=1)
    primary_service: str = Field(min_length=1)
    suspected_change: str | None = None
    blast_radius: str = Field(min_length=1)
    is_duplicate: bool = False
    matched_postmortem_slug: str | None = None
    recommended_runbook_ref: str | None = None
    summary: str = Field(min_length=1)
    evidence: list[EvidenceDraft] = Field(default_factory=list)


class VerifiedCitation(BaseModel):
    """Deterministically verified verbatim quote with character offsets."""

    id: int | None = None
    field_name: str
    source_kind: SourceKind
    source_ref: str
    verbatim_quote: str
    char_start: int = Field(ge=0)
    char_end: int = Field(ge=0)


class TriageVerdict(BaseModel):
    """Persisted triage verdict associated with an incident."""

    incident_id: UUID
    severity: Severity
    category: str
    primary_service: str
    suspected_change: str | None = None
    blast_radius: str
    is_duplicate: bool
    matched_postmortem_slug: str | None = None
    recommended_runbook_ref: str | None = None
    summary: str
    routing_tier: RoutingTier
    model_name: str
    prompt_tokens: int = Field(ge=0)
    completion_tokens: int = Field(ge=0)
    estimated_cost_usd: float = Field(ge=0.0)
    latency_ms: float = Field(ge=0.0)
    guardrail_passed: bool
    guardrail_repairs: int = Field(default=0, ge=0)
    unverified_claims: list[str] = Field(default_factory=list)
    created_at: datetime


class IncidentRecord(BaseModel):
    """Persisted incident row."""

    id: UUID
    idempotency_key: str | None = None
    source: str
    service_hint: str | None = None
    title: str
    body: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    status: IncidentStatus
    cluster_id: UUID | None = None
    error_message: str | None = None
    created_at: datetime
    updated_at: datetime


class OutboxEvent(BaseModel):
    """Transactional outbox row awaiting NATS JetStream publication."""

    id: UUID
    aggregate_id: UUID
    topic: str
    payload: dict[str, Any]
    traceparent: str | None = None
    created_at: datetime
    published_at: datetime | None = None


class RetrievedKBChunk(BaseModel):
    """Knowledge-base chunk returned by hybrid PostgreSQL RRF search."""

    chunk_id: UUID
    document_id: UUID
    doc_slug: str
    doc_type: DocType
    service: str
    section_anchor: str
    heading: str
    content: str
    rrf_score: float

    @property
    def ref(self) -> str:
        """Canonical section anchor reference (`doc_slug#section_anchor`)."""
        return f"{self.doc_slug}#{self.section_anchor}"


class CandidateCluster(BaseModel):
    """Active incident cluster candidate retrieved prior to LLM extraction."""

    cluster_id: UUID
    primary_service: str
    severity: Severity
    title: str
    incident_count: int = Field(ge=1)
    similarity: float
    last_seen_at: datetime


class IncidentCreateRequest(BaseModel):
    """HTTP request payload for `POST /v1/incidents`."""

    source: str = Field(default="api", min_length=1, max_length=128)
    service_hint: str | None = Field(default=None, max_length=128)
    title: str = Field(min_length=1, max_length=500)
    body: str = Field(min_length=1)
    metadata: dict[str, Any] = Field(default_factory=dict)


class IncidentAcceptedResponse(BaseModel):
    """HTTP `202 Accepted` response payload for `POST /v1/incidents`."""

    id: UUID
    status: IncidentStatus
    location: str
    created_at: datetime


class IncidentDetailResponse(BaseModel):
    """HTTP response payload for `GET /v1/incidents/{id}`."""

    incident: IncidentRecord
    triage_verdict: TriageVerdict | None = None
    citations: list[VerifiedCitation] = Field(default_factory=list)


class PaginatedIncidentsResponse(BaseModel):
    """Keyset-paginated list of incidents."""

    items: list[IncidentRecord]
    next_cursor: str | None = None


class ClusterSummary(BaseModel):
    """Summary representation of an incident cluster."""

    id: UUID
    primary_service: str
    severity: Severity
    title: str
    incident_count: int = Field(ge=1)
    first_seen_at: datetime
    last_seen_at: datetime


class PaginatedClustersResponse(BaseModel):
    """Keyset-paginated list of incident clusters."""

    items: list[ClusterSummary]
    next_cursor: str | None = None


class KBDocumentUpsertRequest(BaseModel):
    """HTTP request payload for `POST /v1/kb/documents`."""

    slug: str = Field(min_length=1, max_length=200)
    doc_type: DocType
    service: str = Field(min_length=1, max_length=128)
    title: str = Field(min_length=1, max_length=500)
    raw_markdown: str = Field(min_length=1)


class KBDocumentUpsertResponse(BaseModel):
    """HTTP response payload for `POST /v1/kb/documents`."""

    id: UUID
    slug: str
    doc_type: DocType
    chunks_indexed: int = Field(ge=0)


class ProblemDetails(BaseModel):
    """RFC 9457 Problem Details error response (`application/problem+json`)."""

    type: str = "about:blank"
    title: str
    status: int = Field(ge=100, le=599)
    detail: str | None = None
    instance: str | None = None
