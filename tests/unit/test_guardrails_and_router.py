"""Unit tests for FastRouter, citation guardrail, and LLM providers."""

from __future__ import annotations

import json
from uuid import uuid4

import httpx
import pytest
from pydantic import ValidationError

from cairn.config import Settings
from cairn.guardrails.citations import verify_triage_draft
from cairn.llm.providers import (
    AnthropicLLMProvider,
    GeminiLLMProvider,
    OpenAICompatibleLLMProvider,
    RuleBackedReplayLLMProvider,
    build_llm_provider,
)
from cairn.models import EvidenceDraft, RetrievedKBChunk, TriageDraft
from cairn.triage.router import FastRouter


def _make_chunk(
    *,
    doc_slug: str = "checkout-db-runbook",
    doc_type: str = "runbook",
    service: str = "checkout-api",
    section_anchor: str = "pool-exhaustion",
    heading: str = "Pool Exhaustion",
    content: str = "Increase max_connections and roll back recent migrations if pool saturates.",
) -> RetrievedKBChunk:
    return RetrievedKBChunk(
        chunk_id=uuid4(),
        document_id=uuid4(),
        doc_slug=doc_slug,
        doc_type=doc_type,  # type: ignore[arg-type]
        service=service,
        section_anchor=section_anchor,
        heading=heading,
        content=content,
        rrf_score=0.032,
    )


def test_fast_router_routes_benign_healthcheck_flap_to_sev4_without_llm() -> None:
    router = FastRouter()
    draft = router.try_route(
        title="Transient healthcheck flap on notification-worker-pod-3",
        body=(
            "Single readiness probe flap detected at 03:12 UTC. "
            "Pod auto-recovered within 4 seconds with zero customer impact."
        ),
        service_hint="notification-worker",
        metadata={"alert_type": "synthetic_probe"},
    )

    assert draft is not None
    assert draft.severity == "SEV-4"
    assert draft.primary_service == "notification-worker"
    assert draft.evidence, "FastRouter should attach at least one verbatim incident quote"

    incident_text = (
        "Transient healthcheck flap on notification-worker-pod-3\n"
        "Single readiness probe flap detected at 03:12 UTC. "
        "Pod auto-recovered within 4 seconds with zero customer impact."
    )
    result = verify_triage_draft(draft, incident_text, retrieved_chunks=[])
    assert result.passed is True
    assert len(result.verified_citations) >= 1


def test_fast_router_routes_scheduled_maintenance_to_sev4() -> None:
    router = FastRouter()
    draft = router.try_route(
        title="Scheduled maintenance window for search-indexer",
        body="Planned maintenance window from 02:00 to 02:30 UTC for routine index compaction.",
        service_hint="search-indexer",
        metadata={"scheduled_maintenance": True},
    )

    assert draft is not None
    assert draft.severity == "SEV-4"
    assert draft.category == "scheduled_maintenance"
    assert draft.primary_service == "search-indexer"


def test_fast_router_escalates_real_outage_to_none() -> None:
    router = FastRouter()

    # Even if the body mentions healthcheck, an actual outage / 503 storm must escalate
    draft = router.try_route(
        title="SEV-1 checkout-api outage: 503 errors across all regions",
        body=(
            "Healthcheck failing on all checkout-api pods following release v2.14.0. "
            "Customer impact confirmed with 42% 503 error rate and "
            "database connection pool exhausted."
        ),
        service_hint="checkout-api",
        metadata={},
    )
    assert draft is None


def test_verify_triage_draft_maps_multiline_whitespace_quote_offsets() -> None:
    incident_text = (
        "Checkout API latency spike\n"
        "Observed error:\n"
        "  connection   pool\n"
        "\texhausted on primary DB after release v4.2.1\n"
        "Affecting 18% of requests."
    )
    chunk = _make_chunk(
        doc_slug="checkout-db-runbook",
        doc_type="runbook",
        section_anchor="pool-exhaustion",
        content="Check active connections.\n  Restart pooler   if\n\tpool exhausted.",
    )
    pm_chunk = _make_chunk(
        doc_slug="pm-2026-04-checkout-pool",
        doc_type="postmortem",
        section_anchor="root-cause",
        content="A leak in checkout-api exhausted the database connection pool.",
    )

    draft = TriageDraft(
        severity="SEV-2",
        category="database",
        primary_service="checkout-api",
        suspected_change="release v4.2.1",
        blast_radius="18% of checkout requests",
        is_duplicate=False,
        matched_postmortem_slug="pm-2026-04-checkout-pool",
        recommended_runbook_ref="checkout-db-runbook#pool-exhaustion",
        summary="Database connection pool exhausted after release v4.2.1.",
        evidence=[
            EvidenceDraft(
                field_name="severity",
                source_kind="incident_body",
                source_ref="incident_body",
                verbatim_quote="connection pool exhausted on primary DB",
            ),
            EvidenceDraft(
                field_name="recommended_runbook_ref",
                source_kind="kb_chunk",
                source_ref="checkout-db-runbook#pool-exhaustion",
                verbatim_quote="Restart pooler if pool exhausted.",
            ),
        ],
    )

    result = verify_triage_draft(draft, incident_text, retrieved_chunks=[chunk, pm_chunk])

    assert result.passed is True
    assert result.errors == []
    assert len(result.verified_citations) == 2

    inc_cite = result.verified_citations[0]
    assert inc_cite.source_kind == "incident_body"
    assert incident_text[inc_cite.char_start : inc_cite.char_end] == (
        "connection   pool\n\texhausted on primary DB"
    )
    assert inc_cite.verbatim_quote == incident_text[inc_cite.char_start : inc_cite.char_end]

    kb_cite = result.verified_citations[1]
    assert kb_cite.source_kind == "kb_chunk"
    assert chunk.content[kb_cite.char_start : kb_cite.char_end] == (
        "Restart pooler   if\n\tpool exhausted."
    )


def test_verify_triage_draft_rejects_hallucinated_anchor_and_suspected_change() -> None:
    incident_text = "Payments webhook 502 spike\nUpstream gateway returning 502 Bad Gateway."
    chunk = _make_chunk(
        doc_slug="payments-webhook-runbook",
        doc_type="runbook",
        service="payments-webhook",
        section_anchor="gateway-502",
        content="Verify upstream gateway health and retry queue depth.",
    )

    draft = TriageDraft(
        severity="SEV-2",
        category="networking",
        primary_service="payments-webhook",
        suspected_change="release v9.9.9-fabricated",
        blast_radius="webhook deliveries delayed",
        is_duplicate=False,
        matched_postmortem_slug="pm-nonexistent-slug",
        recommended_runbook_ref="payments-webhook-runbook#missing",
        summary="Payments webhook 502 errors.",
        evidence=[
            EvidenceDraft(
                field_name="severity",
                source_kind="incident_body",
                source_ref="incident_body",
                verbatim_quote="Upstream gateway returning 502 Bad Gateway.",
            ),
            EvidenceDraft(
                field_name="recommended_runbook_ref",
                source_kind="kb_chunk",
                source_ref="payments-webhook-runbook#gateway-502",
                verbatim_quote="Fabricated runbook quote that does not exist",
            ),
            EvidenceDraft(
                field_name="root_cause",
                source_kind="kb_chunk",
                source_ref="payments-webhook-runbook#missing",
                verbatim_quote="Verify upstream gateway health",
            ),
        ],
    )

    result = verify_triage_draft(draft, incident_text, retrieved_chunks=[chunk])

    assert result.passed is False
    assert len(result.errors) >= 4
    assert any("recommended_runbook_ref" in err for err in result.errors)
    assert any("matched_postmortem_slug" in err for err in result.errors)
    assert any("suspected_change" in err for err in result.errors)
    assert any("kb_chunk" in err for err in result.errors)

    # Sanitized draft strips unverified fields and keeps only verified evidence
    assert result.sanitized_draft.recommended_runbook_ref is None
    assert result.sanitized_draft.matched_postmortem_slug is None
    assert result.sanitized_draft.suspected_change is None
    assert len(result.verified_citations) == 1
    assert result.verified_citations[0].source_kind == "incident_body"
    assert len(result.sanitized_draft.evidence) == 1


@pytest.mark.asyncio
async def test_rule_backed_replay_provider_extracts_and_repairs() -> None:
    provider = RuleBackedReplayLLMProvider()
    chunk = _make_chunk(
        doc_slug="checkout-db-runbook",
        doc_type="runbook",
        service="checkout-api",
        section_anchor="pool-exhaustion",
        content="Scale connection pooler and inspect idle transactions.",
    )

    completion = await provider.extract_triage(
        incident_title="SEV-1 checkout-api outage after release v3.1.0",
        incident_body=(
            "Complete outage on checkout-api with 503 errors and database connection pool "
            "exhausted immediately after release v3.1.0."
        ),
        service_hint="checkout-api",
        retrieved_chunks=[chunk],
        candidate_clusters=[],
    )

    assert completion.draft.severity == "SEV-1"
    assert completion.draft.primary_service == "checkout-api"
    assert completion.draft.suspected_change == "release v3.1.0"
    assert completion.draft.recommended_runbook_ref == "checkout-db-runbook#pool-exhaustion"
    assert completion.estimated_cost_usd == 0.0

    incident_text = (
        "SEV-1 checkout-api outage after release v3.1.0\n"
        "Complete outage on checkout-api with 503 errors and database connection pool "
        "exhausted immediately after release v3.1.0."
    )
    guardrail = verify_triage_draft(completion.draft, incident_text, [chunk])
    assert guardrail.passed is True

    # Repair mode strips fields flagged in repair_errors
    repaired = await provider.extract_triage(
        incident_title="SEV-1 checkout-api outage after release v3.1.0",
        incident_body="Complete outage on checkout-api.",
        service_hint="checkout-api",
        retrieved_chunks=[chunk],
        candidate_clusters=[],
        repair_errors=[
            "Unverified suspected_change: 'release v3.1.0'",
            "Unverified recommended_runbook_ref: 'checkout-db-runbook#pool-exhaustion'",
        ],
    )
    assert repaired.draft.suspected_change is None
    assert repaired.draft.recommended_runbook_ref is None


def test_build_llm_provider_validates_truthy_api_keys() -> None:
    assert isinstance(
        build_llm_provider(Settings(llm_provider="offline")),
        RuleBackedReplayLLMProvider,
    )

    with pytest.raises(ValueError, match="CAIRN_GEMINI_API_KEY"):
        build_llm_provider(Settings(llm_provider="gemini", gemini_api_key=""))

    with pytest.raises(ValueError, match="CAIRN_OPENAI_API_KEY"):
        build_llm_provider(Settings(llm_provider="openai", openai_api_key=""))

    with pytest.raises(ValueError, match="CAIRN_ANTHROPIC_API_KEY"):
        build_llm_provider(Settings(llm_provider="anthropic", anthropic_api_key=""))


@pytest.mark.asyncio
async def test_gemini_llm_provider_uses_header_not_query_param_and_retries_429() -> None:
    seen_requests: list[httpx.Request] = []
    sample_draft = TriageDraft(
        severity="SEV-2",
        category="networking",
        primary_service="checkout-api",
        blast_radius="10% requests",
        summary="Elevated 502 errors.",
        evidence=[],
    )

    def handler(request: httpx.Request) -> httpx.Response:
        seen_requests.append(request)
        if len(seen_requests) == 1:
            return httpx.Response(429, json={"error": "rate limited"})
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {"content": {"parts": [{"text": sample_draft.model_dump_json()}]}}
                ],
                "usageMetadata": {"promptTokenCount": 120, "candidatesTokenCount": 45},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = GeminiLLMProvider(
            api_key="secret-gemini-key",
            model="gemini-2.0-flash",
            client=client,
            max_retries=2,
        )
        completion = await provider.extract_triage(
            incident_title="502 spike",
            incident_body="Elevated 502 errors on checkout-api.",
            service_hint="checkout-api",
            retrieved_chunks=[],
            candidate_clusters=[],
        )

    assert len(seen_requests) == 2
    assert "key=" not in str(seen_requests[0].url)
    assert seen_requests[0].headers["x-goog-api-key"] == "secret-gemini-key"
    assert completion.draft.severity == "SEV-2"
    assert completion.prompt_tokens == 120
    assert completion.completion_tokens == 45
    assert completion.estimated_cost_usd > 0.0


@pytest.mark.asyncio
async def test_openai_and_anthropic_llm_providers_parse_structured_output() -> None:
    sample_json = json.dumps(
        {
            "severity": "SEV-3",
            "category": "search_indexing",
            "primary_service": "search-indexer",
            "suspected_change": None,
            "blast_radius": "delayed search results",
            "is_duplicate": False,
            "matched_postmortem_slug": None,
            "recommended_runbook_ref": None,
            "summary": "Indexing lag increased.",
            "evidence": [],
        }
    )

    def openai_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["authorization"] == "Bearer test-openai-key"
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": sample_json}}],
                "usage": {"prompt_tokens": 100, "completion_tokens": 50},
            },
        )

    def anthropic_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["x-api-key"] == "test-anthropic-key"
        assert request.headers["anthropic-version"] == "2023-06-01"
        return httpx.Response(
            200,
            json={
                "content": [{"type": "text", "text": f"```json\n{sample_json}\n```"}],
                "usage": {"input_tokens": 110, "output_tokens": 40},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(openai_handler)) as oa_client:
        oa = OpenAICompatibleLLMProvider(
            api_key="test-openai-key",
            model="gpt-4o-mini",
            client=oa_client,
        )
        oa_res = await oa.extract_triage("Lag", "Indexing lag", "search-indexer", [], [])
        assert oa_res.draft.severity == "SEV-3"
        assert oa_res.prompt_tokens == 100

    async with httpx.AsyncClient(transport=httpx.MockTransport(anthropic_handler)) as an_client:
        an = AnthropicLLMProvider(
            api_key="test-anthropic-key",
            model="claude-3-5-haiku-latest",
            client=an_client,
        )
        an_res = await an.extract_triage("Lag", "Indexing lag", "search-indexer", [], [])
        assert an_res.draft.severity == "SEV-3"
        assert an_res.completion_tokens == 40


def test_fast_router_handles_whitespace_only_title_with_maintenance_metadata() -> None:
    router = FastRouter()

    draft_from_body = router.try_route(
        title="   \n\t ",
        body="Routine index compaction window for search-indexer.",
        service_hint="search-indexer",
        metadata={"maintenance": True},
    )
    assert draft_from_body is not None
    assert draft_from_body.severity == "SEV-4"
    assert draft_from_body.evidence[0].verbatim_quote == (
        "Routine index compaction window for search-indexer."
    )

    # Whitespace-only title AND body escalates cleanly instead of raising ValidationError
    escalated = router.try_route(
        title="   ",
        body="  \n ",
        service_hint="search-indexer",
        metadata={"maintenance": True},
    )
    assert escalated is None


def test_verify_triage_draft_rejects_runbook_ref_pointing_to_postmortem_chunk() -> None:
    incident_text = "Checkout API 500s\nErrors spiking on checkout-api."
    postmortem_chunk = _make_chunk(
        doc_slug="pm-2026-05-checkout",
        doc_type="postmortem",
        service="checkout-api",
        section_anchor="timeline",
        heading="Timeline",
        content="Outage started after bad migration.",
    )

    draft = TriageDraft(
        severity="SEV-2",
        category="database",
        primary_service="checkout-api",
        blast_radius="checkout errors",
        recommended_runbook_ref="pm-2026-05-checkout#timeline",
        matched_postmortem_slug="pm-2026-05-checkout",
        summary="Checkout errors matching past postmortem.",
        evidence=[],
    )

    result = verify_triage_draft(draft, incident_text, retrieved_chunks=[postmortem_chunk])

    assert result.passed is False
    assert any("recommended_runbook_ref" in err for err in result.errors)
    assert result.sanitized_draft.recommended_runbook_ref is None
    assert result.sanitized_draft.matched_postmortem_slug == "pm-2026-05-checkout"


@pytest.mark.asyncio
async def test_live_llm_provider_retry_exhaustion_and_malformed_payload() -> None:
    attempts = 0

    def always_503(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(503, json={"error": "service unavailable"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(always_503)) as client:
        provider = OpenAICompatibleLLMProvider(
            api_key="test-key",
            model="gpt-4o-mini",
            client=client,
            max_retries=1,
        )
        with pytest.raises(httpx.HTTPStatusError):
            await provider.extract_triage("Outage", "503 errors", "checkout-api", [], [])
    assert attempts == 2

    def invalid_json_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={"choices": [{"message": {"content": "not valid json"}}]},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(invalid_json_handler)) as client:
        provider = OpenAICompatibleLLMProvider(
            api_key="test-key",
            model="gpt-4o-mini",
            client=client,
            max_retries=0,
        )
        with pytest.raises(ValidationError):
            await provider.extract_triage("Outage", "503 errors", "checkout-api", [], [])

    def missing_choices_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"unexpected": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(missing_choices_handler)) as client:
        provider = OpenAICompatibleLLMProvider(
            api_key="test-key",
            model="gpt-4o-mini",
            client=client,
            max_retries=0,
        )
        with pytest.raises(ValueError, match="missing choices"):
            await provider.extract_triage("Outage", "503 errors", "checkout-api", [], [])
