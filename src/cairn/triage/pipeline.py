"""4-stage triage pipeline orchestrating retrieval, routing, guardrails, and persistence."""

from __future__ import annotations

import time
from datetime import UTC, datetime
from uuid import UUID

from opentelemetry import trace

from cairn.embeddings import EmbeddingProvider
from cairn.guardrails.citations import GuardrailResult, verify_triage_draft
from cairn.llm.providers import LLMProvider
from cairn.models import IncidentStatus, RoutingTier, TriageVerdict
from cairn.store.repository import CairnRepository
from cairn.triage.router import FastRouter

_TRACER = trace.get_tracer("cairn.triage.pipeline")


class TriagePipeline:
    """Orchestrates hybrid retrieval, tiered routing, citation verification, and verdict commit."""

    def __init__(
        self,
        repo: CairnRepository,
        embedder: EmbeddingProvider,
        llm: LLMProvider,
        router: FastRouter | None = None,
    ) -> None:
        self._repo = repo
        self._embedder = embedder
        self._llm = llm
        self._router = router if router is not None else FastRouter()

    async def _get_existing_verdict(self, incident_id: UUID) -> TriageVerdict:
        detail = await self._repo.get_incident_detail(incident_id)
        if detail is None or detail.triage_verdict is None:
            raise RuntimeError(
                f"Incident {incident_id} is already finalized but has no persisted triage_verdict"
            )
        return detail.triage_verdict

    async def process_incident(self, incident_id: UUID) -> TriageVerdict:
        """Execute the 4-stage triage pipeline for ``incident_id`` and persist the verdict."""
        started = time.perf_counter()

        with _TRACER.start_as_current_span("triage.process_incident") as root_span:
            root_span.set_attribute("cairn.incident_id", str(incident_id))

            incident = await self._repo.get_incident_for_processing(incident_id)
            if incident is None:
                raise LookupError(f"Incident {incident_id} not found")

            if incident.status in ("TRIAGED", "NEEDS_HUMAN_REVIEW"):
                root_span.set_attribute("cairn.short_circuited", True)
                return await self._get_existing_verdict(incident_id)

            incident_text = f"{incident.title}\n{incident.body}"

            with _TRACER.start_as_current_span("triage.embed_and_retrieve"):
                embeddings = await self._embedder.embed([incident_text])
                if not embeddings:
                    raise RuntimeError("Embedding provider returned no vectors")
                embedding = embeddings[0]
                claimed = await self._repo.set_incident_processing(incident_id, embedding)
                if not claimed:
                    root_span.set_attribute("cairn.short_circuited", True)
                    return await self._get_existing_verdict(incident_id)

                retrieved_chunks = await self._repo.hybrid_rrf_search(
                    query_text=incident_text,
                    query_embedding=embedding,
                    top_k=5,
                )
                candidate_clusters = await self._repo.find_candidate_clusters(
                    embedding=embedding,
                    window_hours=6,
                    min_similarity=0.82,
                    limit=3,
                )

            routing_tier: RoutingTier
            model_name: str
            prompt_tokens = 0
            completion_tokens = 0
            estimated_cost_usd = 0.0
            guardrail_repairs = 0
            guardrail: GuardrailResult

            with _TRACER.start_as_current_span("triage.route_and_extract") as route_span:
                fast_draft = self._router.try_route(
                    title=incident.title,
                    body=incident.body,
                    service_hint=incident.service_hint,
                    metadata=incident.metadata,
                )
                if fast_draft is not None:
                    routing_tier = "tier1_fast"
                    model_name = "fast-router-v1"
                    guardrail = verify_triage_draft(fast_draft, incident_text, retrieved_chunks)
                else:
                    routing_tier = "tier2_llm"
                    completion = await self._llm.extract_triage(
                        incident_title=incident.title,
                        incident_body=incident.body,
                        service_hint=incident.service_hint,
                        retrieved_chunks=retrieved_chunks,
                        candidate_clusters=candidate_clusters,
                        repair_errors=None,
                    )
                    model_name = completion.model_name
                    prompt_tokens += completion.prompt_tokens
                    completion_tokens += completion.completion_tokens
                    estimated_cost_usd += completion.estimated_cost_usd

                    guardrail = verify_triage_draft(
                        completion.draft, incident_text, retrieved_chunks
                    )

                    if not guardrail.passed:
                        guardrail_repairs = 1
                        with _TRACER.start_as_current_span("triage.guardrail_repair"):
                            repair_completion = await self._llm.extract_triage(
                                incident_title=incident.title,
                                incident_body=incident.body,
                                service_hint=incident.service_hint,
                                retrieved_chunks=retrieved_chunks,
                                candidate_clusters=candidate_clusters,
                                repair_errors=guardrail.errors,
                            )
                            model_name = repair_completion.model_name
                            prompt_tokens += repair_completion.prompt_tokens
                            completion_tokens += repair_completion.completion_tokens
                            estimated_cost_usd += repair_completion.estimated_cost_usd
                            guardrail = verify_triage_draft(
                                repair_completion.draft, incident_text, retrieved_chunks
                            )

                route_span.set_attribute("cairn.routing_tier", routing_tier)
                route_span.set_attribute("cairn.model_name", model_name)
                route_span.set_attribute("cairn.guardrail_passed", guardrail.passed)
                route_span.set_attribute("cairn.guardrail_repairs", guardrail_repairs)

            final_draft = guardrail.sanitized_draft
            final_status: IncidentStatus = (
                "TRIAGED" if guardrail.passed else "NEEDS_HUMAN_REVIEW"
            )
            unverified_claims = [] if guardrail.passed else list(guardrail.errors)
            latency_ms = round((time.perf_counter() - started) * 1000.0, 3)

            verdict = TriageVerdict(
                incident_id=incident.id,
                severity=final_draft.severity,
                category=final_draft.category,
                primary_service=final_draft.primary_service,
                suspected_change=final_draft.suspected_change,
                blast_radius=final_draft.blast_radius,
                is_duplicate=final_draft.is_duplicate,
                matched_postmortem_slug=final_draft.matched_postmortem_slug,
                recommended_runbook_ref=final_draft.recommended_runbook_ref,
                summary=final_draft.summary,
                routing_tier=routing_tier,
                model_name=model_name,
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                estimated_cost_usd=round(estimated_cost_usd, 8),
                latency_ms=latency_ms,
                guardrail_passed=guardrail.passed,
                guardrail_repairs=guardrail_repairs,
                unverified_claims=unverified_claims,
                created_at=datetime.now(UTC),
            )

            with _TRACER.start_as_current_span("triage.commit"):
                _, is_duplicate = await self._repo.commit_triage_verdict_and_cluster(
                    incident_id=incident.id,
                    incident_title=incident.title,
                    embedding=embedding,
                    verdict=verdict,
                    citations=guardrail.verified_citations,
                    final_status=final_status,
                )

            return verdict.model_copy(update={"is_duplicate": is_duplicate})
