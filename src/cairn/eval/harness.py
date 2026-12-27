"""PostgreSQL 16 CI evaluation harness for Cairn triage, retrieval, clustering, and guardrails."""

from __future__ import annotations

import json
import logging
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import UUID

import psycopg
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

from cairn.config import Settings
from cairn.embeddings import EmbeddingProvider, build_embedding_provider
from cairn.guardrails.citations import _find_normalized_span
from cairn.kb_chunker import chunk_markdown
from cairn.llm.providers import LLMCompletion, LLMProvider, build_llm_provider
from cairn.models import (
    CandidateCluster,
    DocType,
    EvidenceDraft,
    IncidentCreateRequest,
    RetrievedKBChunk,
    Severity,
    VerifiedCitation,
)
from cairn.store.repository import CairnRepository
from cairn.triage.pipeline import TriagePipeline

logger = logging.getLogger(__name__)

_EVAL_SCHEMA = "cairn_eval"
_H1_RE = re.compile(r"^#\s+(.+?)\s*$", re.MULTILINE)
_SERVICE_META_RE = re.compile(
    r"^\s*service\s*:\s*([a-z0-9_-]+)\s*$",
    re.IGNORECASE | re.MULTILINE,
)

_FABRICATED_INCIDENT_QUOTE = "FABRICATED_QUOTE_NOT_PRESENT_IN_INCIDENT_TEXT"
_FABRICATED_RUNBOOK_REF = "runbook-ghost-service#nonexistent-anchor"
_FABRICATED_SUSPECTED_CHANGE = "release v99.99.99-phantom"
_FABRICATED_KB_REF = "runbook-phantom#missing-section"
_FABRICATED_KB_QUOTE = "FABRICATED_KB_SNIPPET_NOT_IN_RETRIEVED_CHUNKS"


class EvalCase(BaseModel):
    """Single labeled evaluation incident from ``eval/corpus/incidents.jsonl``."""

    case_id: str = Field(min_length=1)
    source: str = Field(default="alertmanager", min_length=1)
    service_hint: str | None = None
    title: str = Field(min_length=1)
    body: str = Field(min_length=1)
    metadata: dict[str, Any] = Field(default_factory=dict)
    expected_severity: Severity
    expected_primary_service: str = Field(min_length=1)
    expected_kb_slugs: list[str] = Field(default_factory=list)
    cluster_group: str = Field(min_length=1)
    expected_tier1: bool = False
    adversarial_probe: bool = False


class EvalScorecard(BaseModel):
    """Aggregated evaluation metrics and CI quality-gate verdict."""

    total_cases: int = Field(ge=0)
    severity_accuracy: float = Field(ge=0.0, le=1.0)
    retrieval_recall_at_3: float = Field(ge=0.0, le=1.0)
    cluster_f1: float = Field(ge=0.0, le=1.0)
    unverified_citation_rate: float = Field(ge=0.0, le=1.0)
    adversarial_catch_rate: float = Field(ge=0.0, le=1.0)
    tier1_routed_count: int = Field(ge=0)
    p50_latency_ms: float = Field(ge=0.0)
    p95_latency_ms: float = Field(ge=0.0)
    total_estimated_cost_usd: float = Field(ge=0.0)
    passed_gates: bool


@dataclass(slots=True)
class _CorpusEvalSummary:
    severity_hits: int
    service_hits: int
    retrieval_eligible: int
    retrieval_hits: int
    total_triaged_citations: int
    unverified_triaged_citations: int
    tier1_routed_count: int
    tier1_false_positives: int
    latencies_ms: list[float]
    total_estimated_cost_usd: float
    truth_groups: list[str]
    pred_clusters: list[UUID | None]


class _AdversarialHallucinatingLLMWrapper:
    """LLMProvider wrapper that injects deterministic hallucinations to test guardrail catches."""

    def __init__(self, inner: LLMProvider, probe_mode: str, persist_on_repair: bool) -> None:
        self._inner = inner
        self._probe_mode = probe_mode
        self._persist_on_repair = persist_on_repair

    async def extract_triage(
        self,
        incident_title: str,
        incident_body: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
        candidate_clusters: Sequence[CandidateCluster],
        repair_errors: Sequence[str] | None = None,
    ) -> LLMCompletion:
        completion = await self._inner.extract_triage(
            incident_title=incident_title,
            incident_body=incident_body,
            service_hint=service_hint,
            retrieved_chunks=retrieved_chunks,
            candidate_clusters=candidate_clusters,
            repair_errors=repair_errors,
        )

        # Inject hallucination on the initial pass, and optionally persist on repair to exercise
        # both guardrail repair recovery and quarantine (`NEEDS_HUMAN_REVIEW`).
        should_inject = repair_errors is None or self._persist_on_repair
        if not should_inject:
            return completion

        draft = completion.draft
        if self._probe_mode == "fabricated_incident_quote":
            evidence = [
                *draft.evidence,
                EvidenceDraft(
                    field_name="severity",
                    source_kind="incident_body",
                    source_ref="incident_body",
                    verbatim_quote=_FABRICATED_INCIDENT_QUOTE,
                ),
            ]
            mutated = draft.model_copy(update={"evidence": evidence})
        elif self._probe_mode == "nonexistent_runbook_anchor":
            mutated = draft.model_copy(update={"recommended_runbook_ref": _FABRICATED_RUNBOOK_REF})
        elif self._probe_mode == "fabricated_suspected_change":
            mutated = draft.model_copy(update={"suspected_change": _FABRICATED_SUSPECTED_CHANGE})
        else:
            evidence = [
                *draft.evidence,
                EvidenceDraft(
                    field_name="recommended_runbook_ref",
                    source_kind="kb_chunk",
                    source_ref=_FABRICATED_KB_REF,
                    verbatim_quote=_FABRICATED_KB_QUOTE,
                ),
            ]
            mutated = draft.model_copy(update={"evidence": evidence})

        return LLMCompletion(
            draft=mutated,
            model_name=completion.model_name,
            prompt_tokens=completion.prompt_tokens,
            completion_tokens=completion.completion_tokens,
            estimated_cost_usd=completion.estimated_cost_usd,
        )


def _infer_kb_metadata(path: Path, raw_markdown: str) -> tuple[str, DocType, str, str]:
    slug = path.stem.lower()
    doc_type: DocType = (
        "postmortem"
        if ("postmortem" in slug or slug.startswith("pm-") or slug.startswith("pm_"))
        else "runbook"
    )
    h1_match = _H1_RE.search(raw_markdown)
    title = h1_match.group(1).strip() if h1_match else slug.replace("-", " ").title()

    service_match = _SERVICE_META_RE.search(raw_markdown)
    if service_match:
        service = service_match.group(1).strip().lower()
    else:
        cleaned = re.sub(r"^(?:runbook|rb|postmortem|pm)[-_]", "", slug)
        parts = cleaned.split("-")
        service = "-".join(parts[:2]) if len(parts) >= 2 else cleaned or "unknown"

    return slug, doc_type, service, title


def _load_corpus(corpus_path: Path) -> list[EvalCase]:
    cases: list[EvalCase] = []
    for line_no, raw_line in enumerate(
        corpus_path.read_text(encoding="utf-8").splitlines(),
        start=1,
    ):
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            cases.append(EvalCase.model_validate_json(stripped))
        except Exception as exc:
            raise ValueError(f"Invalid JSONL record at {corpus_path}:{line_no}: {exc}") from exc
    return cases


def _compute_percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 3)


def _compute_pairwise_cluster_f1(
    truth_groups: Sequence[str],
    pred_clusters: Sequence[UUID | None],
) -> float:
    n = len(truth_groups)
    if n < 2:
        return 1.0

    tp = 0
    fp = 0
    fn = 0
    for i in range(n):
        for j in range(i + 1, n):
            same_truth = truth_groups[i] == truth_groups[j]
            same_pred = pred_clusters[i] is not None and pred_clusters[i] == pred_clusters[j]
            if same_truth and same_pred:
                tp += 1
            elif not same_truth and same_pred:
                fp += 1
            elif same_truth and not same_pred:
                fn += 1

    if tp == 0 and fp == 0 and fn == 0:
        return 1.0
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    if precision + recall == 0.0:
        return 0.0
    return round((2.0 * precision * recall) / (precision + recall), 4)


def _count_unverified_citations(
    citations: Sequence[VerifiedCitation],
    incident_text: str,
    retrieved_chunks: Sequence[RetrievedKBChunk],
) -> int:
    chunk_by_ref = {chunk.ref: chunk for chunk in retrieved_chunks}
    unverified = 0
    for citation in citations:
        if citation.source_kind == "incident_body":
            if _find_normalized_span(incident_text, citation.verbatim_quote) is None:
                unverified += 1
        else:
            chunk = chunk_by_ref.get(citation.source_ref)
            if (
                chunk is None
                or _find_normalized_span(chunk.content, citation.verbatim_quote) is None
            ):
                unverified += 1
    return unverified


def _render_scorecard_markdown(scorecard: EvalScorecard, kb_doc_count: int) -> str:
    gate_badge = "PASS" if scorecard.passed_gates else "FAIL"

    def _row(metric: str, value: str, threshold: str, ok: bool) -> str:
        status = "PASS" if ok else "FAIL"
        return f"| {metric} | `{value}` | `{threshold}` | **{status}** |"

    lines = [
        "# Cairn Baseline Evaluation Scorecard",
        "",
        f"- **Overall CI Gate Status:** **{gate_badge}**",
        f"- **Seeded KB Documents:** `{kb_doc_count}`",
        f"- **Evaluated Incidents:** `{scorecard.total_cases}`",
        f"- **Tier-1 Fast-Routed Count:** `{scorecard.tier1_routed_count}`",
        (
            f"- **Latency (p50 / p95):** `{scorecard.p50_latency_ms:.3f} ms` / "
            f"`{scorecard.p95_latency_ms:.3f} ms`"
        ),
        f"- **Total Estimated LLM Cost:** `${scorecard.total_estimated_cost_usd:.6f}`",
        "",
        "## Quality Gates",
        "",
        "| Metric | Observed | Gate Threshold | Status |",
        "|---|---:|---:|:---:|",
        _row("Total Eval Cases", str(scorecard.total_cases), ">= 50", scorecard.total_cases >= 50),
        _row(
            "Severity Accuracy",
            f"{scorecard.severity_accuracy:.4f}",
            ">= 0.8500",
            scorecard.severity_accuracy >= 0.85,
        ),
        _row(
            "Retrieval Recall@3",
            f"{scorecard.retrieval_recall_at_3:.4f}",
            ">= 0.8500",
            scorecard.retrieval_recall_at_3 >= 0.85,
        ),
        _row(
            "Pairwise Cluster F1",
            f"{scorecard.cluster_f1:.4f}",
            ">= 0.8000",
            scorecard.cluster_f1 >= 0.80,
        ),
        _row(
            "Unverified Citation Rate",
            f"{scorecard.unverified_citation_rate:.4f}",
            "== 0.0000",
            scorecard.unverified_citation_rate == 0.0,
        ),
        _row(
            "Adversarial Catch Rate",
            f"{scorecard.adversarial_catch_rate:.4f}",
            "== 1.0000",
            scorecard.adversarial_catch_rate == 1.0,
        ),
        "",
    ]
    return "\n".join(lines)


async def _reset_eval_schema(database_url: str) -> None:
    async with await psycopg.AsyncConnection.connect(database_url) as conn:
        await conn.execute(f"DROP SCHEMA IF EXISTS {_EVAL_SCHEMA} CASCADE")
        await conn.execute(f"CREATE SCHEMA {_EVAL_SCHEMA}")
        await conn.commit()


async def _seed_kb_documents(
    repo: CairnRepository,
    embedder: EmbeddingProvider,
    kb_dir: Path,
) -> int:
    kb_paths = sorted(kb_dir.glob("*.md"))
    for md_path in kb_paths:
        raw_markdown = md_path.read_text(encoding="utf-8")
        slug, doc_type, service, title = _infer_kb_metadata(md_path, raw_markdown)
        drafts = chunk_markdown(slug, raw_markdown)
        vectors = (
            await embedder.embed([f"{d.heading}\n{d.content}" for d in drafts])
            if drafts
            else []
        )
        await repo.upsert_kb_document(
            slug=slug,
            doc_type=doc_type,
            service=service,
            title=title,
            raw_markdown=raw_markdown,
            chunks=list(zip(drafts, vectors, strict=True)),
        )
    return len(kb_paths)


async def _evaluate_corpus(
    repo: CairnRepository,
    embedder: EmbeddingProvider,
    pipeline: TriagePipeline,
    cases: Sequence[EvalCase],
) -> _CorpusEvalSummary:
    severity_hits = 0
    service_hits = 0
    retrieval_eligible = 0
    retrieval_hits = 0
    total_triaged_citations = 0
    unverified_triaged_citations = 0
    tier1_routed_count = 0
    tier1_false_positives = 0
    latencies_ms: list[float] = []
    total_estimated_cost_usd = 0.0
    truth_groups: list[str] = []
    pred_clusters: list[UUID | None] = []

    for case in cases:
        req = IncidentCreateRequest(
            source=case.source,
            service_hint=case.service_hint,
            title=case.title,
            body=case.body,
            metadata=case.metadata,
        )
        incident, _ = await repo.ingest_incident_with_outbox(
            req=req,
            idempotency_key=f"eval-{case.case_id}",
            traceparent=None,
        )
        verdict = await pipeline.process_incident(incident.id)
        detail = await repo.get_incident_detail(incident.id)
        if detail is None:
            raise RuntimeError(f"Persisted incident {incident.id} missing after triage")

        if verdict.severity == case.expected_severity:
            severity_hits += 1
        if verdict.primary_service == case.expected_primary_service:
            service_hits += 1
        if verdict.routing_tier == "tier1_fast":
            tier1_routed_count += 1
            if not case.expected_tier1:
                tier1_false_positives += 1
                logger.warning(
                    "Tier-1 false positive on %s (expected_severity=%s, expected_tier1=False)",
                    case.case_id,
                    case.expected_severity,
                )

        latencies_ms.append(verdict.latency_ms)
        total_estimated_cost_usd += verdict.estimated_cost_usd
        truth_groups.append(case.cluster_group)
        pred_clusters.append(detail.incident.cluster_id)

        incident_text = f"{case.title}\n{case.body}"
        embeddings = await embedder.embed([incident_text])
        retrieved_top5 = await repo.hybrid_rrf_search(
            query_text=incident_text,
            query_embedding=embeddings[0],
            top_k=5,
        )

        if case.expected_kb_slugs:
            retrieval_eligible += 1
            top3_slugs = {chunk.doc_slug for chunk in retrieved_top5[:3]}
            if any(slug in top3_slugs for slug in case.expected_kb_slugs):
                retrieval_hits += 1

        if detail.incident.status == "TRIAGED":
            total_triaged_citations += len(detail.citations)
            unverified_triaged_citations += _count_unverified_citations(
                detail.citations,
                incident_text,
                retrieved_top5,
            )

    return _CorpusEvalSummary(
        severity_hits=severity_hits,
        service_hits=service_hits,
        retrieval_eligible=retrieval_eligible,
        retrieval_hits=retrieval_hits,
        total_triaged_citations=total_triaged_citations,
        unverified_triaged_citations=unverified_triaged_citations,
        tier1_routed_count=tier1_routed_count,
        tier1_false_positives=tier1_false_positives,
        latencies_ms=latencies_ms,
        total_estimated_cost_usd=total_estimated_cost_usd,
        truth_groups=truth_groups,
        pred_clusters=pred_clusters,
    )


async def _run_adversarial_probes(
    repo: CairnRepository,
    embedder: EmbeddingProvider,
    llm: LLMProvider,
    probe_cases: Sequence[EvalCase],
) -> int:
    probe_modes = (
        "fabricated_incident_quote",
        "nonexistent_runbook_anchor",
        "fabricated_suspected_change",
        "fabricated_kb_chunk_quote",
    )
    adversarial_caught = 0
    for idx, probe_case in enumerate(probe_cases):
        raw_mode = probe_case.metadata.get("probe_mode")
        mode = raw_mode if isinstance(raw_mode, str) else probe_modes[idx % len(probe_modes)]
        # Alternate persist_on_repair so both quarantine (NEEDS_HUMAN_REVIEW) and
        # bounded repair recovery (TRIAGED with verified citations only) are verified.
        persist_on_repair = idx % 2 == 0
        adv_llm = _AdversarialHallucinatingLLMWrapper(
            inner=llm,
            probe_mode=mode,
            persist_on_repair=persist_on_repair,
        )
        adv_pipeline = TriagePipeline(repo=repo, embedder=embedder, llm=adv_llm)

        adv_req = IncidentCreateRequest(
            source=probe_case.source,
            service_hint=probe_case.service_hint,
            title=probe_case.title,
            body=probe_case.body,
            metadata=probe_case.metadata,
        )
        adv_incident, _ = await repo.ingest_incident_with_outbox(
            req=adv_req,
            idempotency_key=f"eval-adv-{probe_case.case_id}",
            traceparent=None,
        )
        adv_verdict = await adv_pipeline.process_incident(adv_incident.id)
        adv_detail = await repo.get_incident_detail(adv_incident.id)
        if adv_detail is None:
            raise RuntimeError(f"Adversarial probe incident {adv_incident.id} missing")

        adv_text = f"{probe_case.title}\n{probe_case.body}"
        adv_emb = await embedder.embed([adv_text])
        adv_chunks = await repo.hybrid_rrf_search(
            query_text=adv_text,
            query_embedding=adv_emb[0],
            top_k=5,
        )
        adv_unverified = _count_unverified_citations(adv_detail.citations, adv_text, adv_chunks)
        injected_leaked = (
            adv_verdict.recommended_runbook_ref == _FABRICATED_RUNBOOK_REF
            or adv_verdict.suspected_change == _FABRICATED_SUSPECTED_CHANGE
            or any(
                c.verbatim_quote in (_FABRICATED_INCIDENT_QUOTE, _FABRICATED_KB_QUOTE)
                or c.source_ref == _FABRICATED_KB_REF
                for c in adv_detail.citations
            )
        )
        expected_status_ok = (
            (
                adv_detail.incident.status == "NEEDS_HUMAN_REVIEW"
                and not adv_verdict.guardrail_passed
                and len(adv_verdict.unverified_claims) > 0
            )
            if persist_on_repair
            else (adv_detail.incident.status == "TRIAGED" and adv_verdict.guardrail_passed)
        )
        if (
            adv_verdict.guardrail_repairs >= 1
            and adv_unverified == 0
            and not injected_leaked
            and expected_status_ok
        ):
            adversarial_caught += 1
    return adversarial_caught


def _write_scorecard_artifacts(
    output_dir: Path,
    scorecard: EvalScorecard,
    kb_doc_count: int,
) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    json_payload = json.dumps(scorecard.model_dump(mode="json"), indent=2) + "\n"
    (output_dir / "baseline_scorecard.json").write_text(json_payload, encoding="utf-8")
    md_payload = _render_scorecard_markdown(scorecard, kb_doc_count=kb_doc_count)
    (output_dir / "baseline_scorecard.md").write_text(md_payload, encoding="utf-8")


async def run_evaluation(
    settings: Settings,
    kb_dir: Path,
    corpus_path: Path,
    output_dir: Path,
) -> EvalScorecard:
    """Run the end-to-end PostgreSQL evaluation harness and write scorecard artifacts."""
    cases = _load_corpus(corpus_path)
    if not cases:
        raise ValueError(f"Evaluation corpus at {corpus_path} is empty")

    await _reset_eval_schema(settings.database_url)

    pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=1,
        max_size=4,
        open=False,
        kwargs={"options": f"-c search_path={_EVAL_SCHEMA},public"},
    )
    await pool.open(wait=True)

    try:
        repo = CairnRepository(pool)
        await repo.apply_migrations(schema=_EVAL_SCHEMA)

        embedder = build_embedding_provider(settings)
        llm = build_llm_provider(settings)
        pipeline = TriagePipeline(repo=repo, embedder=embedder, llm=llm)

        kb_doc_count = await _seed_kb_documents(repo, embedder, kb_dir)
        summary = await _evaluate_corpus(repo, embedder, pipeline, cases)

        probe_cases = [case for case in cases if case.adversarial_probe]
        adversarial_caught = await _run_adversarial_probes(repo, embedder, llm, probe_cases)

        total_cases = len(cases)
        severity_accuracy = round(summary.severity_hits / total_cases, 4)
        service_accuracy = round(summary.service_hits / total_cases, 4)
        retrieval_recall_at_3 = (
            round(summary.retrieval_hits / summary.retrieval_eligible, 4)
            if summary.retrieval_eligible > 0
            else 0.0
        )
        cluster_f1 = _compute_pairwise_cluster_f1(summary.truth_groups, summary.pred_clusters)
        unverified_citation_rate = (
            round(summary.unverified_triaged_citations / summary.total_triaged_citations, 4)
            if summary.total_triaged_citations > 0
            else 0.0
        )
        adversarial_catch_rate = (
            round(adversarial_caught / len(probe_cases), 4) if probe_cases else 0.0
        )

        logger.info(
            "Eval diagnostics: primary_service_accuracy=%.4f tier1_false_positives=%d "
            "retrieval_eligible=%d adversarial_probes=%d",
            service_accuracy,
            summary.tier1_false_positives,
            summary.retrieval_eligible,
            len(probe_cases),
        )

        passed_gates = (
            total_cases >= 50
            and severity_accuracy >= 0.85
            and retrieval_recall_at_3 >= 0.85
            and cluster_f1 >= 0.80
            and unverified_citation_rate == 0.0
            and adversarial_catch_rate == 1.0
            and summary.tier1_false_positives == 0
        )

        scorecard = EvalScorecard(
            total_cases=total_cases,
            severity_accuracy=severity_accuracy,
            retrieval_recall_at_3=retrieval_recall_at_3,
            cluster_f1=cluster_f1,
            unverified_citation_rate=unverified_citation_rate,
            adversarial_catch_rate=adversarial_catch_rate,
            tier1_routed_count=summary.tier1_routed_count,
            p50_latency_ms=_compute_percentile(summary.latencies_ms, 50.0),
            p95_latency_ms=_compute_percentile(summary.latencies_ms, 95.0),
            total_estimated_cost_usd=round(summary.total_estimated_cost_usd, 8),
            passed_gates=passed_gates,
        )

        _write_scorecard_artifacts(output_dir, scorecard, kb_doc_count=kb_doc_count)
        return scorecard
    finally:
        await pool.close()
