"""Pure unit tests for Cairn evaluation harness metric, parsing, and rendering helpers."""

from __future__ import annotations

from pathlib import Path
from uuid import UUID

import pytest

from cairn.eval.harness import (
    EvalScorecard,
    _compute_pairwise_cluster_f1,
    _compute_percentile,
    _count_unverified_citations,
    _load_corpus,
    _render_scorecard_markdown,
)
from cairn.ids import new_uuid7
from cairn.models import RetrievedKBChunk, VerifiedCitation


def test_compute_pairwise_cluster_f1_handles_exact_partial_none_and_singletons() -> None:
    c1, c2, c3, c4 = new_uuid7(), new_uuid7(), new_uuid7(), new_uuid7()

    # Exact clustering of two pairs + one singleton
    assert (
        _compute_pairwise_cluster_f1(
            ["g1", "g1", "g2", "g2", "solo"],
            [c1, c1, c2, c2, c3],
        )
        == 1.0
    )

    # All singletons with distinct predicted clusters -> exact match (1.0)
    assert _compute_pairwise_cluster_f1(["s1", "s2", "s3"], [c1, c2, c3]) == 1.0

    # All singletons with a false merge -> 0.0 (tp=0, fp=1, fn=0)
    assert _compute_pairwise_cluster_f1(["s1", "s2", "s3"], [c1, c1, c2]) == 0.0

    # None cluster IDs never match each other (prevents false positive merges on None == None)
    assert _compute_pairwise_cluster_f1(["s1", "s2"], [None, None]) == 1.0
    assert _compute_pairwise_cluster_f1(["g1", "g1"], [None, None]) == 0.0

    # Partial recall with zero false positives: 1 of 2 true pairs matched -> P=1.0, R=0.5, F1=0.6667
    assert (
        _compute_pairwise_cluster_f1(
            ["g1", "g1", "g2", "g2"],
            [c1, c1, c2, c4],
        )
        == 0.6667
    )

    # Fewer than 2 items
    assert _compute_pairwise_cluster_f1(["only"], [c1]) == 1.0
    assert _compute_pairwise_cluster_f1([], []) == 1.0


def test_compute_percentile_handles_empty_single_and_ordered_values() -> None:
    assert _compute_percentile([], 50.0) == 0.0
    assert _compute_percentile([12.3456], 95.0) == 12.346
    values = [10.0, 2.0, 8.0, 4.0, 6.0, 1.0, 9.0, 3.0, 7.0, 5.0]
    assert _compute_percentile(values, 50.0) == 5.0
    assert _compute_percentile(values, 95.0) == 10.0


def test_count_unverified_citations_checks_incident_body_and_kb_chunk() -> None:
    incident_text = "checkout-api 503 spike\nPgBouncer   connection\npool exhausted on orders."
    chunk = RetrievedKBChunk(
        chunk_id=new_uuid7(),
        document_id=new_uuid7(),
        doc_slug="runbook-checkout-api-db-pool",
        doc_type="runbook",
        service="checkout-api",
        section_anchor="mitigation",
        heading="Mitigation",
        content="Raise PGBOUNCER_DEFAULT_POOL_SIZE from 60 to 90 when CPU < 70%.",
        rrf_score=0.032,
    )

    valid_citations = [
        VerifiedCitation(
            field_name="severity",
            source_kind="incident_body",
            source_ref="incident_body",
            verbatim_quote="PgBouncer connection pool exhausted",
            char_start=23,
            char_end=60,
        ),
        VerifiedCitation(
            field_name="recommended_runbook_ref",
            source_kind="kb_chunk",
            source_ref="runbook-checkout-api-db-pool#mitigation",
            verbatim_quote="Raise PGBOUNCER_DEFAULT_POOL_SIZE from 60 to 90",
            char_start=0,
            char_end=47,
        ),
    ]
    assert _count_unverified_citations(valid_citations, incident_text, [chunk]) == 0

    invalid_citations = [
        # Missing incident quote
        VerifiedCitation(
            field_name="severity",
            source_kind="incident_body",
            source_ref="incident_body",
            verbatim_quote="totally fabricated incident quote",
            char_start=0,
            char_end=10,
        ),
        # Unknown KB anchor
        VerifiedCitation(
            field_name="recommended_runbook_ref",
            source_kind="kb_chunk",
            source_ref="runbook-checkout-api-db-pool#nonexistent",
            verbatim_quote="Raise PGBOUNCER_DEFAULT_POOL_SIZE",
            char_start=0,
            char_end=10,
        ),
        # Known KB anchor but fabricated quote
        VerifiedCitation(
            field_name="recommended_runbook_ref",
            source_kind="kb_chunk",
            source_ref="runbook-checkout-api-db-pool#mitigation",
            verbatim_quote="drop database production",
            char_start=0,
            char_end=10,
        ),
    ]
    assert _count_unverified_citations(invalid_citations, incident_text, [chunk]) == 3


def test_load_corpus_parses_valid_jsonl_and_reports_invalid_line(tmp_path: Path) -> None:
    valid_path = tmp_path / "valid.jsonl"
    valid_path.write_text(
        "\n"
        '{"case_id":"inc-1","title":"t1","body":"b1","expected_severity":"SEV-2",'
        '"expected_primary_service":"checkout-api","cluster_group":"g1"}\n'
        "   \n"
        '{"case_id":"inc-2","title":"t2","body":"b2","expected_severity":"SEV-4",'
        '"expected_primary_service":"checkout-api","cluster_group":"g2","expected_tier1":true}\n',
        encoding="utf-8",
    )
    cases = _load_corpus(valid_path)
    assert [c.case_id for c in cases] == ["inc-1", "inc-2"]
    assert cases[1].expected_tier1 is True

    invalid_path = tmp_path / "invalid.jsonl"
    invalid_path.write_text(
        '{"case_id":"inc-1","title":"t1","body":"b1","expected_severity":"SEV-2",'
        '"expected_primary_service":"checkout-api","cluster_group":"g1"}\n'
        '{"case_id":"inc-bad","expected_severity":"INVALID"}\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match=r"invalid\.jsonl:2"):
        _load_corpus(invalid_path)


def test_render_scorecard_markdown_reflects_pass_and_fail_statuses() -> None:
    passing = EvalScorecard(
        total_cases=54,
        severity_accuracy=0.9444,
        retrieval_recall_at_3=1.0,
        cluster_f1=0.8571,
        unverified_citation_rate=0.0,
        adversarial_catch_rate=1.0,
        tier1_routed_count=6,
        p50_latency_ms=7.5,
        p95_latency_ms=16.2,
        total_estimated_cost_usd=0.0,
        passed_gates=True,
    )
    md_pass = _render_scorecard_markdown(passing, kb_doc_count=12)
    assert "**Overall CI Gate Status:** **PASS**" in md_pass
    assert "| Severity Accuracy | `0.9444` | `>= 0.8500` | **PASS** |" in md_pass
    assert "**FAIL**" not in md_pass

    failing = passing.model_copy(
        update={
            "severity_accuracy": 0.72,
            "adversarial_catch_rate": 0.0,
            "passed_gates": False,
        }
    )
    md_fail = _render_scorecard_markdown(failing, kb_doc_count=12)
    assert "**Overall CI Gate Status:** **FAIL**" in md_fail
    assert "| Severity Accuracy | `0.7200` | `>= 0.8500` | **FAIL** |" in md_fail
    assert "| Adversarial Catch Rate | `0.0000` | `== 1.0000` | **FAIL** |" in md_fail

    # Keep UUID imported for strict mypy check on typing if needed
    assert isinstance(new_uuid7(), UUID)
