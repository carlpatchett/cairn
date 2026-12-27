"""Integration tests for the PostgreSQL CI evaluation harness (`cairn-eval`)."""

from __future__ import annotations

from pathlib import Path

import pytest

from cairn.config import Settings
from cairn.eval.harness import run_evaluation


@pytest.mark.asyncio
async def test_offline_eval_harness_passes_all_ci_gates(tmp_path: Path) -> None:
    scorecard = await run_evaluation(
        settings=Settings(),
        kb_dir=Path("eval/kb"),
        corpus_path=Path("eval/corpus/incidents.jsonl"),
        output_dir=tmp_path,
    )
    assert scorecard.total_cases >= 50
    assert scorecard.severity_accuracy >= 0.85
    assert scorecard.retrieval_recall_at_3 >= 0.85
    assert scorecard.cluster_f1 >= 0.80
    assert scorecard.unverified_citation_rate == 0.0
    assert scorecard.adversarial_catch_rate == 1.0
    assert scorecard.passed_gates is True
    assert (tmp_path / "baseline_scorecard.json").exists()
    assert (tmp_path / "baseline_scorecard.md").exists()
