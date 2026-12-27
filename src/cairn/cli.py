"""CLI console entrypoints for Cairn services and operational tools."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import re
import signal
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import uvicorn
from psycopg_pool import AsyncConnectionPool

from cairn.api.app import create_app
from cairn.config import Settings
from cairn.embeddings import build_embedding_provider
from cairn.eval.harness import run_evaluation
from cairn.kb_chunker import chunk_markdown
from cairn.llm.providers import build_llm_provider
from cairn.models import DocType
from cairn.relay.service import OutboxRelay
from cairn.store.repository import CairnRepository
from cairn.telemetry import configure_telemetry
from cairn.triage.pipeline import TriagePipeline
from cairn.worker.service import TriageWorker

logger = logging.getLogger(__name__)
_H1_RE = re.compile(r"^#\s+(.+?)\s*$", re.MULTILINE)
_SERVICE_META_RE = re.compile(r"^\s*service\s*:\s*([a-z0-9_-]+)\s*$", re.IGNORECASE | re.MULTILINE)


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop_event.set)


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


def run_api() -> None:
    """Start the FastAPI control plane (`cairn-api`)."""
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    configure_telemetry("cairn-api", settings.otlp_endpoint or None)
    app = create_app(settings)
    uvicorn.run(app, host=settings.api_host, port=settings.api_port)


async def _run_relay_async(settings: Settings) -> None:
    pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=1,
        max_size=4,
        open=False,
    )
    await pool.open(wait=True)
    try:
        repo = CairnRepository(pool)
        await repo.apply_migrations(schema="public")
        relay = OutboxRelay(settings=settings, repo=repo)
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)
        await relay.run_forever(stop_event)
    finally:
        await pool.close()


def run_relay() -> None:
    """Start the PostgreSQL outbox relay (`cairn-relay`)."""
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    configure_telemetry("cairn-relay", settings.otlp_endpoint or None)
    asyncio.run(_run_relay_async(settings))


async def _run_worker_async(settings: Settings) -> None:
    pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=1,
        max_size=8,
        open=False,
    )
    await pool.open(wait=True)
    try:
        repo = CairnRepository(pool)
        await repo.apply_migrations(schema="public")
        embedder = build_embedding_provider(settings)
        llm = build_llm_provider(settings)
        pipeline = TriagePipeline(repo=repo, embedder=embedder, llm=llm)
        worker = TriageWorker(settings=settings, repo=repo, pipeline=pipeline)
        stop_event = asyncio.Event()
        _install_signal_handlers(stop_event)
        await worker.run_forever(stop_event)
    finally:
        await pool.close()


def run_worker() -> None:
    """Start the NATS JetStream triage worker (`cairn-worker`)."""
    logging.basicConfig(level=logging.INFO)
    settings = Settings()
    configure_telemetry("cairn-worker", settings.otlp_endpoint or None)
    asyncio.run(_run_worker_async(settings))


async def _run_seed_async(settings: Settings, kb_dir: Path) -> int:
    pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=1,
        max_size=4,
        open=False,
    )
    await pool.open(wait=True)
    try:
        repo = CairnRepository(pool)
        await repo.apply_migrations(schema="public")
        embedder = build_embedding_provider(settings)

        if not kb_dir.exists():
            logger.warning("KB directory %s does not exist; seeded 0 documents.", kb_dir)
            return 0

        seeded = 0
        for md_path in sorted(kb_dir.glob("*.md")):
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
            seeded += 1
        logger.info("Seeded %d KB documents from %s", seeded, kb_dir)
        return seeded
    finally:
        await pool.close()


def run_seed(argv: Sequence[str] | None = None) -> None:
    """Apply migrations and seed markdown runbooks/postmortems into PostgreSQL."""
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(prog="cairn-seed")
    parser.add_argument(
        "--kb-dir",
        type=Path,
        default=Path("eval/kb"),
        help="Directory containing markdown runbooks and postmortems.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    settings = Settings()
    asyncio.run(_run_seed_async(settings, args.kb_dir))


def run_eval(argv: Sequence[str] | None = None) -> None:
    """Run the PostgreSQL CI evaluation harness (`cairn-eval`) and enforce quality gates."""
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(prog="cairn-eval")
    parser.add_argument(
        "--kb-dir",
        type=Path,
        default=Path("eval/kb"),
        help="Directory containing markdown runbooks and postmortems.",
    )
    parser.add_argument(
        "--corpus",
        type=Path,
        default=Path("eval/corpus/incidents.jsonl"),
        help="Path to the labeled JSONL evaluation corpus.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("eval/results"),
        help="Output directory for baseline_scorecard.json and baseline_scorecard.md.",
    )
    args = parser.parse_args(list(argv) if argv is not None else None)
    settings = Settings()
    scorecard = asyncio.run(
        run_evaluation(
            settings=settings,
            kb_dir=args.kb_dir,
            corpus_path=args.corpus,
            output_dir=args.output_dir,
        )
    )
    logger.info(
        "Cairn eval finished: cases=%d severity=%.4f recall@3=%.4f cluster_f1=%.4f "
        "unverified=%.4f adversarial=%.4f tier1=%d passed=%s",
        scorecard.total_cases,
        scorecard.severity_accuracy,
        scorecard.retrieval_recall_at_3,
        scorecard.cluster_f1,
        scorecard.unverified_citation_rate,
        scorecard.adversarial_catch_rate,
        scorecard.tier1_routed_count,
        scorecard.passed_gates,
    )
    if not scorecard.passed_gates:
        sys.exit(1)
