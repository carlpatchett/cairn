"""End-to-end integration tests with real PostgreSQL 16 (pgvector) and real NATS JetStream."""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
from typing import Any
from uuid import UUID

import httpx
import nats
import pytest
from nats.js.errors import NotFoundError
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from psycopg_pool import AsyncConnectionPool

from cairn.api.app import create_app
from cairn.config import Settings
from cairn.embeddings import OfflineDeterministicEmbedder
from cairn.llm.providers import RuleBackedReplayLLMProvider
from cairn.relay.service import OutboxRelay
from cairn.store.repository import CairnRepository
from cairn.triage.pipeline import TriagePipeline
from cairn.worker.service import (
    DLQ_STREAM,
    DLQ_SUBJECT,
    INCIDENTS_STREAM,
    TriageWorker,
)

_SAMPLE_RUNBOOK_MD = """# Checkout API Connection Pool Exhaustion

## Symptoms
Error rate spikes with 503 responses and `connection pool exhausted` errors in checkout-api logs.

## Mitigation
Scale PgBouncer pool size and roll back the offending checkout-api release immediately.
"""


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


async def _reset_nats_streams(nats_url: str) -> None:
    nc = await nats.connect(nats_url)
    try:
        js = nc.jetstream()
        for stream_name in (INCIDENTS_STREAM, DLQ_STREAM):
            with contextlib.suppress(NotFoundError):
                await js.delete_stream(stream_name)
    finally:
        await nc.close()


async def _wait_for_incident_status(
    client: httpx.AsyncClient,
    incident_id: str,
    target_statuses: set[str],
    timeout_s: float = 10.0,
) -> dict[str, Any]:
    deadline = asyncio.get_running_loop().time() + timeout_s
    last_body: dict[str, Any] = {}
    while asyncio.get_running_loop().time() < deadline:
        resp = await client.get(f"/v1/incidents/{incident_id}")
        assert resp.status_code == 200
        raw_body = resp.json()
        assert isinstance(raw_body, dict)
        last_body = raw_body
        if last_body["incident"]["status"] in target_statuses:
            return last_body
        await asyncio.sleep(0.05)
    raise AssertionError(
        f"Timed out waiting for incident {incident_id} to reach {target_statuses}; "
        f"last body={last_body}"
    )


def _attach_in_memory_exporter() -> InMemorySpanExporter:
    exporter = InMemorySpanExporter()
    provider = trace.get_tracer_provider()
    if isinstance(provider, TracerProvider):
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        new_provider = TracerProvider()
        new_provider.add_span_processor(SimpleSpanProcessor(exporter))
        trace.set_tracer_provider(new_provider)
    return exporter


@pytest.mark.asyncio
async def test_full_end_to_end_pipeline_and_trace_propagation(
    repo: CairnRepository,
    pg_pool: AsyncConnectionPool[Any],
) -> None:
    """KB ingest -> incident ingest (idempotent) -> relay -> NATS -> worker -> TRIAGED + OTel."""
    settings = Settings(
        api_token=None,
        relay_probe_port=0,
        worker_probe_port=0,
    )
    await _reset_nats_streams(settings.nats_url)

    exporter = _attach_in_memory_exporter()
    embedder = OfflineDeterministicEmbedder(dim=settings.embed_dim)
    app = create_app(settings=settings, repo=repo, embedder=embedder)

    pipeline = TriagePipeline(
        repo=repo,
        embedder=embedder,
        llm=RuleBackedReplayLLMProvider(),
    )
    relay = OutboxRelay(settings=settings, repo=repo)
    worker = TriageWorker(settings=settings, repo=repo, pipeline=pipeline)

    stop_event = asyncio.Event()
    worker_task = asyncio.create_task(worker.run_forever(stop_event, fetch_timeout_s=0.2))

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            # 1. Ingest KB runbook
            kb_resp = await client.post(
                "/v1/kb/documents",
                json={
                    "slug": "checkout-api-pool-runbook",
                    "doc_type": "runbook",
                    "service": "checkout-api",
                    "title": "Checkout API Connection Pool Exhaustion",
                    "raw_markdown": _SAMPLE_RUNBOOK_MD,
                },
            )
            assert kb_resp.status_code == 200
            kb_data = kb_resp.json()
            assert kb_data["slug"] == "checkout-api-pool-runbook"
            assert kb_data["chunks_indexed"] >= 2

            # 2. Ingest incident with Idempotency-Key
            incident_payload = {
                "source": "alertmanager",
                "service_hint": "checkout-api",
                "title": "checkout-api 503 spike after release v2.14.0",
                "body": (
                    "Production alert: checkout-api reporting connection pool exhausted "
                    "with 503 errors affecting 40% of requests after release v2.14.0."
                ),
            }
            first_resp = await client.post(
                "/v1/incidents",
                json=incident_payload,
                headers={"Idempotency-Key": "idem-e2e-001"},
            )
            assert first_resp.status_code == 202
            first_data = first_resp.json()
            incident_id = first_data["id"]
            assert first_resp.headers["location"] == f"/v1/incidents/{incident_id}"
            assert first_data["location"] == f"/v1/incidents/{incident_id}"

            # 3. Replay with same Idempotency-Key returns same ID and only 1 outbox row
            replay_resp = await client.post(
                "/v1/incidents",
                json=incident_payload,
                headers={"Idempotency-Key": "idem-e2e-001"},
            )
            assert replay_resp.status_code == 202
            assert replay_resp.json()["id"] == incident_id

            async with pg_pool.connection() as conn:
                cur = await conn.execute(
                    "SELECT count(*) FROM outbox_events WHERE aggregate_id = %s",
                    (UUID(incident_id),),
                )
                row = await cur.fetchone()
                assert row is not None and row[0] == 1

            # 4. Relay publishes to NATS JetStream
            published = await relay.run_once()
            assert published == 1

            # 5. Worker completes triage
            detail = await _wait_for_incident_status(client, incident_id, {"TRIAGED"})
            verdict = detail["triage_verdict"]
            assert verdict is not None
            assert verdict["severity"] == "SEV-2"
            assert verdict["primary_service"] == "checkout-api"
            assert verdict["guardrail_passed"] is True
            assert verdict["recommended_runbook_ref"] is not None
            assert verdict["recommended_runbook_ref"].startswith("checkout-api-pool-runbook#")
            assert len(detail["citations"]) >= 1

            # 6. Verify W3C trace_id propagation across API -> Outbox -> NATS -> Worker
            spans = exporter.get_finished_spans()
            api_spans = [
                s
                for s in spans
                if s.name == "api.ingest_incident"
                and s.attributes is not None
                and s.attributes.get("cairn.incident_id") == incident_id
            ]
            worker_spans = [
                s
                for s in spans
                if s.name == "worker.process_message"
                and s.attributes is not None
                and s.attributes.get("cairn.incident_id") == incident_id
            ]
            assert api_spans, f"Missing API span; captured={[s.name for s in spans]}"
            assert worker_spans, f"Missing Worker span; captured={[s.name for s in spans]}"
            assert api_spans[0].context is not None
            assert worker_spans[0].context is not None
            assert api_spans[0].context.trace_id == worker_spans[0].context.trace_id
    finally:
        stop_event.set()
        await worker_task
        await relay.close()


@pytest.mark.asyncio
async def test_broker_outage_resilience_and_probe_endpoints(
    repo: CairnRepository,
    pg_pool: AsyncConnectionPool[Any],
) -> None:
    """cairn-api stays ready and buffers incidents while relay is stopped; relay drains on start."""
    relay_port = _free_port()
    worker_port = _free_port()
    settings = Settings(
        api_token=None,
        relay_probe_port=relay_port,
        worker_probe_port=worker_port,
    )
    await _reset_nats_streams(settings.nats_url)

    embedder = OfflineDeterministicEmbedder(dim=settings.embed_dim)
    app = create_app(settings=settings, repo=repo, embedder=embedder)

    # Relay is NOT running yet; cairn-api has no NATS connection.
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        ready_resp = await client.get("/readyz")
        assert ready_resp.status_code == 200

        ingest_resp = await client.post(
            "/v1/incidents",
            json={
                "source": "slack",
                "service_hint": "payments-webhook",
                "title": "payments-webhook 502 timeout spike",
                "body": "payments-webhook experiencing 502 timeouts on partner callbacks.",
            },
        )
        assert ingest_resp.status_code == 202
        incident_id = ingest_resp.json()["id"]

        # Confirm event is durably buffered in outbox_events unpublished
        async with pg_pool.connection() as conn:
            cur = await conn.execute(
                "SELECT count(*) FROM outbox_events "
                "WHERE aggregate_id = %s AND published_at IS NULL",
                (UUID(incident_id),),
            )
            row = await cur.fetchone()
            assert row is not None and row[0] == 1

        # Now start relay and worker
        pipeline = TriagePipeline(
            repo=repo,
            embedder=embedder,
            llm=RuleBackedReplayLLMProvider(),
        )
        relay = OutboxRelay(settings=settings, repo=repo)
        worker = TriageWorker(settings=settings, repo=repo, pipeline=pipeline)

        stop_event = asyncio.Event()
        relay_task = asyncio.create_task(relay.run_forever(stop_event, poll_interval_s=0.1))
        worker_task = asyncio.create_task(worker.run_forever(stop_event, fetch_timeout_s=0.2))

        try:
            detail = await _wait_for_incident_status(client, incident_id, {"TRIAGED"})
            assert detail["incident"]["status"] == "TRIAGED"

            # Verify outbox row is marked published
            async with pg_pool.connection() as conn:
                cur = await conn.execute(
                    "SELECT published_at FROM outbox_events WHERE aggregate_id = %s",
                    (UUID(incident_id),),
                )
                row = await cur.fetchone()
                assert row is not None and row[0] is not None

            # Verify relay & worker HTTP probes respond 200 OK
            async with httpx.AsyncClient() as probe_client:
                for port in (relay_port, worker_port):
                    hz = await probe_client.get(f"http://127.0.0.1:{port}/healthz")
                    rz = await probe_client.get(f"http://127.0.0.1:{port}/readyz")
                    assert hz.status_code == 200
                    assert rz.status_code == 200
        finally:
            stop_event.set()
            await asyncio.gather(relay_task, worker_task)


class _AlwaysFailingPipeline(TriagePipeline):
    """Poison-pill pipeline stub that always fails."""

    async def process_incident(self, incident_id: UUID) -> Any:
        raise RuntimeError(f"synthetic poison pill for {incident_id}")


@pytest.mark.asyncio
async def test_poison_pill_exhausts_max_deliver_and_routes_to_dlq(
    repo: CairnRepository,
) -> None:
    """Failing pipeline exhausts MaxDeliver=3, publishes to CAIRN_DLQ, and marks FAILED."""
    settings = Settings(
        api_token=None,
        relay_probe_port=0,
        worker_probe_port=0,
    )
    await _reset_nats_streams(settings.nats_url)

    embedder = OfflineDeterministicEmbedder(dim=settings.embed_dim)
    app = create_app(settings=settings, repo=repo, embedder=embedder)

    failing_pipeline = _AlwaysFailingPipeline(
        repo=repo,
        embedder=embedder,
        llm=RuleBackedReplayLLMProvider(),
    )
    relay = OutboxRelay(settings=settings, repo=repo)
    worker = TriageWorker(
        settings=settings,
        repo=repo,
        pipeline=failing_pipeline,
        nak_backoff_base_s=0.05,
    )

    stop_event = asyncio.Event()
    worker_task = asyncio.create_task(worker.run_forever(stop_event, fetch_timeout_s=0.2))

    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://testserver",
        ) as client:
            resp = await client.post(
                "/v1/incidents",
                json={
                    "source": "api",
                    "service_hint": "auth-token-service",
                    "title": "Poison pill test incident",
                    "body": "auth-token-service failing with synthetic poison pill.",
                },
            )
            assert resp.status_code == 202
            incident_id = resp.json()["id"]

            published = await relay.run_once()
            assert published == 1

            detail = await _wait_for_incident_status(
                client, incident_id, {"FAILED"}, timeout_s=10.0
            )
            assert detail["incident"]["status"] == "FAILED"
            assert detail["incident"]["error_message"] is not None
            assert "synthetic poison pill" in detail["incident"]["error_message"]

        # Verify DLQ message landed in CAIRN_DLQ (incidents.dlq)
        nc = await nats.connect(settings.nats_url)
        try:
            js = nc.jetstream()
            info = await js.stream_info(DLQ_STREAM)
            assert info.state.messages >= 1
            raw_msg = await js.get_last_msg(DLQ_STREAM, DLQ_SUBJECT)
            assert raw_msg.data is not None
            dlq_body = json.loads(raw_msg.data.decode("utf-8"))
            assert dlq_body["incident_id"] == incident_id
            assert dlq_body["num_delivered"] == 3
            assert "synthetic poison pill" in dlq_body["error"]
        finally:
            await nc.close()
    finally:
        stop_event.set()
        await worker_task
        await relay.close()
