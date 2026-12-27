"""NATS JetStream pull consumer triage worker (`cairn-worker`)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

import nats
from nats.errors import TimeoutError as NatsTimeoutError
from nats.js.api import AckPolicy, ConsumerConfig, RetentionPolicy, StreamConfig
from nats.js.errors import NotFoundError
from opentelemetry import trace

from cairn.config import Settings
from cairn.relay.service import start_probe_server
from cairn.store.repository import CairnRepository
from cairn.telemetry import extract_parent_context
from cairn.triage.pipeline import TriagePipeline

logger = logging.getLogger(__name__)
_TRACER = trace.get_tracer("cairn.worker")

INCIDENTS_STREAM = "CAIRN_INCIDENTS"
INCIDENTS_SUBJECT = "incidents.triage"
DLQ_STREAM = "CAIRN_DLQ"
DLQ_SUBJECT = "incidents.dlq"
CONSUMER_NAME = "cairn-triage-workers"

DUPLICATE_WINDOW_SECONDS = 120.0
ACK_WAIT_SECONDS = 30.0
MAX_DELIVER = 3
MAX_ACK_PENDING = 64


async def _ensure_stream(js: Any, config: StreamConfig) -> None:
    try:
        await js.stream_info(config.name)
    except NotFoundError:
        await js.add_stream(config=config)


class TriageWorker:
    """Pulls incident tasks from NATS JetStream and executes TriagePipeline."""

    def __init__(
        self,
        settings: Settings,
        repo: CairnRepository,
        pipeline: TriagePipeline,
        *,
        nak_backoff_base_s: float = 1.0,
    ) -> None:
        self._settings = settings
        self._repo = repo
        self._pipeline = pipeline
        self._nak_backoff_base_s = nak_backoff_base_s
        self._nc: Any | None = None

    async def ensure_streams(self, js: Any) -> None:
        """Ensure CAIRN_INCIDENTS (WorkQueue) and CAIRN_DLQ (Limits) streams exist."""
        await _ensure_stream(
            js,
            StreamConfig(
                name=INCIDENTS_STREAM,
                subjects=[INCIDENTS_SUBJECT],
                retention=RetentionPolicy.WORK_QUEUE,
                duplicate_window=DUPLICATE_WINDOW_SECONDS,
            ),
        )
        await _ensure_stream(
            js,
            StreamConfig(
                name=DLQ_STREAM,
                subjects=[DLQ_SUBJECT],
                retention=RetentionPolicy.LIMITS,
            ),
        )

    async def is_ready(self) -> bool:
        """Verify both PostgreSQL and NATS connectivity."""
        if self._nc is None or not self._nc.is_connected:
            return False
        return await self._repo.ping()

    async def _publish_dlq(
        self,
        js: Any,
        *,
        incident_id: UUID | None,
        error: Exception,
        num_delivered: int,
        original_subject: str,
        traceparent: str | None,
        raw_payload: str | None = None,
    ) -> None:
        dlq_body: dict[str, Any] = {
            "incident_id": str(incident_id) if incident_id is not None else None,
            "error": str(error),
            "error_type": type(error).__name__,
            "num_delivered": num_delivered,
            "original_subject": original_subject,
            "failed_at": datetime.now(UTC).isoformat(),
        }
        if raw_payload is not None:
            dlq_body["raw_payload"] = raw_payload

        headers: dict[str, str] = {}
        if traceparent:
            headers["traceparent"] = traceparent

        await js.publish(
            DLQ_SUBJECT,
            json.dumps(dlq_body).encode("utf-8"),
            headers=headers or None,
        )

    async def _handle_message(self, msg: Any, js: Any) -> None:
        raw_headers = getattr(msg, "headers", None)
        traceparent: str | None = None
        if isinstance(raw_headers, dict):
            tp = raw_headers.get("traceparent")
            if isinstance(tp, str) and tp:
                traceparent = tp

        num_delivered = 1
        with contextlib.suppress(Exception):
            metadata = msg.metadata
            if metadata is not None and metadata.num_delivered is not None:
                num_delivered = int(metadata.num_delivered)

        parent_ctx = extract_parent_context(traceparent)
        with _TRACER.start_as_current_span(
            "worker.process_message",
            context=parent_ctx,
        ) as span:
            span.set_attribute("messaging.nats.num_delivered", num_delivered)
            incident_id: UUID | None = None
            try:
                decoded = msg.data.decode("utf-8")
                payload = json.loads(decoded)
                if not isinstance(payload, dict) or "incident_id" not in payload:
                    raise ValueError("Missing incident_id in JetStream message payload")
                incident_id = UUID(str(payload["incident_id"]))
                span.set_attribute("cairn.incident_id", str(incident_id))

                incident = await self._repo.get_incident_for_processing(incident_id)
                if incident is not None and incident.status in (
                    "TRIAGED",
                    "NEEDS_HUMAN_REVIEW",
                    "FAILED",
                ):
                    span.set_attribute("cairn.skipped_terminal", True)
                    await msg.ack()
                    return

                await self._pipeline.process_incident(incident_id)
                await msg.ack()
            except Exception as exc:
                span.record_exception(exc)
                if num_delivered >= MAX_DELIVER:
                    logger.error(
                        "Exhausted MaxDeliver=%d for incident %s; routing to DLQ",
                        MAX_DELIVER,
                        incident_id,
                        exc_info=True,
                    )
                    await self._publish_dlq(
                        js,
                        incident_id=incident_id,
                        error=exc,
                        num_delivered=num_delivered,
                        original_subject=str(getattr(msg, "subject", INCIDENTS_SUBJECT)),
                        traceparent=traceparent,
                        raw_payload=(
                            msg.data.decode("utf-8", errors="replace")
                            if incident_id is None
                            else None
                        ),
                    )
                    if incident_id is not None:
                        await self._repo.mark_incident_failed(
                            incident_id,
                            f"{type(exc).__name__}: {exc}",
                        )
                    await msg.ack()
                else:
                    delay = self._nak_backoff_base_s * (2 ** max(num_delivered - 1, 0))
                    logger.warning(
                        "Attempt %d/%d failed for incident %s; nak(delay=%.2fs)",
                        num_delivered,
                        MAX_DELIVER,
                        incident_id,
                        delay,
                        exc_info=True,
                    )
                    await msg.nak(delay=delay)

    async def run_forever(
        self,
        stop_event: asyncio.Event,
        batch_size: int = 8,
        fetch_timeout_s: float = 1.0,
    ) -> None:
        """Connect to NATS JetStream, pull messages, and serve HTTP health/readiness probes."""
        probe_server: asyncio.Server | None = None
        try:
            if self._settings.worker_probe_port > 0:
                probe_server = await start_probe_server(
                    port=self._settings.worker_probe_port,
                    check_ready=self.is_ready,
                )

            self._nc = await nats.connect(self._settings.nats_url)
            js = self._nc.jetstream()
            await self.ensure_streams(js)
            psub = await js.pull_subscribe(
                INCIDENTS_SUBJECT,
                durable=CONSUMER_NAME,
                stream=INCIDENTS_STREAM,
                config=ConsumerConfig(
                    durable_name=CONSUMER_NAME,
                    ack_policy=AckPolicy.EXPLICIT,
                    ack_wait=ACK_WAIT_SECONDS,
                    max_deliver=MAX_DELIVER,
                    max_ack_pending=MAX_ACK_PENDING,
                ),
            )

            while not stop_event.is_set():
                try:
                    msgs = await psub.fetch(batch=batch_size, timeout=fetch_timeout_s)
                except (NatsTimeoutError, TimeoutError):
                    continue

                for msg in msgs:
                    await self._handle_message(msg, js)
        finally:
            if probe_server is not None:
                probe_server.close()
                await probe_server.wait_closed()
            if self._nc is not None:
                with contextlib.suppress(Exception):
                    await self._nc.close()
                self._nc = None
