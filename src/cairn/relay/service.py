"""PostgreSQL LISTEN + SKIP LOCKED transactional outbox relay (`cairn-relay`)."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

import nats
import psycopg
from nats.js.api import RetentionPolicy, StreamConfig
from nats.js.errors import NotFoundError
from opentelemetry import trace

from cairn.config import Settings
from cairn.store.repository import CairnRepository
from cairn.telemetry import extract_parent_context

logger = logging.getLogger(__name__)
_TRACER = trace.get_tracer("cairn.relay")

_INCIDENTS_STREAM = "CAIRN_INCIDENTS"
_INCIDENTS_SUBJECT = "incidents.triage"
_DUPLICATE_WINDOW_SECONDS = 120.0


async def start_probe_server(
    port: int,
    check_ready: Callable[[], Awaitable[bool]],
    host: str = "0.0.0.0",
) -> asyncio.Server:
    """Start a lightweight async HTTP/1.1 /healthz and /readyz probe server."""

    async def _handle_client(
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        try:
            raw_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            if not raw_line:
                return
            request_line = raw_line.decode("latin-1", errors="replace").strip()
            parts = request_line.split(" ")
            path = parts[1].split("?", 1)[0] if len(parts) >= 2 else "/"

            # Drain remaining request headers (bounded)
            for _ in range(32):
                header_line = await asyncio.wait_for(reader.readline(), timeout=1.0)
                if not header_line or header_line in (b"\r\n", b"\n"):
                    break

            if path == "/healthz":
                status_line = "200 OK"
                payload = b'{"status":"ok"}'
            elif path == "/readyz":
                ready = False
                with contextlib.suppress(Exception):
                    ready = await check_ready()
                if ready:
                    status_line = "200 OK"
                    payload = b'{"status":"ready"}'
                else:
                    status_line = "503 Service Unavailable"
                    payload = b'{"status":"not_ready"}'
            else:
                status_line = "404 Not Found"
                payload = b'{"status":"not_found"}'

            response = (
                f"HTTP/1.1 {status_line}\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\n"
                "Connection: close\r\n"
                "\r\n"
            ).encode("ascii") + payload
            writer.write(response)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    return await asyncio.start_server(_handle_client, host=host, port=port)


class OutboxRelay:
    """Relays unpublished PostgreSQL outbox_events rows to NATS JetStream."""

    def __init__(self, settings: Settings, repo: CairnRepository) -> None:
        self._settings = settings
        self._repo = repo
        self._nc: Any | None = None
        self._js: Any | None = None

    async def _ensure_connected(self) -> Any:
        if self._nc is not None and self._nc.is_connected and self._js is not None:
            return self._js
        if self._nc is not None:
            await self.close()

        self._nc = await nats.connect(self._settings.nats_url)
        self._js = self._nc.jetstream()
        try:
            await self._js.stream_info(_INCIDENTS_STREAM)
        except NotFoundError:
            await self._js.add_stream(
                config=StreamConfig(
                    name=_INCIDENTS_STREAM,
                    subjects=[_INCIDENTS_SUBJECT],
                    retention=RetentionPolicy.WORK_QUEUE,
                    duplicate_window=_DUPLICATE_WINDOW_SECONDS,
                )
            )
        return self._js

    async def close(self) -> None:
        """Close the underlying NATS connection if open."""
        if self._nc is not None:
            with contextlib.suppress(Exception):
                await self._nc.close()
            self._nc = None
            self._js = None

    async def is_ready(self) -> bool:
        """Verify both PostgreSQL and NATS connectivity."""
        if self._nc is None or not self._nc.is_connected:
            return False
        return await self._repo.ping()

    async def run_once(self, batch_size: int = 32) -> int:
        """Claim a batch of unpublished outbox events and publish them to JetStream."""
        js = await self._ensure_connected()
        events = await self._repo.claim_unpublished_outbox_batch(limit=batch_size)
        if not events:
            return 0

        published_ids: list[UUID] = []
        try:
            for ev in events:
                headers: dict[str, str] = {"Nats-Msg-Id": str(ev.id)}
                if ev.traceparent:
                    headers["traceparent"] = ev.traceparent
                payload_bytes = json.dumps(ev.payload).encode("utf-8")

                parent_ctx = extract_parent_context(ev.traceparent)
                with _TRACER.start_as_current_span(
                    "relay.publish_outbox",
                    context=parent_ctx,
                ) as span:
                    span.set_attribute("cairn.outbox_id", str(ev.id))
                    span.set_attribute("cairn.incident_id", str(ev.aggregate_id))
                    span.set_attribute("messaging.destination.name", ev.topic)
                    await js.publish(ev.topic, payload_bytes, headers=headers)
                published_ids.append(ev.id)
        finally:
            if published_ids:
                await self._repo.mark_outbox_published(published_ids)

        return len(published_ids)

    async def run_forever(
        self,
        stop_event: asyncio.Event,
        poll_interval_s: float = 0.5,
    ) -> None:
        """Run LISTEN cairn_outbox + fallback SKIP LOCKED polling until stop_event is set."""
        probe_server: asyncio.Server | None = None
        if self._settings.relay_probe_port > 0:
            probe_server = await start_probe_server(
                port=self._settings.relay_probe_port,
                check_ready=self.is_ready,
            )

        wake_event = asyncio.Event()

        async def _listen_loop() -> None:
            while not stop_event.is_set():
                try:
                    async with await psycopg.AsyncConnection.connect(
                        self._settings.database_url,
                        autocommit=True,
                    ) as listen_conn:
                        await listen_conn.execute("LISTEN cairn_outbox")
                        while not stop_event.is_set():
                            async for _notify in listen_conn.notifies(timeout=poll_interval_s):
                                wake_event.set()
                                if stop_event.is_set():
                                    break
                except asyncio.CancelledError:
                    raise
                except Exception:
                    logger.warning(
                        "Outbox LISTEN connection error; falling back to polling",
                        exc_info=True,
                    )
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(stop_event.wait(), timeout=poll_interval_s)

        listen_task = asyncio.create_task(_listen_loop())
        try:
            while not stop_event.is_set():
                try:
                    while not stop_event.is_set():
                        count = await self.run_once()
                        if count == 0:
                            break
                except Exception:
                    logger.warning("Outbox relay cycle failed; retrying", exc_info=True)

                if stop_event.is_set():
                    break

                wake_waiter = asyncio.create_task(wake_event.wait())
                stop_waiter = asyncio.create_task(stop_event.wait())
                try:
                    await asyncio.wait(
                        {wake_waiter, stop_waiter},
                        timeout=poll_interval_s,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                finally:
                    wake_waiter.cancel()
                    stop_waiter.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await wake_waiter
                    with contextlib.suppress(asyncio.CancelledError):
                        await stop_waiter
                wake_event.clear()
        finally:
            listen_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await listen_task
            if probe_server is not None:
                probe_server.close()
                await probe_server.wait_closed()
            await self.close()
