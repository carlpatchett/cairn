"""Unit tests for FastAPI control plane RFC 9457 errors, auth, readiness, and CLI."""

from __future__ import annotations

import ast
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import pytest

from cairn.api.app import create_app
from cairn.cli import run_eval
from cairn.config import Settings
from cairn.ids import InvalidCursorError, new_uuid7
from cairn.models import (
    IncidentCreateRequest,
    IncidentDetailResponse,
    IncidentRecord,
    IncidentStatus,
    PaginatedClustersResponse,
    PaginatedIncidentsResponse,
)


class _StubRepo:
    """Minimal async repository stub for API unit tests."""

    def __init__(self, *, healthy: bool = True) -> None:
        self.healthy = healthy

    async def ping(self) -> bool:
        return self.healthy

    async def list_incidents_keyset(
        self,
        limit: int = 25,
        cursor: str | None = None,
        status: IncidentStatus | None = None,
        service: str | None = None,
    ) -> PaginatedIncidentsResponse:
        if cursor == "bad":
            raise InvalidCursorError("Malformed pagination cursor encoding.")
        return PaginatedIncidentsResponse(items=[], next_cursor=None)

    async def list_clusters_keyset(
        self,
        limit: int = 25,
        cursor: str | None = None,
    ) -> PaginatedClustersResponse:
        if cursor == "bad":
            raise InvalidCursorError("Malformed pagination cursor encoding.")
        return PaginatedClustersResponse(items=[], next_cursor=None)

    async def get_incident_detail(self, incident_id: UUID) -> IncidentDetailResponse | None:
        return None

    async def ingest_incident_with_outbox(
        self,
        req: IncidentCreateRequest,
        idempotency_key: str | None,
        traceparent: str | None,
    ) -> tuple[IncidentRecord, bool]:
        now = datetime.now(UTC)
        record = IncidentRecord(
            id=new_uuid7(),
            idempotency_key=idempotency_key,
            source=req.source,
            service_hint=req.service_hint,
            title=req.title,
            body=req.body,
            metadata=req.metadata,
            status="PENDING",
            created_at=now,
            updated_at=now,
        )
        return record, True


def _make_client(settings: Settings, repo: Any) -> httpx.AsyncClient:
    app = create_app(settings=settings, repo=repo)
    transport = httpx.ASGITransport(app=app)
    return httpx.AsyncClient(transport=transport, base_url="http://testserver")


def test_api_app_has_zero_nats_imports() -> None:
    """cairn-api must never import nats so it stays decoupled during broker outages."""
    app_path = Path(__file__).resolve().parents[2] / "src" / "cairn" / "api" / "app.py"
    tree = ast.parse(app_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert not alias.name.startswith("nats"), f"Forbidden import: {alias.name}"
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert not node.module.startswith("nats"), f"Forbidden import: {node.module}"


@pytest.mark.asyncio
async def test_invalid_cursor_returns_400_problem_json() -> None:
    """Invalid keyset cursor on incidents and clusters returns 400 application/problem+json."""
    settings = Settings(api_token=None)
    async with _make_client(settings, _StubRepo()) as client:
        for path in ("/v1/incidents?cursor=bad", "/v1/clusters?cursor=bad"):
            resp = await client.get(path)
            assert resp.status_code == 400
            assert resp.headers["content-type"].startswith("application/problem+json")
            body = resp.json()
            assert body["status"] == 400
            assert "title" in body
            assert "detail" in body


@pytest.mark.asyncio
async def test_optional_api_token_enforces_401_on_v1_but_not_probes() -> None:
    """CAIRN_API_TOKEN enforces 401 on /v1/* while leaving /healthz and /readyz open."""
    settings = Settings(api_token="secret-token-123")
    async with _make_client(settings, _StubRepo()) as client:
        # Probes stay unauthenticated
        health = await client.get("/healthz")
        assert health.status_code == 200
        ready = await client.get("/readyz")
        assert ready.status_code == 200

        # Missing token -> 401 problem+json
        missing = await client.get("/v1/incidents")
        assert missing.status_code == 401
        assert missing.headers["content-type"].startswith("application/problem+json")
        assert missing.json()["status"] == 401

        # Wrong token -> 401 problem+json
        wrong = await client.get(
            "/v1/clusters",
            headers={"Authorization": "Bearer wrong-token"},
        )
        assert wrong.status_code == 401
        assert wrong.headers["content-type"].startswith("application/problem+json")

        # Valid token -> 200
        authed = await client.get(
            "/v1/incidents",
            headers={"Authorization": "Bearer secret-token-123"},
        )
        assert authed.status_code == 200


@pytest.mark.asyncio
async def test_empty_string_api_token_treated_as_unset() -> None:
    """Empty CAIRN_API_TOKEN behaves like unset (e.g. Docker Compose default)."""
    settings = Settings(api_token="")
    async with _make_client(settings, _StubRepo()) as client:
        resp = await client.get("/v1/incidents")
        assert resp.status_code == 200


@pytest.mark.asyncio
async def test_readyz_returns_503_problem_json_when_postgres_unhealthy() -> None:
    """GET /readyz returns 503 application/problem+json when PostgreSQL ping fails."""
    settings = Settings(api_token=None)
    async with _make_client(settings, _StubRepo(healthy=False)) as client:
        resp = await client.get("/readyz")
        assert resp.status_code == 503
        assert resp.headers["content-type"].startswith("application/problem+json")
        assert resp.json()["status"] == 503


@pytest.mark.asyncio
async def test_get_missing_incident_returns_404_problem_json() -> None:
    """GET /v1/incidents/{id} returns 404 application/problem+json for unknown IDs."""
    settings = Settings(api_token=None)
    async with _make_client(settings, _StubRepo()) as client:
        resp = await client.get(f"/v1/incidents/{new_uuid7()}")
        assert resp.status_code == 404
        assert resp.headers["content-type"].startswith("application/problem+json")
        assert resp.json()["status"] == 404


def test_run_eval_exits_nonzero_when_gates_fail(monkeypatch: pytest.MonkeyPatch) -> None:
    """cairn-eval CLI exits with code 1 when scorecard.passed_gates is False."""
    from cairn import cli
    from cairn.eval.harness import EvalScorecard

    failing_scorecard = EvalScorecard(
        total_cases=54,
        severity_accuracy=0.70,
        retrieval_recall_at_3=0.90,
        cluster_f1=0.85,
        unverified_citation_rate=0.0,
        adversarial_catch_rate=1.0,
        tier1_routed_count=6,
        p50_latency_ms=5.0,
        p95_latency_ms=10.0,
        total_estimated_cost_usd=0.0,
        passed_gates=False,
    )

    async def _fake_run_evaluation(*args: object, **kwargs: object) -> EvalScorecard:
        return failing_scorecard

    monkeypatch.setattr(cli, "run_evaluation", _fake_run_evaluation)
    with pytest.raises(SystemExit) as exc_info:
        run_eval([])
    assert exc_info.value.code == 1
