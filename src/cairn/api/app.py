"""FastAPI HTTP control plane (`cairn-api`) with RFC 9457 errors and zero NATS coupling."""

from __future__ import annotations

import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from psycopg_pool import AsyncConnectionPool
from starlette.exceptions import HTTPException as StarletteHTTPException

from cairn.config import Settings
from cairn.embeddings import EmbeddingProvider, build_embedding_provider
from cairn.ids import InvalidCursorError
from cairn.kb_chunker import chunk_markdown
from cairn.models import (
    IncidentAcceptedResponse,
    IncidentCreateRequest,
    IncidentDetailResponse,
    IncidentStatus,
    KBDocumentUpsertRequest,
    KBDocumentUpsertResponse,
    PaginatedClustersResponse,
    PaginatedIncidentsResponse,
    ProblemDetails,
)
from cairn.store.repository import CairnRepository
from cairn.telemetry import current_traceparent

_PROBLEM_JSON_MEDIA_TYPE = "application/problem+json"
_TRACER = trace.get_tracer("cairn.api")


def _http_title(status_code: int) -> str:
    try:
        return HTTPStatus(status_code).phrase
    except ValueError:
        return "HTTP Error"


def _problem_response(
    *,
    status_code: int,
    title: str,
    detail: str | None = None,
    instance: str | None = None,
    problem_type: str = "about:blank",
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    problem = ProblemDetails(
        type=problem_type,
        title=title,
        status=status_code,
        detail=detail,
        instance=instance,
    )
    return JSONResponse(
        status_code=status_code,
        content=problem.model_dump(exclude_none=True),
        media_type=_PROBLEM_JSON_MEDIA_TYPE,
        headers=headers,
    )


def _get_repo(request: Request) -> CairnRepository:
    current_repo: CairnRepository | None = getattr(request.app.state, "repo", None)
    if current_repo is None:
        raise HTTPException(
            status_code=503,
            detail="Repository is not initialized.",
        )
    return current_repo


def _get_embedder(request: Request) -> EmbeddingProvider:
    current_embedder: EmbeddingProvider = request.app.state.embedder
    return current_embedder


async def _require_auth(
    request: Request,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> None:
    settings: Settings = request.app.state.settings
    if not settings.api_token:
        return
    if not authorization:
        raise HTTPException(
            status_code=401,
            detail="Missing Bearer token.",
            headers={"WWW-Authenticate": "Bearer"},
        )
    scheme, _, token = authorization.partition(" ")
    if (
        scheme.lower() != "bearer"
        or not token
        or not secrets.compare_digest(token, settings.api_token)
    ):
        raise HTTPException(
            status_code=401,
            detail="Invalid Bearer token.",
            headers={"WWW-Authenticate": "Bearer"},
        )


def create_app(
    settings: Settings,
    repo: CairnRepository | None = None,
    embedder: EmbeddingProvider | None = None,
) -> FastAPI:
    """Build and configure the Cairn FastAPI application."""
    active_embedder = embedder if embedder is not None else build_embedding_provider(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if app.state.repo is not None:
            yield
            return

        pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
            conninfo=settings.database_url,
            min_size=1,
            max_size=8,
            open=False,
        )
        await pool.open(wait=True)
        owned_repo = CairnRepository(pool)
        await owned_repo.apply_migrations(schema="public")
        app.state.repo = owned_repo
        try:
            yield
        finally:
            app.state.repo = None
            await pool.close()

    app = FastAPI(
        title="Cairn Incident & Postmortem Triage API",
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.repo = repo
    app.state.embedder = active_embedder

    @app.exception_handler(InvalidCursorError)
    async def _handle_invalid_cursor(
        request: Request, exc: InvalidCursorError
    ) -> JSONResponse:
        return _problem_response(
            status_code=400,
            title="Invalid Pagination Cursor",
            detail=str(exc),
            instance=str(request.url.path),
        )

    @app.exception_handler(RequestValidationError)
    async def _handle_validation_error(
        request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return _problem_response(
            status_code=422,
            title="Validation Error",
            detail=str(exc.errors()),
            instance=str(request.url.path),
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http_exception(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        headers = dict(exc.headers) if exc.headers else None
        return _problem_response(
            status_code=exc.status_code,
            title=_http_title(exc.status_code),
            detail=str(exc.detail) if exc.detail is not None else None,
            instance=str(request.url.path),
            headers=headers,
        )

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def readyz(request: Request) -> Response:
        current_repo: CairnRepository | None = getattr(request.app.state, "repo", None)
        if current_repo is None or not await current_repo.ping():
            return _problem_response(
                status_code=503,
                title="Service Unavailable",
                detail="PostgreSQL connectivity check failed.",
                instance=str(request.url.path),
            )
        return JSONResponse(
            status_code=200,
            content={"status": "ready", "postgres": "ok"},
        )

    v1 = APIRouter(prefix="/v1", dependencies=[Depends(_require_auth)])

    @v1.post(
        "/incidents",
        response_model=IncidentAcceptedResponse,
        status_code=202,
    )
    async def create_incident(
        payload: IncidentCreateRequest,
        response: Response,
        current_repo: Annotated[CairnRepository, Depends(_get_repo)],
        idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
    ) -> IncidentAcceptedResponse:
        cleaned_key = idempotency_key.strip() if idempotency_key else None
        if cleaned_key == "":
            cleaned_key = None

        with _TRACER.start_as_current_span("api.ingest_incident") as span:
            traceparent = current_traceparent()
            incident, _created = await current_repo.ingest_incident_with_outbox(
                req=payload,
                idempotency_key=cleaned_key,
                traceparent=traceparent,
            )
            span.set_attribute("cairn.incident_id", str(incident.id))

        location = f"/v1/incidents/{incident.id}"
        response.headers["Location"] = location
        return IncidentAcceptedResponse(
            id=incident.id,
            status=incident.status,
            location=location,
            created_at=incident.created_at,
        )

    @v1.get(
        "/incidents/{incident_id}",
        response_model=IncidentDetailResponse,
    )
    async def get_incident(
        incident_id: UUID,
        current_repo: Annotated[CairnRepository, Depends(_get_repo)],
    ) -> IncidentDetailResponse:
        detail = await current_repo.get_incident_detail(incident_id)
        if detail is None:
            raise HTTPException(
                status_code=404,
                detail=f"Incident {incident_id} not found.",
            )
        return detail

    @v1.get(
        "/incidents",
        response_model=PaginatedIncidentsResponse,
    )
    async def list_incidents(
        current_repo: Annotated[CairnRepository, Depends(_get_repo)],
        limit: Annotated[int, Query(ge=1, le=100)] = 25,
        cursor: Annotated[str | None, Query()] = None,
        status: Annotated[IncidentStatus | None, Query()] = None,
        service: Annotated[str | None, Query()] = None,
    ) -> PaginatedIncidentsResponse:
        return await current_repo.list_incidents_keyset(
            limit=limit,
            cursor=cursor,
            status=status,
            service=service or None,
        )

    @v1.get(
        "/clusters",
        response_model=PaginatedClustersResponse,
    )
    async def list_clusters(
        current_repo: Annotated[CairnRepository, Depends(_get_repo)],
        limit: Annotated[int, Query(ge=1, le=100)] = 25,
        cursor: Annotated[str | None, Query()] = None,
    ) -> PaginatedClustersResponse:
        return await current_repo.list_clusters_keyset(
            limit=limit,
            cursor=cursor,
        )

    @v1.post(
        "/kb/documents",
        response_model=KBDocumentUpsertResponse,
    )
    async def upsert_kb_document(
        payload: KBDocumentUpsertRequest,
        current_repo: Annotated[CairnRepository, Depends(_get_repo)],
        current_embedder: Annotated[EmbeddingProvider, Depends(_get_embedder)],
    ) -> KBDocumentUpsertResponse:
        drafts = chunk_markdown(payload.slug, payload.raw_markdown)
        vectors = (
            await current_embedder.embed([f"{d.heading}\n{d.content}" for d in drafts])
            if drafts
            else []
        )
        doc_id = await current_repo.upsert_kb_document(
            slug=payload.slug,
            doc_type=payload.doc_type,
            service=payload.service,
            title=payload.title,
            raw_markdown=payload.raw_markdown,
            chunks=list(zip(drafts, vectors, strict=True)),
        )
        return KBDocumentUpsertResponse(
            id=doc_id,
            slug=payload.slug,
            doc_type=payload.doc_type,
            chunks_indexed=len(drafts),
        )

    app.include_router(v1)
    FastAPIInstrumentor.instrument_app(app)
    return app
