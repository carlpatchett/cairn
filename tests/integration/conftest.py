"""Shared fixtures for PostgreSQL integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest_asyncio
from psycopg_pool import AsyncConnectionPool

from cairn.config import Settings
from cairn.store.repository import CairnRepository


@pytest_asyncio.fixture
async def pg_pool() -> AsyncIterator[AsyncConnectionPool[Any]]:
    """Open an async psycopg connection pool to the local Postgres 16 container."""
    settings = Settings()
    pool: AsyncConnectionPool[Any] = AsyncConnectionPool(
        conninfo=settings.database_url,
        min_size=1,
        max_size=4,
        open=False,
    )
    await pool.open(wait=True)
    try:
        yield pool
    finally:
        await pool.close()


@pytest_asyncio.fixture
async def repo(pg_pool: AsyncConnectionPool[Any]) -> AsyncIterator[CairnRepository]:
    """Provide a migrated CairnRepository with clean tables for each test."""
    repository = CairnRepository(pg_pool)
    await repository.apply_migrations(schema="public")
    async with pg_pool.connection() as conn:
        await conn.execute(
            """
            TRUNCATE TABLE
                incident_citations,
                triage_verdicts,
                outbox_events,
                incidents,
                incident_clusters,
                kb_chunks,
                kb_documents
            RESTART IDENTITY CASCADE
            """
        )
        await conn.commit()
    yield repository
