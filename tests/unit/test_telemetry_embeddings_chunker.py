"""Unit tests for OTel W3C propagation, embedding providers, and markdown KB chunker."""

from __future__ import annotations

import json
import math

import httpx
import pytest
from opentelemetry import trace
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from cairn.config import Settings
from cairn.embeddings import (
    GeminiEmbeddingProvider,
    OfflineDeterministicEmbedder,
    OpenAIEmbeddingProvider,
    build_embedding_provider,
)
from cairn.kb_chunker import KBChunkDraft, chunk_markdown
from cairn.telemetry import (
    configure_telemetry,
    current_traceparent,
    extract_parent_context,
)


@pytest.mark.asyncio
async def test_offline_embedder_dim_similarity_and_empty_safety() -> None:
    emb = OfflineDeterministicEmbedder(dim=256)
    vecs = await emb.embed([
        "checkout-api 502 Stripe webhook pool exhausted",
        "Stripe webhook connection pool exhaustion on checkout-api",
        "auth-token-service JWKS rotation TLS expiry",
        "",
        "!!! --- \n\t",
    ])
    assert all(len(v) == 256 and all(math.isfinite(x) for x in v) for v in vecs)

    def dot(a: list[float], b: list[float]) -> float:
        return sum(x * y for x, y in zip(a, b, strict=True))

    assert dot(vecs[0], vecs[1]) > dot(vecs[0], vecs[2])
    assert dot(vecs[3], vecs[3]) > 0.0  # non-zero unit fallback for HNSW cosine safety
    assert dot(vecs[4], vecs[4]) > 0.0


@pytest.mark.asyncio
async def test_offline_embedder_determinism_and_empty_input_list() -> None:
    emb = OfflineDeterministicEmbedder(dim=256)
    assert await emb.embed([]) == []
    first = await emb.embed(["checkout-api latency spike"])
    second = await emb.embed(["checkout-api latency spike"])
    assert first == second
    norm = math.sqrt(sum(x * x for x in first[0]))
    assert math.isclose(norm, 1.0, rel_tol=1e-6)


@pytest.mark.asyncio
async def test_openai_embedding_provider_payload_and_normalization() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["auth"] = request.headers.get("authorization")
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": 1, "embedding": [0.0, 3.0, 4.0, 0.0]},
                    {"index": 0, "embedding": [3.0, 4.0, 0.0, 0.0]},
                ]
            },
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        provider = OpenAIEmbeddingProvider(
            api_key="sk-test",
            model="text-embedding-3-small",
            dim=4,
            base_url="https://api.example.test/v1",
            client=client,
        )
        vecs = await provider.embed(["first", "second"])

    assert captured["url"] == "https://api.example.test/v1/embeddings"
    assert captured["auth"] == "Bearer sk-test"
    assert captured["body"] == {
        "input": ["first", "second"],
        "model": "text-embedding-3-small",
        "dimensions": 4,
    }
    assert len(vecs) == 2
    assert math.isclose(vecs[0][0], 0.6, rel_tol=1e-6)
    assert math.isclose(vecs[0][1], 0.8, rel_tol=1e-6)
    assert math.isclose(vecs[1][1], 0.6, rel_tol=1e-6)
    assert math.isclose(vecs[1][2], 0.8, rel_tol=1e-6)


@pytest.mark.asyncio
async def test_gemini_embedding_provider_payload_and_normalization() -> None:
    captured: dict[str, object] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured["url"] = str(request.url)
        captured["body"] = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "embeddings": [
                    {"values": [3.0, 4.0, 0.0, 0.0]},
                ]
            },
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        provider = GeminiEmbeddingProvider(
            api_key="gem-test",
            model="text-embedding-004",
            dim=4,
            client=client,
        )
        vecs = await provider.embed(["hello world"])

    assert "models/text-embedding-004:batchEmbedContents" in str(captured["url"])
    assert "key=gem-test" in str(captured["url"])
    assert len(vecs) == 1
    assert math.isclose(vecs[0][0], 0.6, rel_tol=1e-6)
    assert math.isclose(vecs[0][1], 0.8, rel_tol=1e-6)


def test_build_embedding_provider_factory() -> None:
    offline = build_embedding_provider(Settings(embed_provider="offline", embed_dim=256))
    assert isinstance(offline, OfflineDeterministicEmbedder)

    with pytest.raises(ValueError, match="CAIRN_OPENAI_API_KEY"):
        build_embedding_provider(Settings(embed_provider="openai", openai_api_key=None))

    with pytest.raises(ValueError, match="CAIRN_GEMINI_API_KEY"):
        build_embedding_provider(Settings(embed_provider="gemini", gemini_api_key=None))

    openai = build_embedding_provider(
        Settings(embed_provider="openai", openai_api_key="sk-test", embed_dim=256)
    )
    assert isinstance(openai, OpenAIEmbeddingProvider)

    gemini = build_embedding_provider(
        Settings(embed_provider="gemini", gemini_api_key="gem-test", embed_dim=256)
    )
    assert isinstance(gemini, GeminiEmbeddingProvider)


def test_chunk_markdown_disambiguates_duplicate_headings() -> None:
    md = (
        "# Payments Runbook\nIntro text.\n"
        "## Rollback\nFirst rollback.\n"
        "## Rollback\nSecond rollback.\n"
    )
    chunks = chunk_markdown("payments-runbook", md)
    anchors = [c.section_anchor for c in chunks]
    assert anchors == ["payments-runbook", "rollback", "rollback-2"]


def test_chunk_markdown_ignores_headings_in_fenced_code_blocks() -> None:
    md = (
        "# Checkout Runbook\n"
        "Overview.\n"
        "```bash\n"
        "# Not a heading\n"
        "## Also not a heading\n"
        "kubectl rollout undo deploy/checkout-api\n"
        "```\n"
        "## Mitigation\n"
        "Run rollback.\n"
        "~~~\n"
        "### Tilde fence comment\n"
        "~~~\n"
        "### Verification\n"
        "Check error rate.\n"
    )
    chunks = chunk_markdown("checkout-runbook", md)
    assert [c.section_anchor for c in chunks] == [
        "checkout-runbook",
        "mitigation",
        "verification",
    ]
    assert "# Not a heading" in chunks[0].content
    assert "### Tilde fence comment" in chunks[1].content
    assert all(isinstance(c, KBChunkDraft) for c in chunks)


def test_chunk_markdown_without_headings_falls_back_to_doc_slug() -> None:
    md = "Plain runbook body without markdown headings."
    chunks = chunk_markdown("plain-doc", md)
    assert len(chunks) == 1
    assert chunks[0].doc_slug == "plain-doc"
    assert chunks[0].section_anchor == "plain-doc"
    assert chunks[0].content == md


def test_w3c_traceparent_roundtrip() -> None:
    provider = configure_telemetry("cairn-test", otlp_endpoint=None)
    tracer = provider.get_tracer("cairn-test")
    with tracer.start_as_current_span("ingress") as parent:
        tp = current_traceparent()
        assert tp is not None and tp.startswith("00-")
        parent_trace_id = parent.get_span_context().trace_id
    ctx = extract_parent_context(tp)
    with tracer.start_as_current_span("worker", context=ctx) as child:
        assert child.get_span_context().trace_id == parent_trace_id


def test_telemetry_without_active_span_and_otlp_exporter() -> None:
    assert current_traceparent() is None
    empty_ctx = extract_parent_context(None)
    assert trace.get_current_span(empty_ctx).get_span_context().is_valid is False

    provider = configure_telemetry("cairn-otlp-test", otlp_endpoint="http://127.0.0.1:4318")
    processors = provider._active_span_processor._span_processors
    assert any(isinstance(p, BatchSpanProcessor) for p in processors)
    provider.shutdown()
