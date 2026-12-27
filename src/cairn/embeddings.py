"""Embedding provider protocol, offline deterministic embedder, and live HTTP adapters."""

from __future__ import annotations

import asyncio
import hashlib
import math
import re
from collections.abc import Sequence
from typing import Protocol, runtime_checkable

import httpx

from cairn.config import Settings

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
_DEFAULT_OPENAI_EMBED_MODEL = "text-embedding-3-small"
_DEFAULT_GEMINI_EMBED_MODEL = "text-embedding-004"


@runtime_checkable
class EmbeddingProvider(Protocol):
    """Async interface for turning text strings into fixed-dimension embeddings."""

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        """Embed a sequence of texts into L2-normalized vectors."""
        ...


def _unit_basis(dim: int) -> list[float]:
    vec = [0.0] * dim
    vec[0] = 1.0
    return vec


def _fit_and_normalize(raw: Sequence[float], dim: int) -> list[float]:
    """Truncate or zero-pad a vector to ``dim`` and L2-normalize with finite fallback."""
    vec = [float(x) for x in raw[:dim]]
    if len(vec) < dim:
        vec.extend([0.0] * (dim - len(vec)))
    if not all(math.isfinite(x) for x in vec):
        return _unit_basis(dim)
    norm = math.sqrt(sum(x * x for x in vec))
    if norm == 0.0 or not math.isfinite(norm):
        return _unit_basis(dim)
    return [x / norm for x in vec]


def _hash_feature(feature: str, dim: int) -> tuple[int, float]:
    digest = hashlib.blake2b(feature.encode("utf-8"), digest_size=8).digest()
    val = int.from_bytes(digest, "little")
    bucket = (val >> 1) % dim
    sign = 1.0 if (val & 1) == 0 else -1.0
    return bucket, sign


class OfflineDeterministicEmbedder:
    """Zero-dependency, deterministic feature-hashing embedder in VECTOR(dim)."""

    def __init__(self, dim: int = 256) -> None:
        if dim < 1:
            raise ValueError("dim must be >= 1")
        self.dim = dim

    def _embed_one(self, text: str) -> list[float]:
        tokens = _TOKEN_RE.findall(text.lower())
        if not tokens:
            return _unit_basis(self.dim)

        vec = [0.0] * self.dim

        # Word unigrams
        for tok in tokens:
            bucket, sign = _hash_feature(f"u:{tok}", self.dim)
            vec[bucket] += sign * 2.0

        # Word bigrams
        for idx in range(len(tokens) - 1):
            bigram = f"b:{tokens[idx]}_{tokens[idx + 1]}"
            bucket, sign = _hash_feature(bigram, self.dim)
            vec[bucket] += sign * 1.5

        # Character 3-grams within tokens
        for tok in tokens:
            if len(tok) < 3:
                continue
            for idx in range(len(tok) - 2):
                trigram = f"c:{tok[idx : idx + 3]}"
                bucket, sign = _hash_feature(trigram, self.dim)
                vec[bucket] += sign * 0.5

        return _fit_and_normalize(vec, self.dim)

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        """Compute deterministic L2-normalized embeddings for each text."""
        if not texts:
            return []
        return [self._embed_one(t) for t in texts]


async def _post_json_with_retries(
    *,
    url: str,
    payload: dict[str, object],
    headers: dict[str, str],
    client: httpx.AsyncClient | None,
    max_retries: int,
    timeout_s: float,
) -> dict[str, object]:
    owns_client = client is None
    active_client = client or httpx.AsyncClient(timeout=timeout_s)
    try:
        last_exc: Exception | None = None
        for attempt in range(max_retries + 1):
            try:
                response = await active_client.post(url, json=payload, headers=headers)
                if response.status_code in _RETRYABLE_STATUS_CODES and attempt < max_retries:
                    await asyncio.sleep(0.2 * (2**attempt))
                    continue
                response.raise_for_status()
                data = response.json()
                if not isinstance(data, dict):
                    raise ValueError("Embedding API returned non-object JSON payload")
                return data
            except httpx.TransportError as exc:
                last_exc = exc
                if attempt < max_retries:
                    await asyncio.sleep(0.2 * (2**attempt))
                    continue
                raise
        assert last_exc is not None
        raise last_exc
    finally:
        if owns_client:
            await active_client.aclose()


class OpenAIEmbeddingProvider:
    """OpenAI-compatible HTTP embeddings adapter over httpx.AsyncClient."""

    def __init__(
        self,
        api_key: str,
        model: str,
        dim: int = 256,
        base_url: str = "https://api.openai.com/v1",
        *,
        client: httpx.AsyncClient | None = None,
        max_retries: int = 2,
        timeout_s: float = 30.0,
    ) -> None:
        if dim < 1:
            raise ValueError("dim must be >= 1")
        self.api_key = api_key
        self.model = model
        self.dim = dim
        self.base_url = base_url.rstrip("/")
        self._client = client
        self._max_retries = max_retries
        self._timeout_s = timeout_s

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        payload: dict[str, object] = {
            "input": list(texts),
            "model": self.model,
            "dimensions": self.dim,
        }
        body = await _post_json_with_retries(
            url=f"{self.base_url}/embeddings",
            payload=payload,
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
            client=self._client,
            max_retries=self._max_retries,
            timeout_s=self._timeout_s,
        )
        items = body.get("data")
        if not isinstance(items, list) or len(items) != len(texts):
            raise ValueError("OpenAI embeddings response missing expected data items")

        indexed: list[tuple[int, list[float]]] = []
        for pos, item in enumerate(items):
            if not isinstance(item, dict):
                raise ValueError("Invalid embedding item in OpenAI response")
            raw_idx = item.get("index", pos)
            idx = int(raw_idx) if isinstance(raw_idx, int) else pos
            raw_vec = item.get("embedding")
            if not isinstance(raw_vec, list):
                raise ValueError("Missing embedding vector in OpenAI response")
            indexed.append((idx, _fit_and_normalize(raw_vec, self.dim)))

        indexed.sort(key=lambda pair: pair[0])
        return [vec for _, vec in indexed]


class GeminiEmbeddingProvider:
    """Google Gemini HTTP embeddings adapter over httpx.AsyncClient."""

    def __init__(
        self,
        api_key: str,
        model: str,
        dim: int = 256,
        *,
        base_url: str = "https://generativelanguage.googleapis.com/v1beta",
        client: httpx.AsyncClient | None = None,
        max_retries: int = 2,
        timeout_s: float = 30.0,
    ) -> None:
        if dim < 1:
            raise ValueError("dim must be >= 1")
        self.api_key = api_key
        self.model = model
        self.dim = dim
        self.base_url = base_url.rstrip("/")
        self._client = client
        self._max_retries = max_retries
        self._timeout_s = timeout_s

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if not texts:
            return []
        model_path = self.model if self.model.startswith("models/") else f"models/{self.model}"
        requests_payload = [
            {
                "model": model_path,
                "content": {"parts": [{"text": text}]},
                "outputDimensionality": self.dim,
            }
            for text in texts
        ]
        body = await _post_json_with_retries(
            url=f"{self.base_url}/{model_path}:batchEmbedContents",
            payload={"requests": requests_payload},
            headers={
                "Content-Type": "application/json",
                "x-goog-api-key": self.api_key,
            },
            client=self._client,
            max_retries=self._max_retries,
            timeout_s=self._timeout_s,
        )
        embeddings = body.get("embeddings")
        if not isinstance(embeddings, list) or len(embeddings) != len(texts):
            raise ValueError("Gemini embeddings response missing expected embeddings list")

        result: list[list[float]] = []
        for item in embeddings:
            if not isinstance(item, dict) or not isinstance(item.get("values"), list):
                raise ValueError("Invalid embedding item in Gemini response")
            result.append(_fit_and_normalize(item["values"], self.dim))
        return result


def build_embedding_provider(settings: Settings) -> EmbeddingProvider:
    """Instantiate the configured EmbeddingProvider from runtime Settings."""
    if settings.embed_provider == "offline":
        return OfflineDeterministicEmbedder(dim=settings.embed_dim)
    if settings.embed_provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("CAIRN_OPENAI_API_KEY is required when CAIRN_EMBED_PROVIDER=openai")
        return OpenAIEmbeddingProvider(
            api_key=settings.openai_api_key,
            model=settings.embed_model or _DEFAULT_OPENAI_EMBED_MODEL,
            dim=settings.embed_dim,
            base_url=settings.openai_base_url,
        )
    if settings.embed_provider == "gemini":
        if not settings.gemini_api_key:
            raise ValueError("CAIRN_GEMINI_API_KEY is required when CAIRN_EMBED_PROVIDER=gemini")
        return GeminiEmbeddingProvider(
            api_key=settings.gemini_api_key,
            model=settings.embed_model or _DEFAULT_GEMINI_EMBED_MODEL,
            dim=settings.embed_dim,
        )
    raise ValueError(f"Unsupported embed_provider: {settings.embed_provider}")
