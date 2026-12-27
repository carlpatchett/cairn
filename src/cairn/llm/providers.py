"""Pluggable LLM provider protocol, offline replay provider, and live HTTP adapters."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

import httpx

from cairn.config import Settings
from cairn.models import (
    CandidateCluster,
    EvidenceDraft,
    RetrievedKBChunk,
    Severity,
    TriageDraft,
)

_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
_DEFAULT_OPENAI_MODEL = "gpt-4o-mini"
_DEFAULT_GEMINI_MODEL = "gemini-2.0-flash"
_DEFAULT_ANTHROPIC_MODEL = "claude-3-5-haiku-latest"

# Approximate USD per 1M tokens (input, output) for cost accounting.
_MODEL_PRICING_PER_1M: dict[str, tuple[float, float]] = {
    "gpt-4o-mini": (0.15, 0.60),
    "gpt-4o": (2.50, 10.00),
    "gemini-2.0-flash": (0.10, 0.40),
    "gemini-2.5-flash": (0.15, 0.60),
    "claude-3-5-haiku-latest": (0.80, 4.00),
    "claude-3-5-sonnet-latest": (3.00, 15.00),
}
_DEFAULT_PRICING_PER_1M: tuple[float, float] = (0.50, 1.50)

_FENCE_JSON_RE = re.compile(r"^\s*```(?:json)?\s*\n?(.*?)\n?\s*```\s*$", re.DOTALL | re.IGNORECASE)

_SERVICE_TOKEN_RE = re.compile(
    r"\b([a-z][a-z0-9]+-(?:api|service|worker|webhook|indexer|gateway|proxy|scheduler|ingestor))\b",
    re.IGNORECASE,
)

_SUSPECTED_CHANGE_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\brelease\s+v?[0-9]+(?:\.[0-9]+)+(?:-[a-zA-Z0-9._-]+)?\b", re.IGNORECASE),
    re.compile(
        r"\bdeploy(?:ment)?\s+(?:of\s+)?(?:v?[0-9]+(?:\.[0-9]+)+(?:-[a-zA-Z0-9._-]+)?|[a-z0-9_-]+@[a-f0-9]{7,}|#[0-9]+)\b",
        re.IGNORECASE,
    ),
    re.compile(r"\bPR\s*#[0-9]+\b", re.IGNORECASE),
    re.compile(r"\bcommit\s+[0-9a-f]{7,40}\b", re.IGNORECASE),
    re.compile(r"\bv[0-9]+\.[0-9]+\.[0-9]+(?:-[a-zA-Z0-9._-]+)?\b"),
)

_SEV1_RE = re.compile(
    r"\b("
    r"sev-?1|p0|complete\s+outage|total\s+outage|production\s+outage|outage|"
    r"100%\s+(?:5xx|500|502|503|errors|failures)|all\s+regions\s+down|primary\s+database\s+down|"
    r"data\s+loss|data\s+corruption|security\s+breach|payments?\s+down|checkout\s+unavailable|"
    r"all\s+checkout\s+requests?\s+failing|cannot\s+authenticate|auth\s+outage"
    r")\b",
    re.IGNORECASE,
)

_SEV2_RE = re.compile(
    r"\b("
    r"sev-?2|p1|500|502|503|504|5xx|error\s+rate|connection\s+pool\s+exhausted|"
    r"pool\s+exhausted|deadlock|oomkilled|crashloop|high\s+latency|p99\s+spike|"
    r"latency\s+spike|timeout\s+spike|timeouts?|degraded|degradation|webhook\s+failures?|"
    r"queue\s+backlog|dlq\s+spike|cert(?:ificate)?\s+expir|key\s+rotation|401\s+spike|403\s+spike"
    r")\b",
    re.IGNORECASE,
)

_SEV3_RE = re.compile(
    r"\b("
    r"sev-?3|p2|slow\s+quer|indexing\s+lag|search\s+lag|consumer\s+lag|cache\s+miss|"
    r"single\s+pod\s+restart|retryable|elevated\s+retries|minor\s+degradation|stale\s+results|"
    r"disk\s+usage\s+warning|memory\s+pressure|throttl"
    r")\b",
    re.IGNORECASE,
)

_SEV4_RE = re.compile(
    r"\b("
    r"sev-?4|p3|scheduled\s+maintenance|planned\s+maintenance|health\s*check\s+flap|"
    r"benign|informational|false\s+positive|auto-?recovered"
    r")\b",
    re.IGNORECASE,
)

_CATEGORY_RULES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "database",
        re.compile(
            r"\b(?:postgres|database|db|connection\s+pool|pool\s+exhausted|deadlock|replica|sql|migration|query)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "authentication",
        re.compile(
            r"\b(?:auth|token|jwt|jwks|oauth|signing\s+key|401|403|cert(?:ificate)?|tls)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "messaging_queue",
        re.compile(
            r"\b(?:webhook|nats|kafka|queue|dlq|dead-?letter|consumer\s+lag|backlog|notification)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "search_indexing",
        re.compile(
            r"\b(?:search|indexer|indexing|shard|opensearch|elasticsearch|stale\s+index)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "resource_exhaustion",
        re.compile(
            r"\b(?:oom|oomkilled|memory|cpu|disk\s+full|quota|rate\s+limit|throttl)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "networking",
        re.compile(
            r"\b(?:502|503|504|gateway|ingress|dns|timeout|timed\s+out|latency|p99|packet\s+loss)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "deployment",
        re.compile(
            r"\b(?:deploy|release|rollback|canary|rollout|hotfix|PR\s*#)\b",
            re.IGNORECASE,
        ),
    ),
)

_BLAST_RADIUS_RE = re.compile(
    r"\b(?:\d{1,3}%\s+of\s+[a-z0-9\s-]{2,30}|all\s+(?:regions|users|customers|requests|pods|checkout|payments))\b",
    re.IGNORECASE,
)


@dataclass(slots=True)
class LLMCompletion:
    """Structured triage draft paired with model and token/cost accounting."""

    draft: TriageDraft
    model_name: str
    prompt_tokens: int
    completion_tokens: int
    estimated_cost_usd: float


@runtime_checkable
class LLMProvider(Protocol):
    """Async interface for structured incident triage extraction."""

    async def extract_triage(
        self,
        incident_title: str,
        incident_body: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
        candidate_clusters: Sequence[CandidateCluster],
        repair_errors: Sequence[str] | None = None,
    ) -> LLMCompletion:
        """Extract a structured TriageDraft grounded in the incident and retrieved KB chunks."""
        ...


def _estimate_cost_usd(model_name: str, prompt_tokens: int, completion_tokens: int) -> float:
    clean_name = model_name.removeprefix("models/")
    input_rate, output_rate = _MODEL_PRICING_PER_1M.get(clean_name, _DEFAULT_PRICING_PER_1M)
    cost = (prompt_tokens * input_rate + completion_tokens * output_rate) / 1_000_000.0
    return round(max(cost, 0.0), 8)


def _strip_json_fences(raw_text: str) -> str:
    stripped = raw_text.strip()
    match = _FENCE_JSON_RE.match(stripped)
    if match:
        return match.group(1).strip()
    return stripped


def _parse_triage_draft(raw_text: str) -> TriageDraft:
    cleaned = _strip_json_fences(raw_text)
    return TriageDraft.model_validate_json(cleaned)


def _build_system_prompt() -> str:
    schema_json = json.dumps(TriageDraft.model_json_schema(), indent=2)
    return (
        "You are Cairn, a production incident triage engine. "
        "Return ONLY a single valid JSON object conforming strictly to the following JSON Schema. "
        "Every evidence quote with source_kind='incident_body' MUST be a verbatim substring of "
        "the incident title or body. Every evidence quote with source_kind='kb_chunk', "
        "recommended_runbook_ref, and matched_postmortem_slug MUST match an exact retrieved chunk "
        "anchor or slug provided in the prompt. suspected_change, when non-null, MUST appear "
        "verbatim in the incident text.\n\n"
        f"JSON Schema:\n{schema_json}"
    )


def _build_user_prompt(
    incident_title: str,
    incident_body: str,
    service_hint: str | None,
    retrieved_chunks: Sequence[RetrievedKBChunk],
    candidate_clusters: Sequence[CandidateCluster],
    repair_errors: Sequence[str] | None,
) -> str:
    parts: list[str] = [
        f"Incident Title: {incident_title}",
        f"Service Hint: {service_hint or 'none'}",
        f"Incident Body:\n{incident_body}",
    ]

    if retrieved_chunks:
        chunk_lines = ["\nRetrieved Knowledge Base Chunks:"]
        for chunk in retrieved_chunks:
            chunk_lines.append(
                f"- [{chunk.ref}] (type={chunk.doc_type}, slug={chunk.doc_slug}, "
                f"service={chunk.service}, heading={chunk.heading})\n  {chunk.content}"
            )
        parts.append("\n".join(chunk_lines))
    else:
        parts.append("\nRetrieved Knowledge Base Chunks: none")

    if candidate_clusters:
        cluster_lines = ["\nActive Candidate Clusters (last 6h):"]
        for cluster in candidate_clusters:
            cluster_lines.append(
                f"- id={cluster.cluster_id} service={cluster.primary_service} "
                f"severity={cluster.severity} count={cluster.incident_count} "
                f"similarity={cluster.similarity:.3f} title={cluster.title!r}"
            )
        parts.append("\n".join(cluster_lines))

    if repair_errors:
        err_lines = [
            "\nREPAIR REQUIRED — Your previous response failed deterministic citation verification "
            "with the following exact errors. Fix every error and return valid JSON only:"
        ]
        for err in repair_errors:
            err_lines.append(f"- {err}")
        parts.append("\n".join(err_lines))

    return "\n\n".join(parts)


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
                    raise ValueError("LLM API returned non-object JSON payload")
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


def _first_verbatim_snippet(text: str, max_len: int = 160) -> str:
    for line in text.splitlines():
        stripped = line.strip()
        if stripped:
            return stripped[:max_len]
    return text.strip()[:max_len]


class RuleBackedReplayLLMProvider:
    """Zero-API-key deterministic triage provider using general domain heuristics."""

    model_name: str = "rule-backed-replay-v1"

    def _infer_severity(self, text: str) -> Severity:
        if _SEV1_RE.search(text):
            return "SEV-1"
        if _SEV2_RE.search(text):
            return "SEV-2"
        if _SEV3_RE.search(text):
            return "SEV-3"
        if _SEV4_RE.search(text):
            return "SEV-4"
        return "SEV-3"

    def _infer_category(self, text: str) -> str:
        for category, pattern in _CATEGORY_RULES:
            if pattern.search(text):
                return category
        return "availability"

    def _infer_primary_service(
        self,
        text: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
    ) -> str:
        if service_hint and service_hint.strip():
            return service_hint.strip().lower()
        match = _SERVICE_TOKEN_RE.search(text)
        if match:
            return match.group(1).lower()
        lower_text = text.lower()
        for chunk in retrieved_chunks:
            if chunk.service and chunk.service.lower() in lower_text:
                return chunk.service.lower()
        return "unknown"

    def _extract_suspected_change(self, text: str) -> str | None:
        for pattern in _SUSPECTED_CHANGE_PATTERNS:
            match = pattern.search(text)
            if match:
                return match.group(0)
        return None

    def _infer_blast_radius(self, text: str, primary_service: str, severity: Severity) -> str:
        match = _BLAST_RADIUS_RE.search(text)
        if match:
            return match.group(0).strip()
        if severity == "SEV-1":
            return f"widespread production impact on {primary_service}"
        if severity == "SEV-2":
            return f"partial service degradation on {primary_service}"
        if severity == "SEV-3":
            return f"localized degradation on {primary_service}"
        return f"minimal or no user impact on {primary_service}"

    def _select_runbook_chunk(
        self,
        primary_service: str,
        retrieved_chunks: Sequence[RetrievedKBChunk],
    ) -> RetrievedKBChunk | None:
        runbooks = [c for c in retrieved_chunks if c.doc_type == "runbook"]
        if not runbooks:
            return None
        for chunk in runbooks:
            if chunk.service.lower() == primary_service:
                return chunk
        return runbooks[0]

    def _select_postmortem_chunk(
        self,
        primary_service: str,
        retrieved_chunks: Sequence[RetrievedKBChunk],
    ) -> RetrievedKBChunk | None:
        postmortems = [c for c in retrieved_chunks if c.doc_type == "postmortem"]
        if not postmortems:
            return None
        for chunk in postmortems:
            if chunk.service.lower() == primary_service:
                return chunk
        return postmortems[0]

    async def extract_triage(
        self,
        incident_title: str,
        incident_body: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
        candidate_clusters: Sequence[CandidateCluster],
        repair_errors: Sequence[str] | None = None,
    ) -> LLMCompletion:
        incident_text = f"{incident_title}\n{incident_body}"
        severity = self._infer_severity(incident_text)
        category = self._infer_category(incident_text)
        primary_service = self._infer_primary_service(incident_text, service_hint, retrieved_chunks)
        suspected_change = self._extract_suspected_change(incident_text)
        blast_radius = self._infer_blast_radius(incident_text, primary_service, severity)

        runbook_chunk = self._select_runbook_chunk(primary_service, retrieved_chunks)
        postmortem_chunk = self._select_postmortem_chunk(primary_service, retrieved_chunks)

        recommended_runbook_ref = runbook_chunk.ref if runbook_chunk is not None else None
        matched_postmortem_slug = (
            postmortem_chunk.doc_slug if postmortem_chunk is not None else None
        )

        sim_threshold = 0.88 if primary_service == "unknown" else 0.82
        is_duplicate = any(
            (cluster.primary_service == primary_service and cluster.similarity >= sim_threshold)
            for cluster in candidate_clusters
        )

        drop_kb_evidence = False
        if repair_errors:
            joined_errors = "\n".join(repair_errors).lower()
            if "suspected_change" in joined_errors:
                suspected_change = None
            if "recommended_runbook_ref" in joined_errors:
                recommended_runbook_ref = None
            if "matched_postmortem_slug" in joined_errors:
                matched_postmortem_slug = None
            if "kb_chunk" in joined_errors:
                drop_kb_evidence = True

        evidence: list[EvidenceDraft] = []
        incident_quote = _first_verbatim_snippet(incident_body) or _first_verbatim_snippet(
            incident_title
        )
        if incident_quote:
            evidence.append(
                EvidenceDraft(
                    field_name="severity",
                    source_kind="incident_body",
                    source_ref="incident_body",
                    verbatim_quote=incident_quote,
                )
            )

        if suspected_change is not None:
            evidence.append(
                EvidenceDraft(
                    field_name="suspected_change",
                    source_kind="incident_body",
                    source_ref="incident_body",
                    verbatim_quote=suspected_change,
                )
            )

        if (
            not drop_kb_evidence
            and runbook_chunk is not None
            and recommended_runbook_ref is not None
        ):
            kb_quote = _first_verbatim_snippet(runbook_chunk.content)
            if kb_quote:
                evidence.append(
                    EvidenceDraft(
                        field_name="recommended_runbook_ref",
                        source_kind="kb_chunk",
                        source_ref=runbook_chunk.ref,
                        verbatim_quote=kb_quote,
                    )
                )

        summary = (
            f"{severity} {category} incident affecting {primary_service}: "
            f"{incident_title.strip()}"
        )
        draft = TriageDraft(
            severity=severity,
            category=category,
            primary_service=primary_service,
            suspected_change=suspected_change,
            blast_radius=blast_radius,
            is_duplicate=is_duplicate,
            matched_postmortem_slug=matched_postmortem_slug,
            recommended_runbook_ref=recommended_runbook_ref,
            summary=summary,
            evidence=evidence,
        )

        return LLMCompletion(
            draft=draft,
            model_name=self.model_name,
            prompt_tokens=0,
            completion_tokens=0,
            estimated_cost_usd=0.0,
        )


class OpenAICompatibleLLMProvider:
    """OpenAI-compatible Chat Completions adapter over httpx.AsyncClient."""

    def __init__(
        self,
        api_key: str,
        model: str = _DEFAULT_OPENAI_MODEL,
        base_url: str = "https://api.openai.com/v1",
        *,
        client: httpx.AsyncClient | None = None,
        max_retries: int = 2,
        timeout_s: float = 45.0,
    ) -> None:
        self.api_key = api_key
        self.model = model
        self.base_url = base_url.rstrip("/")
        self._client = client
        self._max_retries = max_retries
        self._timeout_s = timeout_s

    async def extract_triage(
        self,
        incident_title: str,
        incident_body: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
        candidate_clusters: Sequence[CandidateCluster],
        repair_errors: Sequence[str] | None = None,
    ) -> LLMCompletion:
        payload: dict[str, object] = {
            "model": self.model,
            "temperature": 0.0,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": _build_system_prompt()},
                {
                    "role": "user",
                    "content": _build_user_prompt(
                        incident_title,
                        incident_body,
                        service_hint,
                        retrieved_chunks,
                        candidate_clusters,
                        repair_errors,
                    ),
                },
            ],
        }
        body = await _post_json_with_retries(
            url=f"{self.base_url}/chat/completions",
            payload=payload,
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
            client=self._client,
            max_retries=self._max_retries,
            timeout_s=self._timeout_s,
        )

        choices = body.get("choices")
        if not isinstance(choices, list) or not choices:
            raise ValueError("OpenAI response missing choices")
        first = choices[0]
        if not isinstance(first, dict):
            raise ValueError("OpenAI response choice is not an object")
        message = first.get("message")
        if not isinstance(message, dict) or not isinstance(message.get("content"), str):
            raise ValueError("OpenAI response missing message content")

        draft = _parse_triage_draft(message["content"])

        usage = body.get("usage")
        prompt_tokens = 0
        completion_tokens = 0
        if isinstance(usage, dict):
            raw_pt = usage.get("prompt_tokens", 0)
            raw_ct = usage.get("completion_tokens", 0)
            prompt_tokens = int(raw_pt) if isinstance(raw_pt, int) else 0
            completion_tokens = int(raw_ct) if isinstance(raw_ct, int) else 0

        return LLMCompletion(
            draft=draft,
            model_name=self.model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            estimated_cost_usd=_estimate_cost_usd(self.model, prompt_tokens, completion_tokens),
        )


class GeminiLLMProvider:
    """Google Gemini generateContent adapter using x-goog-api-key header."""

    def __init__(
        self,
        api_key: str,
        model: str = _DEFAULT_GEMINI_MODEL,
        *,
        base_url: str = "https://generativelanguage.googleapis.com/v1beta",
        client: httpx.AsyncClient | None = None,
        max_retries: int = 2,
        timeout_s: float = 45.0,
    ) -> None:
        self.api_key = api_key
        self.model = model
        self.base_url = base_url.rstrip("/")
        self._client = client
        self._max_retries = max_retries
        self._timeout_s = timeout_s

    async def extract_triage(
        self,
        incident_title: str,
        incident_body: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
        candidate_clusters: Sequence[CandidateCluster],
        repair_errors: Sequence[str] | None = None,
    ) -> LLMCompletion:
        model_path = self.model if self.model.startswith("models/") else f"models/{self.model}"
        payload: dict[str, object] = {
            "systemInstruction": {"parts": [{"text": _build_system_prompt()}]},
            "contents": [
                {
                    "role": "user",
                    "parts": [
                        {
                            "text": _build_user_prompt(
                                incident_title,
                                incident_body,
                                service_hint,
                                retrieved_chunks,
                                candidate_clusters,
                                repair_errors,
                            )
                        }
                    ],
                }
            ],
            "generationConfig": {
                "temperature": 0.0,
                "responseMimeType": "application/json",
            },
        }

        body = await _post_json_with_retries(
            url=f"{self.base_url}/{model_path}:generateContent",
            payload=payload,
            headers={
                "Content-Type": "application/json",
                "x-goog-api-key": self.api_key,
            },
            client=self._client,
            max_retries=self._max_retries,
            timeout_s=self._timeout_s,
        )

        candidates = body.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            raise ValueError("Gemini response missing candidates")
        first = candidates[0]
        if not isinstance(first, dict):
            raise ValueError("Gemini candidate is not an object")
        content = first.get("content")
        if not isinstance(content, dict):
            raise ValueError("Gemini candidate missing content")
        parts = content.get("parts")
        if not isinstance(parts, list) or not parts or not isinstance(parts[0], dict):
            raise ValueError("Gemini candidate missing content parts")
        raw_text = parts[0].get("text")
        if not isinstance(raw_text, str):
            raise ValueError("Gemini response missing text part")

        draft = _parse_triage_draft(raw_text)

        usage = body.get("usageMetadata")
        prompt_tokens = 0
        completion_tokens = 0
        if isinstance(usage, dict):
            raw_pt = usage.get("promptTokenCount", 0)
            raw_ct = usage.get("candidatesTokenCount", 0)
            prompt_tokens = int(raw_pt) if isinstance(raw_pt, int) else 0
            completion_tokens = int(raw_ct) if isinstance(raw_ct, int) else 0

        return LLMCompletion(
            draft=draft,
            model_name=self.model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            estimated_cost_usd=_estimate_cost_usd(self.model, prompt_tokens, completion_tokens),
        )


class AnthropicLLMProvider:
    """Anthropic Messages API adapter over httpx.AsyncClient."""

    def __init__(
        self,
        api_key: str,
        model: str = _DEFAULT_ANTHROPIC_MODEL,
        *,
        base_url: str = "https://api.anthropic.com/v1",
        client: httpx.AsyncClient | None = None,
        max_retries: int = 2,
        timeout_s: float = 45.0,
    ) -> None:
        self.api_key = api_key
        self.model = model
        self.base_url = base_url.rstrip("/")
        self._client = client
        self._max_retries = max_retries
        self._timeout_s = timeout_s

    async def extract_triage(
        self,
        incident_title: str,
        incident_body: str,
        service_hint: str | None,
        retrieved_chunks: Sequence[RetrievedKBChunk],
        candidate_clusters: Sequence[CandidateCluster],
        repair_errors: Sequence[str] | None = None,
    ) -> LLMCompletion:
        payload: dict[str, object] = {
            "model": self.model,
            "max_tokens": 2048,
            "temperature": 0.0,
            "system": _build_system_prompt(),
            "messages": [
                {
                    "role": "user",
                    "content": _build_user_prompt(
                        incident_title,
                        incident_body,
                        service_hint,
                        retrieved_chunks,
                        candidate_clusters,
                        repair_errors,
                    ),
                }
            ],
        }

        body = await _post_json_with_retries(
            url=f"{self.base_url}/messages",
            payload=payload,
            headers={
                "x-api-key": self.api_key,
                "anthropic-version": "2023-06-01",
                "Content-Type": "application/json",
            },
            client=self._client,
            max_retries=self._max_retries,
            timeout_s=self._timeout_s,
        )

        content = body.get("content")
        if not isinstance(content, list) or not content:
            raise ValueError("Anthropic response missing content blocks")

        raw_text: str | None = None
        for block in content:
            if isinstance(block, dict) and block.get("type") == "text":
                text_val = block.get("text")
                if isinstance(text_val, str):
                    raw_text = text_val
                    break
        if raw_text is None:
            raise ValueError("Anthropic response missing text block")

        draft = _parse_triage_draft(raw_text)

        usage = body.get("usage")
        prompt_tokens = 0
        completion_tokens = 0
        if isinstance(usage, dict):
            raw_pt = usage.get("input_tokens", 0)
            raw_ct = usage.get("output_tokens", 0)
            prompt_tokens = int(raw_pt) if isinstance(raw_pt, int) else 0
            completion_tokens = int(raw_ct) if isinstance(raw_ct, int) else 0

        return LLMCompletion(
            draft=draft,
            model_name=self.model,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            estimated_cost_usd=_estimate_cost_usd(self.model, prompt_tokens, completion_tokens),
        )


def build_llm_provider(settings: Settings) -> LLMProvider:
    """Instantiate the configured LLMProvider from runtime Settings."""
    if settings.llm_provider == "offline":
        return RuleBackedReplayLLMProvider()
    if settings.llm_provider == "openai":
        if not settings.openai_api_key:
            raise ValueError("CAIRN_OPENAI_API_KEY is required when CAIRN_LLM_PROVIDER=openai")
        return OpenAICompatibleLLMProvider(
            api_key=settings.openai_api_key,
            model=settings.llm_model or _DEFAULT_OPENAI_MODEL,
            base_url=settings.openai_base_url,
        )
    if settings.llm_provider == "gemini":
        if not settings.gemini_api_key:
            raise ValueError("CAIRN_GEMINI_API_KEY is required when CAIRN_LLM_PROVIDER=gemini")
        return GeminiLLMProvider(
            api_key=settings.gemini_api_key,
            model=settings.llm_model or _DEFAULT_GEMINI_MODEL,
        )
    if settings.llm_provider == "anthropic":
        if not settings.anthropic_api_key:
            raise ValueError(
                "CAIRN_ANTHROPIC_API_KEY is required when CAIRN_LLM_PROVIDER=anthropic"
            )
        return AnthropicLLMProvider(
            api_key=settings.anthropic_api_key,
            model=settings.llm_model or _DEFAULT_ANTHROPIC_MODEL,
        )
    raise ValueError(f"Unsupported llm_provider: {settings.llm_provider}")
