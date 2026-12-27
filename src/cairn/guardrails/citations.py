"""Deterministic verbatim quote and KB anchor verification guardrail."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from cairn.models import (
    EvidenceDraft,
    RetrievedKBChunk,
    TriageDraft,
    VerifiedCitation,
)


@dataclass(slots=True)
class GuardrailResult:
    """Outcome of deterministic citation, anchor, and suspected-change verification."""

    passed: bool
    verified_citations: list[VerifiedCitation]
    sanitized_draft: TriageDraft
    errors: list[str]


def _find_normalized_span(haystack: str, needle: str) -> tuple[int, int] | None:
    """Find ``needle`` in ``haystack`` with collapsed whitespace, returning raw ``(start, end)``."""
    norm_needle = " ".join(needle.split())
    if not norm_needle:
        return None

    norm_chars: list[str] = []
    raw_starts: list[int] = []
    raw_ends: list[int] = []

    idx = 0
    length = len(haystack)
    while idx < length:
        if haystack[idx].isspace():
            end = idx + 1
            while end < length and haystack[end].isspace():
                end += 1
            if norm_chars and norm_chars[-1] != " ":
                norm_chars.append(" ")
                raw_starts.append(idx)
                raw_ends.append(end)
            idx = end
        else:
            norm_chars.append(haystack[idx])
            raw_starts.append(idx)
            raw_ends.append(idx + 1)
            idx += 1

    norm_haystack = "".join(norm_chars)
    pos = norm_haystack.find(norm_needle)
    if pos == -1:
        return None

    return raw_starts[pos], raw_ends[pos + len(norm_needle) - 1]


def verify_triage_draft(
    draft: TriageDraft,
    incident_text: str,
    retrieved_chunks: Sequence[RetrievedKBChunk],
) -> GuardrailResult:
    """Verify all evidence quotes, KB anchors, postmortem slugs, and suspected_change."""
    errors: list[str] = []
    verified_citations: list[VerifiedCitation] = []
    verified_evidence: list[EvidenceDraft] = []

    chunk_by_ref: dict[str, RetrievedKBChunk] = {chunk.ref: chunk for chunk in retrieved_chunks}
    valid_runbook_refs: set[str] = {
        chunk.ref for chunk in retrieved_chunks if chunk.doc_type == "runbook"
    }
    valid_postmortem_slugs: set[str] = {
        chunk.doc_slug for chunk in retrieved_chunks if chunk.doc_type == "postmortem"
    }

    sanitized_runbook_ref = draft.recommended_runbook_ref
    if sanitized_runbook_ref is not None and sanitized_runbook_ref not in valid_runbook_refs:
        errors.append(
            f"Unverified recommended_runbook_ref '{sanitized_runbook_ref}': "
            "not found in retrieved runbook chunks"
        )
        sanitized_runbook_ref = None

    sanitized_postmortem_slug = draft.matched_postmortem_slug
    if (
        sanitized_postmortem_slug is not None
        and sanitized_postmortem_slug not in valid_postmortem_slugs
    ):
        errors.append(
            f"Unverified matched_postmortem_slug '{sanitized_postmortem_slug}': "
            "not found in retrieved postmortem chunks"
        )
        sanitized_postmortem_slug = None

    sanitized_suspected_change = draft.suspected_change
    if sanitized_suspected_change is not None:
        change_span = _find_normalized_span(incident_text, sanitized_suspected_change)
        if change_span is None:
            errors.append(
                f"Unverified suspected_change '{sanitized_suspected_change}': "
                "does not appear verbatim in incident text"
            )
            sanitized_suspected_change = None

    for item in draft.evidence:
        if item.source_kind == "incident_body":
            span = _find_normalized_span(incident_text, item.verbatim_quote)
            if span is None:
                errors.append(
                    f"Unverified incident_body quote for field '{item.field_name}': "
                    f"{item.verbatim_quote!r}"
                )
                continue
            char_start, char_end = span
            verified_citations.append(
                VerifiedCitation(
                    field_name=item.field_name,
                    source_kind="incident_body",
                    source_ref=item.source_ref,
                    verbatim_quote=incident_text[char_start:char_end],
                    char_start=char_start,
                    char_end=char_end,
                )
            )
            verified_evidence.append(item)
        elif item.source_kind == "kb_chunk":
            chunk = chunk_by_ref.get(item.source_ref)
            if chunk is None:
                errors.append(
                    f"Unverified kb_chunk anchor '{item.source_ref}' for field "
                    f"'{item.field_name}': not found in retrieved chunks"
                )
                continue
            span = _find_normalized_span(chunk.content, item.verbatim_quote)
            if span is None:
                errors.append(
                    f"Unverified kb_chunk quote in '{item.source_ref}' for field "
                    f"'{item.field_name}': {item.verbatim_quote!r}"
                )
                continue
            char_start, char_end = span
            verified_citations.append(
                VerifiedCitation(
                    field_name=item.field_name,
                    source_kind="kb_chunk",
                    source_ref=chunk.ref,
                    verbatim_quote=chunk.content[char_start:char_end],
                    char_start=char_start,
                    char_end=char_end,
                )
            )
            verified_evidence.append(item)

    sanitized_draft = draft.model_copy(
        update={
            "suspected_change": sanitized_suspected_change,
            "recommended_runbook_ref": sanitized_runbook_ref,
            "matched_postmortem_slug": sanitized_postmortem_slug,
            "evidence": verified_evidence,
        }
    )

    return GuardrailResult(
        passed=len(errors) == 0,
        verified_citations=verified_citations,
        sanitized_draft=sanitized_draft,
        errors=errors,
    )
