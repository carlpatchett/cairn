"""Markdown knowledge-base chunker with deterministic section anchor disambiguation."""

from __future__ import annotations

import re
from dataclasses import dataclass

_HEADING_RE = re.compile(r"^(#{1,3})\s+(.+?)\s*#*\s*$")
_FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")


@dataclass(frozen=True, slots=True)
class KBChunkDraft:
    """A single heading-delimited section extracted from a markdown KB document."""

    doc_slug: str
    section_anchor: str
    heading: str
    content: str


def _slugify(text: str) -> str:
    slug = _NON_ALNUM_RE.sub("-", text.lower()).strip("-")
    return slug or "section"


def chunk_markdown(doc_slug: str, raw_markdown: str) -> list[KBChunkDraft]:
    """Split markdown on #/##/### headings outside fenced code blocks."""
    if not raw_markdown.strip():
        return []

    sections: list[tuple[str, str, list[str]]] = []
    current_heading: str | None = None
    current_lines: list[str] = []

    in_fence = False
    fence_char = ""
    fence_len = 0

    for line in raw_markdown.splitlines():
        fence_match = _FENCE_RE.match(line)
        if fence_match:
            marker = fence_match.group(1)
            if not in_fence:
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
            elif marker[0] == fence_char and len(marker) >= fence_len:
                in_fence = False
                fence_char = ""
                fence_len = 0
            current_lines.append(line)
            continue

        if not in_fence:
            heading_match = _HEADING_RE.match(line)
            if heading_match:
                if current_heading is not None:
                    sections.append((current_heading, _slugify(current_heading), current_lines))
                elif any(ln.strip() for ln in current_lines):
                    sections.append((doc_slug, _slugify(doc_slug), current_lines))
                current_heading = heading_match.group(2).strip()
                current_lines = []
                continue

        current_lines.append(line)

    if current_heading is not None:
        sections.append((current_heading, _slugify(current_heading), current_lines))
    elif any(ln.strip() for ln in current_lines):
        sections.append((doc_slug, _slugify(doc_slug), current_lines))

    used_anchors: set[str] = set()
    anchor_counts: dict[str, int] = {}
    chunks: list[KBChunkDraft] = []

    for heading, base_anchor, lines in sections:
        content = "\n".join(lines).strip()
        if not content:
            continue

        count = anchor_counts.get(base_anchor, 0) + 1
        anchor_counts[base_anchor] = count
        candidate = base_anchor if count == 1 else f"{base_anchor}-{count}"
        while candidate in used_anchors:
            count += 1
            anchor_counts[base_anchor] = count
            candidate = f"{base_anchor}-{count}"
        used_anchors.add(candidate)

        chunks.append(
            KBChunkDraft(
                doc_slug=doc_slug,
                section_anchor=candidate,
                heading=heading,
                content=content,
            )
        )

    return chunks
