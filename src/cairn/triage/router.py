"""Tier-1 deterministic fast router for unambiguous benign alerts and maintenance notices."""

from __future__ import annotations

import re
from typing import Any

from cairn.models import EvidenceDraft, TriageDraft

_NEGATED_IMPACT_RE = re.compile(
    r"\b(?:no|zero|without)\s+(?:customer|user|production|service)\s+impact\b",
    re.IGNORECASE,
)

_ESCALATION_SIGNAL_RE = re.compile(
    r"\b("
    r"outage|sev-?[12]|p[01]|critical|emergency|major\s+incident|"
    r"500|502|503|504|5xx|error\s+rate|crashloop|oomkilled|oom|deadlock|"
    r"pool\s+exhausted|connection\s+pool|timeout|timed\s+out|degraded|degradation|"
    r"data\s+loss|corruption|breach|unauthorized|401|403|cert(?:ificate)?\s+expired|"
    r"disk\s+full|all\s+pods|all\s+regions|customer\s+impact|user\s+impact|"
    r"elevated\s+latency|p99|spike|rollback|hotfix|unresponsive|failing\s+on\s+all|"
    r"replica\s+lag|saturation|packet\s+loss"
    r")\b",
    re.IGNORECASE,
)

_MAINTENANCE_RE = re.compile(
    r"\b(?:scheduled\s+maintenance|planned\s+maintenance|maintenance\s+window|routine\s+maintenance)\b",
    re.IGNORECASE,
)

_HEALTHCHECK_FLAP_RE = re.compile(
    r"\b(?:"
    r"(?:transient|single|brief|benign|intermittent)\s+(?:health\s*check|liveness\s+probe|readiness\s+probe|probe)\s+flap"
    r"|(?:health\s*check|liveness\s+probe|readiness\s+probe|probe)\s+flap"
    r")\b",
    re.IGNORECASE,
)

_AUTO_RECOVERED_RE = re.compile(
    r"\b(?:auto-?recovered|self-?recovered|recovered\s+automatically|resolved\s+automatically|false\s+positive)\b",
    re.IGNORECASE,
)

_PROBE_MENTION_RE = re.compile(
    r"\b(?:health\s*check|liveness\s+probe|readiness\s+probe|synthetic\s+probe|canary\s+probe)\b",
    re.IGNORECASE,
)

_SERVICE_TOKEN_RE = re.compile(
    r"\b([a-z][a-z0-9]+-(?:api|service|worker|webhook|indexer|gateway|proxy|scheduler|ingestor))\b",
    re.IGNORECASE,
)


def _infer_service(
    service_hint: str | None,
    text: str,
    metadata: dict[str, Any],
) -> str:
    if service_hint and service_hint.strip():
        return service_hint.strip().lower()
    meta_service = metadata.get("service")
    if isinstance(meta_service, str) and meta_service.strip():
        return meta_service.strip().lower()
    match = _SERVICE_TOKEN_RE.search(text)
    if match:
        return match.group(1).lower()
    return "unknown"


class FastRouter:
    """Deterministic Tier-1 router catching unambiguous SEV-4 benign alerts at $0.00 cost."""

    def try_route(
        self,
        title: str,
        body: str,
        service_hint: str | None,
        metadata: dict[str, Any],
    ) -> TriageDraft | None:
        """Return a SEV-4 TriageDraft for unambiguous benign notices, or None to escalate."""
        combined = f"{title}\n{body}"
        scrubbed = _NEGATED_IMPACT_RE.sub("", combined)

        if _ESCALATION_SIGNAL_RE.search(scrubbed):
            return None

        primary_service = _infer_service(service_hint, combined, metadata)

        maint_match = _MAINTENANCE_RE.search(combined)
        is_meta_maint = bool(
            metadata.get("scheduled_maintenance") is True or metadata.get("maintenance") is True
        )
        if maint_match or is_meta_maint:
            quote = (
                maint_match.group(0)
                if maint_match is not None
                else (title.strip()[:160] or body.strip()[:160])
            )
            if not quote:
                return None
            return TriageDraft(
                severity="SEV-4",
                category="scheduled_maintenance",
                primary_service=primary_service,
                suspected_change=None,
                blast_radius="none (planned maintenance window)",
                is_duplicate=False,
                matched_postmortem_slug=None,
                recommended_runbook_ref=None,
                summary=(
                    f"Scheduled maintenance notice for {primary_service}; "
                    "no incident action required."
                ),
                evidence=[
                    EvidenceDraft(
                        field_name="severity",
                        source_kind="incident_body",
                        source_ref="incident_body",
                        verbatim_quote=quote,
                    )
                ],
            )

        flap_match = _HEALTHCHECK_FLAP_RE.search(combined)
        auto_rec_match = _AUTO_RECOVERED_RE.search(combined)
        probe_match = _PROBE_MENTION_RE.search(combined)

        if flap_match or (auto_rec_match and probe_match):
            quote = (
                flap_match.group(0)
                if flap_match is not None
                else (
                    auto_rec_match.group(0)
                    if auto_rec_match is not None
                    else (title.strip()[:160] or body.strip()[:160])
                )
            )
            if not quote:
                return None
            return TriageDraft(
                severity="SEV-4",
                category="healthcheck_flap",
                primary_service=primary_service,
                suspected_change=None,
                blast_radius="none (transient benign probe flap)",
                is_duplicate=False,
                matched_postmortem_slug=None,
                recommended_runbook_ref=None,
                summary=f"Transient benign healthcheck flap on {primary_service}; auto-recovered.",
                evidence=[
                    EvidenceDraft(
                        field_name="severity",
                        source_kind="incident_body",
                        source_ref="incident_body",
                        verbatim_quote=quote,
                    )
                ],
            )

        return None
