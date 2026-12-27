"""RFC 9562 UUIDv7 generation and URL-safe keyset pagination cursors."""

from __future__ import annotations

import base64
import json
import re
import secrets
import threading
import time
from datetime import UTC, datetime
from uuid import UUID

_UUID7_LOCK = threading.Lock()
_LAST_TS_MS = 0
_LAST_SEQ = 0

_B64URL_RE = re.compile(r"^[A-Za-z0-9_-]+={0,2}$")


class InvalidCursorError(ValueError):
    """Raised when a keyset pagination cursor cannot be decoded or validated."""


def new_uuid7() -> UUID:
    """Generate a monotonic RFC 9562 UUIDv7.

    Layout (128 bits):
      - 48 bits: big-endian Unix timestamp in milliseconds
      -  4 bits: version (0b0111)
      - 12 bits: monotonic sub-millisecond sequence (rand_a)
      -  2 bits: variant (0b10)
      - 62 bits: cryptographically random bits (rand_b)
    """
    global _LAST_TS_MS, _LAST_SEQ

    with _UUID7_LOCK:
        now_ms = time.time_ns() // 1_000_000
        if now_ms > _LAST_TS_MS:
            _LAST_TS_MS = now_ms
            _LAST_SEQ = secrets.randbits(10)
        else:
            _LAST_SEQ += 1
            if _LAST_SEQ > 0x0FFF:
                _LAST_TS_MS += 1
                _LAST_SEQ = 0
        ts_ms = _LAST_TS_MS
        seq = _LAST_SEQ

    rand_b = secrets.randbits(62)
    value = (
        ((ts_ms & 0xFFFF_FFFF_FFFF) << 80)
        | (0x7 << 76)
        | ((seq & 0x0FFF) << 64)
        | (0b10 << 62)
        | (rand_b & 0x3FFF_FFFF_FFFF_FFFF)
    )
    return UUID(int=value)


def encode_cursor(created_at: datetime, record_id: UUID) -> str:
    """Encode a (created_at, id) keyset pagination cursor as unpadded base64url JSON."""
    ts_utc = (
        created_at.replace(tzinfo=UTC)
        if created_at.tzinfo is None
        else created_at.astimezone(UTC)
    )
    payload = json.dumps(
        {"ts": ts_utc.isoformat(), "id": str(record_id)},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, UUID]:
    """Decode and validate a base64url keyset pagination cursor."""
    if not cursor or not _B64URL_RE.fullmatch(cursor):
        raise InvalidCursorError("Malformed pagination cursor encoding.")

    padded = cursor + "=" * (-len(cursor) % 4)
    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
    except Exception as exc:
        raise InvalidCursorError("Unable to decode pagination cursor payload.") from exc

    if not isinstance(data, dict):
        raise InvalidCursorError("Pagination cursor payload must be a JSON object.")

    ts_raw = data.get("ts")
    id_raw = data.get("id")
    if not isinstance(ts_raw, str) or not isinstance(id_raw, str):
        raise InvalidCursorError("Pagination cursor must contain string 'ts' and 'id' fields.")

    try:
        parsed_ts = datetime.fromisoformat(ts_raw)
        if parsed_ts.tzinfo is None:
            parsed_ts = parsed_ts.replace(tzinfo=UTC)
        else:
            parsed_ts = parsed_ts.astimezone(UTC)
        parsed_id = UUID(id_raw)
    except ValueError as exc:
        raise InvalidCursorError("Pagination cursor contains invalid timestamp or UUID.") from exc

    return parsed_ts, parsed_id
