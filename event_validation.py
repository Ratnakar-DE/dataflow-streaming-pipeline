"""Parse and validate one streaming event.

Kept dependency-free and separate from the Beam pipeline so the rules
can be unit-tested without a runner. Returns either a cleaned event
dict or a dead-letter record explaining exactly why it was rejected —
"bad data" is not an actionable error message at 2 a.m.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

REQUIRED_FIELDS = ("event_id", "event_type", "event_time", "customer_id")


def parse_event(raw: bytes) -> tuple[dict | None, dict | None]:
    """Return (event, None) on success or (None, dead_letter) on failure."""
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, _dead_letter(raw, f"unparseable_json: {exc}")

    if not isinstance(payload, dict):
        return None, _dead_letter(raw, "payload_not_an_object")

    missing = [f for f in REQUIRED_FIELDS if payload.get(f) in (None, "")]
    if missing:
        return None, _dead_letter(raw, f"missing_fields: {','.join(missing)}")

    try:
        event_time = _parse_timestamp(str(payload["event_time"]))
    except ValueError:
        return None, _dead_letter(raw, "invalid_event_time")

    amount = payload.get("amount")
    if amount is not None and not isinstance(amount, (int, float)):
        return None, _dead_letter(raw, "amount_not_numeric")

    event = {
        "event_id": str(payload["event_id"]),
        "event_type": str(payload["event_type"]),
        "event_time": event_time.isoformat(),
        "customer_id": str(payload["customer_id"]),
        "amount": float(amount) if amount is not None else None,
    }
    return event, None


def _parse_timestamp(value: str) -> datetime:
    # Accept ISO-8601 with a trailing Z, the shape most producers emit.
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _dead_letter(raw: bytes, reason: str) -> dict:
    return {
        "raw_payload": raw.decode("utf-8", errors="replace"),
        "failure_reason": reason,
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
