"""Cryptographic canonical digests, W3C trace correlation, and ERP PII/field allowlist guards."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import re
import secrets
from typing import Any
from uuid import UUID

# Strict ERP sensitive field blocklist: never projected into agent/LLM payloads.
FORBIDDEN_ERP_PII_FIELDS: frozenset[str] = frozenset(
    {
        "iban",
        "acc_number",
        "bank_ids",
        "vat",
        "tax_id",
        "ssn",
        "mobile",
        "phone",
        "phone_sanitized",
        "password",
        "api_key",
        "secret",
        "access_token",
        "credit_card",
    }
)

_IBAN_RE = re.compile(r"\b[A-Z]{2}\d{2}[A-Z0-9]{12,30}\b")
_PHONE_RE = re.compile(r"(?:\+?\d{1,3}[\s-]?)?(?:\(\d{3}\)|\d{3})[\s-]?\d{3}[\s-]?\d{2}[\s-]?\d{2}")
_TRACEPARENT_RE = re.compile(r"^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$")


def _json_default(obj: Any) -> Any:
    if isinstance(obj, Decimal):
        # Preserve exact Decimal representation without float conversion.
        normalized = format(obj, "f")
        if "." in normalized:
            normalized = normalized.rstrip("0").rstrip(".") or "0"
        return normalized
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, UUID):
        return str(obj)
    if isinstance(obj, (set, frozenset)):
        return sorted(str(x) for x in obj)
    raise TypeError(f"Canonical JSON serialization unsupported for type: {type(obj).__name__}")


def canonical_json(value: Any) -> str:
    """Deterministic UTF-8 canonical JSON string safe for SHA-256 signing."""
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=_json_default,
    )


def canonical_digest(value: Any) -> str:
    """Return lowercase 64-hex SHA-256 digest of a canonicalized payload."""
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def ensure_traceparent(existing: str | None = None) -> str:
    """Validate incoming W3C traceparent or mint a fresh sampled traceparent."""
    if existing and _TRACEPARENT_RE.match(existing.strip()):
        return existing.strip()
    trace_id = secrets.token_hex(16)
    span_id = secrets.token_hex(8)
    return f"00-{trace_id}-{span_id}-01"


def extract_trace_id(traceparent: str) -> str:
    """Extract 32-char trace_id from a W3C traceparent string."""
    parts = traceparent.split("-")
    if len(parts) == 4 and len(parts[1]) == 32:
        return parts[1]
    return canonical_digest(traceparent)[:32]


def scrub_pii_text(text: str) -> str:
    """Redact accidental IBANs and phone numbers from unstructured ERP text before LLM prompts."""
    if not text:
        return text
    cleaned = _IBAN_RE.sub("[REDACTED_IBAN]", text)
    cleaned = _PHONE_RE.sub("[REDACTED_PHONE]", cleaned)
    return cleaned


def project_allowed_fields(
    record: dict[str, Any],
    allowed_fields: frozenset[str],
) -> dict[str, Any]:
    """Project an Odoo record strictly through an allowlist while hard-blocking PII fields."""
    projected: dict[str, Any] = {}
    for key, val in record.items():
        lowered = key.lower()
        if lowered in FORBIDDEN_ERP_PII_FIELDS:
            continue
        if key not in allowed_fields:
            continue
        if isinstance(val, str):
            projected[key] = scrub_pii_text(val)
        else:
            projected[key] = val
    return projected
