"""Checks for caller-supplied messages before they touch storage."""

from __future__ import annotations

from queueclient.constants import (
    MAX_CONTENT_TYPE,
    MAX_DELAY_MS,
    MAX_HEADER_COUNT,
    MAX_HEADER_KEY,
    MAX_HEADER_VALUE,
)
from queueclient.errors import ValidationError
from queueclient.names import validate_routing_key, validate_token


def validate_headers(headers: object) -> dict[str, str]:
    """Copy headers after checking size and character limits."""
    if headers is None:
        return {}
    if not isinstance(headers, dict):
        raise ValidationError("headers must be a mapping of strings")
    if len(headers) > MAX_HEADER_COUNT:
        raise ValidationError("too many headers")
    cleaned: dict[str, str] = {}
    for key, value in headers.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise ValidationError("header names and values must be strings")
        if not key or len(key) > MAX_HEADER_KEY or len(value) > MAX_HEADER_VALUE:
            raise ValidationError("header name or value is empty or too long")
        if any(ord(ch) < 32 or ord(ch) == 127 for ch in key):
            raise ValidationError("header name contains control characters")
        cleaned[key] = value
    return cleaned


def validate_content_type(value: object) -> str:
    if not isinstance(value, str) or not value or len(value) > MAX_CONTENT_TYPE:
        raise ValidationError("content_type is invalid")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValidationError("content_type contains control characters")
    return value


def validate_priority(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > 9:
        raise ValidationError("priority must be an integer from 0 through 9")
    return value


def validate_delay(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > MAX_DELAY_MS:
        raise ValidationError("delay_ms is out of range")
    return value


def validate_optional_ttl(value: object) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0 or value > MAX_DELAY_MS:
        raise ValidationError("ttl_ms is out of range")
    return value


def validate_visibility(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > MAX_DELAY_MS:
        raise ValidationError("visibility_timeout_ms is out of range")
    return value


def validate_publish_identity(correlation_id: object, reply_to: object, consumer_id: object) -> tuple[str, str, str]:
    return (
        validate_token("correlation_id", correlation_id),
        validate_token("reply_to", reply_to),
        validate_token("consumer_id", consumer_id),
    )


def validate_routing(value: object, *, allow_empty: bool) -> str:
    return validate_routing_key(value, allow_empty=allow_empty)
