"""Validators for names, routing keys, and identifiers."""

from __future__ import annotations

import re

from queueclient.constants import MAX_ID_LENGTH, MAX_NAME_LENGTH, MAX_ROUTING_KEY_LENGTH
from queueclient.errors import ValidationError

_NAME = re.compile(rf"^[A-Za-z0-9][A-Za-z0-9._-]{{0,{MAX_NAME_LENGTH - 1}}}$")


def validate_name(kind: str, value: object) -> str:
    """Return `value` when it is a safe queue, exchange, group, or producer name."""
    if not isinstance(value, str) or _NAME.fullmatch(value) is None:
        raise ValidationError(f"invalid {kind} name")
    return value


def validate_routing_key(value: object, *, allow_empty: bool = True) -> str:
    """Return a routing key that contains no control characters."""
    if not isinstance(value, str):
        raise ValidationError("routing key must be a string")
    if len(value) > MAX_ROUTING_KEY_LENGTH:
        raise ValidationError("routing key is too long")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValidationError("routing key contains control characters")
    if not allow_empty and value == "":
        raise ValidationError("routing key is required")
    return value


def validate_token(kind: str, value: object, *, allow_empty: bool = True) -> str:
    """Return a short identifier such as a correlation id or consumer id."""
    if not isinstance(value, str):
        raise ValidationError(f"{kind} must be a string")
    if len(value) > MAX_ID_LENGTH:
        raise ValidationError(f"{kind} is too long")
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in value):
        raise ValidationError(f"{kind} contains control characters")
    if not allow_empty and value == "":
        raise ValidationError(f"{kind} is required")
    return value
