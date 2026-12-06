"""Encode caller objects into stored bytes."""

from __future__ import annotations

import json
import math
import zlib
from typing import Any

from queueclient.constants import HARD_MAX_MESSAGE_BYTES
from queueclient.errors import ValidationError
from queueclient.message import PublishRequest
from queueclient.validate import (
    validate_content_type,
    validate_delay,
    validate_headers,
    validate_optional_ttl,
    validate_priority,
    validate_publish_identity,
    validate_routing,
)


def _json_ready(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool, int)) and not isinstance(value, bool):
        return value
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValidationError("payload numbers must be finite")
        return value
    if isinstance(value, (list, tuple)):
        return [_json_ready(item) for item in value]
    if isinstance(value, dict):
        if not all(isinstance(key, str) for key in value):
            raise ValidationError("JSON object keys must be strings")
        return {key: _json_ready(item) for key, item in value.items()}
    raise ValidationError("payload type is not supported")


def encode_payload(
    body: object,
    content_type: str | None = None,
    compression: str | None = None,
) -> tuple[bytes, str, str, int]:
    """Return stored bytes, content type, encoding, and the uncompressed size."""
    if isinstance(body, memoryview):
        body = body.tobytes()
    if isinstance(body, (bytes, bytearray)):
        raw = bytes(body)
        ctype = content_type or "application/octet-stream"
    elif isinstance(body, str):
        raw = body.encode("utf-8")
        ctype = content_type or "text/plain; charset=utf-8"
    elif isinstance(body, (dict, list, tuple)) or body is None or isinstance(body, (int, float, bool)):
        raw = json.dumps(
            _json_ready(body),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        ctype = content_type or "application/json"
    else:
        raise ValidationError("payload type is not supported")
    logical = len(raw)
    if logical > HARD_MAX_MESSAGE_BYTES:
        raise ValidationError("payload exceeds the hard size limit")
    if content_type is not None:
        ctype = validate_content_type(content_type)
    else:
        ctype = validate_content_type(ctype)
    encoding = ""
    if compression in (None, "", "none", "identity"):
        stored = raw
    elif compression == "zlib":
        stored = zlib.compress(raw, level=6)
        encoding = "zlib"
    else:
        raise ValidationError("unsupported compression")
    if len(stored) > HARD_MAX_MESSAGE_BYTES:
        raise ValidationError("stored payload exceeds the hard size limit")
    return stored, ctype, encoding, logical


def build_request(
    body: object,
    *,
    queue: str = "",
    exchange: str = "",
    headers: dict[str, str] | None = None,
    content_type: str | None = None,
    compression: str | None = None,
    priority: int = 0,
    routing_key: str = "",
    delay_ms: int = 0,
    ttl_ms: int | None = None,
    correlation_id: str = "",
    reply_to: str = "",
    mandatory: bool | None = None,
) -> PublishRequest:
    """Validate and encode one publish into a `PublishRequest`."""
    if queue and exchange:
        raise ValidationError("set queue or exchange, not both")
    if not queue and not exchange:
        raise ValidationError("queue or exchange is required")
    stored, ctype, encoding, logical = encode_payload(body, content_type, compression)
    correlation, reply, _consumer = validate_publish_identity(correlation_id, reply_to, "consumer")
    if mandatory is not None and not isinstance(mandatory, bool):
        raise ValidationError("mandatory must be a boolean")
    return PublishRequest(
        body=stored,
        headers=validate_headers(headers),
        content_type=ctype,
        content_encoding=encoding,
        priority=validate_priority(priority),
        routing_key=validate_routing(routing_key, allow_empty=True),
        delay_ms=validate_delay(delay_ms),
        ttl_ms=validate_optional_ttl(ttl_ms),
        correlation_id=correlation,
        reply_to=reply,
        queue=queue,
        exchange=exchange,
        mandatory=mandatory,
        logical_size=logical,
    )
