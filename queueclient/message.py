"""Publish requests and deliveries returned to callers."""

from __future__ import annotations

import json
import zlib
from dataclasses import dataclass, field

from queueclient.constants import DECOMPRESS_LIMIT
from queueclient.errors import ValidationError


def decode_payload(body: bytes, content_encoding: str, limit: int = DECOMPRESS_LIMIT) -> bytes:
    """Return the stored body, decompressing zlib when requested."""
    if content_encoding in ("", "identity"):
        return body
    if content_encoding != "zlib":
        raise ValidationError("unsupported content encoding")
    try:
        decompressor = zlib.decompressobj()
        decoded = decompressor.decompress(body, limit + 1)
        if decompressor.unconsumed_tail or len(decoded) > limit:
            raise ValidationError("decompressed payload is too large")
        decoded += decompressor.flush()
    except zlib.error as exc:
        raise ValidationError("payload could not be decompressed") from None
    if len(decoded) > limit:
        raise ValidationError("decompressed payload is too large")
    return decoded


@dataclass
class PublishRequest:
    """One fully encoded publish waiting for the engine."""

    body: bytes
    headers: dict[str, str]
    content_type: str
    content_encoding: str
    priority: int
    routing_key: str
    delay_ms: int
    ttl_ms: int | None
    correlation_id: str
    reply_to: str
    queue: str
    exchange: str
    mandatory: bool | None
    logical_size: int

    def clone(self) -> PublishRequest:
        return PublishRequest(
            body=self.body,
            headers=dict(self.headers),
            content_type=self.content_type,
            content_encoding=self.content_encoding,
            priority=self.priority,
            routing_key=self.routing_key,
            delay_ms=self.delay_ms,
            ttl_ms=self.ttl_ms,
            correlation_id=self.correlation_id,
            reply_to=self.reply_to,
            queue=self.queue,
            exchange=self.exchange,
            mandatory=self.mandatory,
            logical_size=self.logical_size,
        )


@dataclass(frozen=True)
class PublishResult:
    """Identity of one stored copy of a publish."""

    message_id: str
    queue: str
    offset: int
    seq: int


@dataclass
class Delivery:
    """A claimed message that must be acknowledged, rejected, or allowed to time out."""

    delivery_tag: str
    queue: str
    group: str
    message_id: str
    body: bytes
    headers: dict[str, str]
    offset: int
    attempt: int
    routing_key: str
    content_type: str
    content_encoding: str
    correlation_id: str
    reply_to: str
    created_at_ms: int
    ready_at_ms: int
    expire_at_ms: int | None
    priority: int
    consumer_id: str

    @property
    def redelivered(self) -> bool:
        return self.attempt > 1

    def payload(self) -> bytes:
        return decode_payload(self.body, self.content_encoding)

    def text(self) -> str:
        return self.payload().decode("utf-8")

    def json(self) -> object:
        return json.loads(self.text())


@dataclass
class PeekedMessage:
    """A stored message observed without claiming it."""

    message_id: str
    queue: str
    offset: int
    body: bytes
    headers: dict[str, str]
    attempt: int
    routing_key: str
    content_type: str
    content_encoding: str
    correlation_id: str
    reply_to: str
    created_at_ms: int
    ready_at_ms: int
    expire_at_ms: int | None
    priority: int
    delayed: bool

    def payload(self) -> bytes:
        return decode_payload(self.body, self.content_encoding)

    def text(self) -> str:
        return self.payload().decode("utf-8")

    def json(self) -> object:
        return json.loads(self.text())


@dataclass
class PollRequest:
    """Arguments for one poll, after middleware has seen them."""

    queue: str
    group: str
    limit: int | None = None
    visibility_timeout_ms: int | None = None
    consumer_id: str = "consumer"
    group_defaults: dict[str, object] = field(default_factory=dict)
