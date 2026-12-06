"""Declarative configuration objects shared by the DSL and the engine."""

from __future__ import annotations

from dataclasses import dataclass, fields

from queueclient.constants import (
    DEFAULT_MAX_MESSAGE_BYTES,
    HARD_MAX_MESSAGE_BYTES,
    HARD_MAX_QUEUE_BYTES,
    HARD_MAX_QUEUE_MESSAGES,
    HARD_MAX_SEGMENT_BYTES,
    MAX_DELAY_MS,
    MAX_DELIVERIES,
    MIN_SEGMENT_BYTES,
)
from queueclient.errors import ValidationError
from queueclient.names import validate_name, validate_routing_key, validate_token


def _bool(name: str, value: object) -> bool:
    if not isinstance(value, bool):
        raise ValidationError(f"{name} must be a boolean")
    return value


def _int(name: str, value: object, lo: int, hi: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValidationError(f"{name} must be an integer")
    if value < lo or value > hi:
        raise ValidationError(f"{name} must be between {lo} and {hi}")
    return value


def _choice(name: str, value: object, allowed: set[str]) -> str:
    if not isinstance(value, str) or value not in allowed:
        joined = ", ".join(sorted(allowed))
        raise ValidationError(f"{name} must be one of: {joined}")
    return value


def _reject_unknown(cls: type, data: dict) -> None:
    known = {item.name for item in fields(cls)}
    extra = sorted(set(data) - known)
    if extra:
        raise ValidationError(f"unknown fields: {', '.join(extra)}")


@dataclass(frozen=True)
class QueueSpec:
    """Limits and delivery policy for one queue."""

    name: str
    delivery: str = "competing"
    durable: bool = True
    max_length: int = 0
    max_bytes: int = 0
    max_message_bytes: int = DEFAULT_MAX_MESSAGE_BYTES
    message_ttl_ms: int = 0
    retention_ms: int = 0
    dead_letter: str = ""
    max_deliveries: int = 5
    retry_delay_ms: int = 0
    retry_multiplier: int = 2
    retry_max_delay_ms: int = 60_000
    overflow: str = "reject"
    nack_without_requeue: str = "drop"
    segment_max_bytes: int = DEFAULT_MAX_MESSAGE_BYTES

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", validate_name("queue", self.name))
        object.__setattr__(
            self, "delivery", _choice("delivery", self.delivery, {"competing", "broadcast"})
        )
        object.__setattr__(self, "durable", _bool("durable", self.durable))
        object.__setattr__(
            self, "max_length", _int("max_length", self.max_length, 0, HARD_MAX_QUEUE_MESSAGES)
        )
        object.__setattr__(
            self, "max_bytes", _int("max_bytes", self.max_bytes, 0, HARD_MAX_QUEUE_BYTES)
        )
        object.__setattr__(
            self,
            "max_message_bytes",
            _int("max_message_bytes", self.max_message_bytes, 1, HARD_MAX_MESSAGE_BYTES),
        )
        object.__setattr__(
            self, "message_ttl_ms", _int("message_ttl_ms", self.message_ttl_ms, 0, MAX_DELAY_MS)
        )
        object.__setattr__(
            self, "retention_ms", _int("retention_ms", self.retention_ms, 0, MAX_DELAY_MS)
        )
        if self.dead_letter:
            object.__setattr__(self, "dead_letter", validate_name("queue", self.dead_letter))
            if self.dead_letter == self.name:
                raise ValidationError("a queue cannot be its own dead-letter queue")
        else:
            object.__setattr__(self, "dead_letter", "")
        object.__setattr__(
            self, "max_deliveries", _int("max_deliveries", self.max_deliveries, 1, MAX_DELIVERIES)
        )
        object.__setattr__(
            self, "retry_delay_ms", _int("retry_delay_ms", self.retry_delay_ms, 0, MAX_DELAY_MS)
        )
        object.__setattr__(
            self, "retry_multiplier", _int("retry_multiplier", self.retry_multiplier, 1, 100)
        )
        object.__setattr__(
            self,
            "retry_max_delay_ms",
            _int("retry_max_delay_ms", self.retry_max_delay_ms, 0, MAX_DELAY_MS),
        )
        if self.retry_max_delay_ms < self.retry_delay_ms:
            raise ValidationError("retry_max_delay_ms must be at least retry_delay_ms")
        object.__setattr__(
            self, "overflow", _choice("overflow", self.overflow, {"reject", "drop_head"})
        )
        object.__setattr__(
            self,
            "nack_without_requeue",
            _choice("nack_without_requeue", self.nack_without_requeue, {"drop", "dead_letter"}),
        )
        object.__setattr__(
            self,
            "segment_max_bytes",
            _int(
                "segment_max_bytes",
                self.segment_max_bytes,
                MIN_SEGMENT_BYTES,
                HARD_MAX_SEGMENT_BYTES,
            ),
        )

    def to_dict(self) -> dict[str, object]:
        return {item.name: getattr(self, item.name) for item in fields(self)}

    @classmethod
    def from_dict(cls, data: object) -> QueueSpec:
        if not isinstance(data, dict):
            raise ValidationError("queue spec must be an object")
        _reject_unknown(cls, data)
        return cls(**data)


@dataclass(frozen=True)
class ExchangeSpec:
    """Routing endpoint that copies a publish into zero or more queues."""

    name: str
    type: str = "direct"
    unroutable: str = "error"
    builtin: bool = False

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", validate_name("exchange", self.name))
        object.__setattr__(
            self,
            "type",
            _choice("type", self.type, {"direct", "topic", "fanout", "headers"}),
        )
        object.__setattr__(
            self, "unroutable", _choice("unroutable", self.unroutable, {"error", "drop"})
        )
        object.__setattr__(self, "builtin", _bool("builtin", self.builtin))

    def equivalent(self, other: ExchangeSpec) -> bool:
        return (
            self.name == other.name
            and self.type == other.type
            and self.unroutable == other.unroutable
        )

    def to_dict(self) -> dict[str, object]:
        return {item.name: getattr(self, item.name) for item in fields(self)}

    @classmethod
    def from_dict(cls, data: object) -> ExchangeSpec:
        if not isinstance(data, dict):
            raise ValidationError("exchange spec must be an object")
        _reject_unknown(cls, data)
        return cls(**data)


def _freeze_arguments(value: object) -> tuple[tuple[str, str], ...]:
    if value is None:
        return ()
    if isinstance(value, dict):
        pairs = list(value.items())
    elif isinstance(value, (list, tuple)):
        pairs = []
        for item in value:
            if not isinstance(item, (list, tuple)) or len(item) != 2:
                raise ValidationError("binding arguments must be key and value pairs")
            pairs.append((item[0], item[1]))
    else:
        raise ValidationError("binding arguments must be a mapping")
    frozen: list[tuple[str, str]] = []
    seen: set[str] = set()
    for key, raw in pairs:
        if not isinstance(key, str) or not isinstance(raw, str):
            raise ValidationError("binding arguments must be strings")
        if not key or len(key) > 128 or len(raw) > 4096:
            raise ValidationError("binding argument is empty or too long")
        if any(ord(ch) < 32 for ch in key):
            raise ValidationError("binding argument name contains control characters")
        if key in seen:
            raise ValidationError("duplicate binding argument")
        seen.add(key)
        frozen.append((key, raw))
    frozen.sort()
    return tuple(frozen)


@dataclass(frozen=True)
class BindingSpec:
    """Subscription of one queue to one exchange."""

    exchange: str
    queue: str
    routing_key: str = ""
    match: str = "all"
    arguments: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "exchange", validate_name("exchange", self.exchange))
        object.__setattr__(self, "queue", validate_name("queue", self.queue))
        object.__setattr__(self, "routing_key", validate_routing_key(self.routing_key))
        object.__setattr__(self, "match", _choice("match", self.match, {"all", "any"}))
        object.__setattr__(self, "arguments", _freeze_arguments(self.arguments))

    def identity(self) -> tuple:
        return (self.exchange, self.queue, self.routing_key, self.match, self.arguments)

    def to_dict(self) -> dict[str, object]:
        return {
            "exchange": self.exchange,
            "queue": self.queue,
            "routing_key": self.routing_key,
            "match": self.match,
            "arguments": {key: value for key, value in self.arguments},
        }

    @classmethod
    def from_dict(cls, data: object) -> BindingSpec:
        if not isinstance(data, dict):
            raise ValidationError("binding spec must be an object")
        _reject_unknown(cls, data)
        return cls(**data)


@dataclass(frozen=True)
class GroupSpec:
    """How a named group of consumers shares a queue."""

    name: str
    queue: str
    prefetch: int = 1
    visibility_timeout_ms: int = 30_000
    max_inflight: int = 64
    start: str = "earliest"

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", validate_name("group", self.name))
        object.__setattr__(self, "queue", validate_name("queue", self.queue))
        object.__setattr__(self, "prefetch", _int("prefetch", self.prefetch, 1, 256))
        object.__setattr__(
            self,
            "visibility_timeout_ms",
            _int("visibility_timeout_ms", self.visibility_timeout_ms, 1, MAX_DELAY_MS),
        )
        object.__setattr__(
            self, "max_inflight", _int("max_inflight", self.max_inflight, 1, 10_000)
        )
        object.__setattr__(self, "start", _choice("start", self.start, {"earliest", "latest"}))

    def to_dict(self) -> dict[str, object]:
        return {item.name: getattr(self, item.name) for item in fields(self)}

    @classmethod
    def from_dict(cls, data: object) -> GroupSpec:
        if not isinstance(data, dict):
            raise ValidationError("group spec must be an object")
        _reject_unknown(cls, data)
        return cls(**data)


@dataclass(frozen=True)
class ProducerSpec:
    """Default publish settings selected by name from a configuration script."""

    name: str
    queue: str = ""
    exchange: str = ""
    routing_key: str = ""
    content_type: str = ""
    compression: str = ""
    priority: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "name", validate_name("producer", self.name))
        if self.queue:
            object.__setattr__(self, "queue", validate_name("queue", self.queue))
        if self.exchange:
            object.__setattr__(self, "exchange", validate_name("exchange", self.exchange))
        object.__setattr__(self, "routing_key", validate_routing_key(self.routing_key))
        if not isinstance(self.content_type, str) or len(self.content_type) > 128:
            raise ValidationError("content_type is invalid")
        object.__setattr__(
            self,
            "compression",
            _choice("compression", self.compression, {"", "none", "zlib"}),
        )
        if self.compression == "none":
            object.__setattr__(self, "compression", "")
        object.__setattr__(self, "priority", _int("priority", self.priority, 0, 9))

    def to_dict(self) -> dict[str, object]:
        return {item.name: getattr(self, item.name) for item in fields(self)}


def builtin_exchanges() -> tuple[ExchangeSpec, ...]:
    """Exchanges created automatically the first time an engine opens."""
    return (
        ExchangeSpec("direct", type="direct", unroutable="error", builtin=True),
        ExchangeSpec("topic", type="topic", unroutable="error", builtin=True),
        ExchangeSpec("fanout", type="fanout", unroutable="error", builtin=True),
        ExchangeSpec("headers", type="headers", unroutable="error", builtin=True),
    )


def effective_ttl_ms(spec: QueueSpec, explicit: int | None) -> int:
    """Resolve a publish TTL. Zero means the message does not expire."""
    ttl = spec.message_ttl_ms if explicit is None else explicit
    if isinstance(ttl, bool) or not isinstance(ttl, int):
        raise ValidationError("ttl_ms must be an integer")
    if ttl < 0 or ttl > MAX_DELAY_MS:
        raise ValidationError("ttl_ms is out of range")
    return ttl
