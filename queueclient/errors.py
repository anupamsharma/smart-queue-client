"""Error types raised by the queue client.

Messages stay operational. They name the queue, exchange, or delivery involved
and do not include message payloads.
"""

from __future__ import annotations


class QueueClientError(Exception):
    """Base class for errors raised by this package."""


class ValidationError(QueueClientError):
    """A caller supplied a value the client cannot accept."""


class ConfigError(QueueClientError):
    """Declared configuration is inconsistent."""


class DslError(ConfigError):
    """A configuration script is outside the restricted Python subset."""


class StorageError(QueueClientError):
    """A storage operation could not be completed."""


class CorruptData(StorageError):
    """Durable state failed an integrity check."""


class LockTimeout(StorageError):
    """The storage lock was not acquired before the deadline."""


class Closed(QueueClientError):
    """The engine or client is not open."""


class QueueNotFound(QueueClientError):
    """The named queue has not been declared."""

    def __init__(self, name: str) -> None:
        super().__init__(f"queue not found: {name}")
        self.name = name


class ExchangeNotFound(QueueClientError):
    """The named exchange has not been declared."""

    def __init__(self, name: str) -> None:
        super().__init__(f"exchange not found: {name}")
        self.name = name


class GroupNotFound(QueueClientError):
    """The consumer group has not been declared on that queue."""

    def __init__(self, queue: str, group: str) -> None:
        super().__init__(f"group not found: {group} on queue {queue}")
        self.queue = queue
        self.group = group


class DeliveryNotFound(QueueClientError):
    """The delivery tag is not in flight for that group."""

    def __init__(self, delivery_tag: str) -> None:
        super().__init__(f"delivery not found: {delivery_tag}")
        self.delivery_tag = delivery_tag


class Conflict(QueueClientError):
    """The operation disagrees with existing configuration or in-flight work."""


class QueueFull(QueueClientError):
    """The queue cannot accept another message under its overflow policy."""

    def __init__(self, name: str) -> None:
        super().__init__(f"queue is full: {name}")
        self.name = name


class MessageTooLarge(QueueClientError):
    """A payload exceeds the queue's per-message limit."""

    def __init__(self, name: str, size: int, limit: int) -> None:
        super().__init__(
            f"message of {size} bytes exceeds limit {limit} for queue {name}"
        )
        self.name = name
        self.size = size
        self.limit = limit


class Unroutable(QueueClientError):
    """An exchange publish matched no queue and the policy is to fail."""

    def __init__(self, exchange: str, routing_key: str) -> None:
        super().__init__(f"unroutable message for exchange {exchange}")
        self.exchange = exchange
        self.routing_key = routing_key


class TransactionError(QueueClientError):
    """A transaction was used after it finished."""
