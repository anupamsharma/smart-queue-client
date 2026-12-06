"""Queue client with file and memory backends."""

from __future__ import annotations

__version__ = "1.0.0"

from queueclient.client import QueueClient
from queueclient.clock import ManualClock, SystemClock
from queueclient.errors import (
    Closed,
    Conflict,
    ConfigError,
    CorruptData,
    DslError,
    QueueClientError,
    QueueFull,
    QueueNotFound,
    Unroutable,
    ValidationError,
)
from queueclient.message import Delivery, PublishResult

__all__ = [
    "Closed",
    "Conflict",
    "ConfigError",
    "CorruptData",
    "Delivery",
    "DslError",
    "ManualClock",
    "PublishResult",
    "QueueClient",
    "QueueClientError",
    "QueueFull",
    "QueueNotFound",
    "SystemClock",
    "Unroutable",
    "ValidationError",
    "__version__",
]
