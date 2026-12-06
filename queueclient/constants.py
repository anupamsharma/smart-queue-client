"""Shared limits and durable-format constants."""

from __future__ import annotations

SCHEMA_VERSION = 1
SEGMENT_MAGIC = b"FQB1"
SEGMENT_VERSION = 1
SEGMENT_HEADER_SIZE = 8

DEFAULT_MAX_MESSAGE_BYTES = 1_048_576
HARD_MAX_MESSAGE_BYTES = 8 * 1_048_576
HARD_MAX_SEGMENT_BYTES = 64 * 1_048_576
HARD_MAX_QUEUE_MESSAGES = 1_000_000
HARD_MAX_QUEUE_BYTES = 8 * 1024 * 1024 * 1024
MIN_SEGMENT_BYTES = 64
MAX_NAME_LENGTH = 128
MAX_ROUTING_KEY_LENGTH = 255
MAX_HEADER_COUNT = 64
MAX_HEADER_KEY = 128
MAX_HEADER_VALUE = 4096
MAX_CONTENT_TYPE = 128
MAX_ID_LENGTH = 128
MAX_POLL = 256
MAX_DEATH_DEPTH = 8
MAX_DELIVERIES = 1000
MAX_DELAY_MS = 30 * 24 * 60 * 60 * 1000
MAX_DSL_CHARS = 100_000
MAX_DSL_NODES = 10_000
MAX_DSL_STRING = 10_000
MAX_DSL_INT = 10**18
DECOMPRESS_LIMIT = 8 * 1_048_576

BUILTIN_EXCHANGES = ("direct", "topic", "fanout", "headers")

COUNTER_KEYS = (
    "enqueued",
    "delivered",
    "acked",
    "requeued",
    "expired",
    "dropped",
    "dead_lettered",
    "purged",
    "unroutable",
    "replayed",
    "released",
)

DROP_REASONS = {
    "ttl": "expired",
    "retention": "dropped",
    "overflow": "dropped",
    "rejected": "dropped",
    "depth": "dropped",
    "dead_letter": "dead_lettered",
    "replay": "replayed",
}
