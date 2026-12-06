"""CRC-32 helpers for journal lines and segment records."""

from __future__ import annotations

import json
import zlib
from typing import Any


def payload_crc(payload: bytes) -> int:
    """Return the CRC-32 of a raw payload."""
    if not isinstance(payload, (bytes, bytearray)):
        raise TypeError("payload must be bytes")
    return zlib.crc32(bytes(payload)) & 0xFFFFFFFF


def canonical_json(obj: Any) -> str:
    """Serialize `obj` with stable key order and no extra whitespace."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def crc_of_obj(obj: Any) -> int:
    """CRC-32 of the canonical JSON form of `obj`."""
    return zlib.crc32(canonical_json(obj).encode("utf-8")) & 0xFFFFFFFF
