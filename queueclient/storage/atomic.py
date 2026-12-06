"""Atomic snapshot writes."""

from __future__ import annotations

import json
import os
from pathlib import Path


def fsync_directory(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        try:
            os.fsync(fd)
        except OSError:
            return
    finally:
        os.close(fd)


def atomic_json(path: Path, payload: dict, *, fsync: bool) -> None:
    """Replace `path` with the canonical JSON for `payload`."""
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    temporary = path.with_name(path.name + ".tmp")
    data = text.encode("utf-8")
    with temporary.open("wb") as handle:
        handle.write(data)
        handle.flush()
        if fsync:
            os.fsync(handle.fileno())
    os.replace(temporary, path)
    if fsync:
        fsync_directory(path.parent)
