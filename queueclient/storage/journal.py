"""Append-only checksummed journal."""

from __future__ import annotations

import os
from pathlib import Path

from queueclient.batch import EventBatch
from queueclient.errors import CorruptData


class Journal:
    """Line-oriented journal. A trailing partial line is discarded on repair."""

    def __init__(self, path: Path, *, fsync: bool) -> None:
        self.path = path
        self.fsync = fsync

    def repair(self) -> bool:
        """Drop an incomplete trailing line. Return True when the file changed."""
        if not self.path.exists():
            return False
        data = self.path.read_bytes()
        if not data:
            return False
        if data.endswith(b"\n"):
            complete = data
        else:
            split_at = data.rfind(b"\n")
            complete = b"" if split_at < 0 else data[: split_at + 1]
        self._validate(complete)
        if len(complete) != len(data):
            self._truncate(len(complete))
            return True
        return False

    def append_line(self, line: str) -> None:
        if "\n" in line:
            raise CorruptData("journal line contains a newline")
        payload = (line + "\n").encode("utf-8")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("ab") as handle:
            handle.write(payload)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())

    def read_batches(self) -> list[EventBatch]:
        if not self.path.exists():
            return []
        data = self.path.read_bytes()
        if not data:
            return []
        if not data.endswith(b"\n"):
            raise CorruptData("journal has an unrepaired partial line")
        return self._validate(data)

    def reset(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("wb") as handle:
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())

    def _validate(self, complete: bytes) -> list[EventBatch]:
        if not complete:
            return []
        lines = complete.split(b"\n")[:-1]
        batches: list[EventBatch] = []
        previous = 0
        for raw in lines:
            if not raw:
                raise CorruptData("journal contains a blank line")
            try:
                text = raw.decode("utf-8")
            except UnicodeDecodeError:
                raise CorruptData("journal line is not utf-8") from None
            batch = EventBatch.parse(text)
            if batch.seq <= previous:
                raise CorruptData("journal sequence went backwards")
            previous = batch.seq
            batches.append(batch)
        return batches

    def _truncate(self, size: int) -> None:
        with self.path.open("r+b") as handle:
            handle.truncate(size)
            handle.flush()
            if self.fsync:
                os.fsync(handle.fileno())
