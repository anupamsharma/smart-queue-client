"""File-backed journal, snapshot, and segments."""

from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from queueclient.batch import EventBatch
from queueclient.errors import CorruptData
from queueclient.pointer import Pointer
from queueclient.storage.atomic import atomic_json
from queueclient.storage.journal import Journal
from queueclient.storage.locks import FileLock
from queueclient.storage.segments import SegmentStore


class FileStorage:
    """Durable storage rooted at a directory the caller chooses."""

    def __init__(self, root: str | Path, *, fsync: bool = True) -> None:
        self.root = Path(root)
        self.fsync = fsync
        self.journal = Journal(self.root / "journal.log", fsync=fsync)
        self.segments = SegmentStore(self.root / "segments", fsync=fsync)
        self._lock = FileLock(self.root / "engine.lock")
        self._snapshot = self.root / "snapshot.json"

    def open(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        self.segments.root.mkdir(parents=True, exist_ok=True)

    def repair(self) -> None:
        self.journal.repair()
        self.segments.repair_all()

    @contextmanager
    def exclusive(self, timeout_s: float) -> Iterator[None]:
        with self._lock.exclusive(timeout_s):
            yield

    def append_batch(self, batch: EventBatch) -> None:
        line = batch.line()
        EventBatch.parse(line)
        self.journal.append_line(line)

    def read_all_batches(self) -> list[EventBatch]:
        return self.journal.read_batches()

    def load_snapshot(self) -> dict | None:
        if not self._snapshot.exists():
            return None
        try:
            data = json.loads(self._snapshot.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError):
            raise CorruptData("snapshot could not be read") from None
        if not isinstance(data, dict):
            raise CorruptData("snapshot must be an object")
        return data

    def save_snapshot(self, payload: dict) -> None:
        atomic_json(self._snapshot, payload, fsync=self.fsync)

    def reset_journal(self) -> None:
        self.journal.reset()

    def journal_batch_count(self) -> int:
        return len(self.read_all_batches())

    def segment_size(self, queue: str, segment_id: int) -> int:
        return self.segments.segment_size(queue, segment_id)

    def append_payload(self, queue: str, segment_id: int, payload: bytes) -> Pointer:
        return self.segments.append(queue, segment_id, payload)

    def read_payload(self, pointer: Pointer) -> bytes:
        return self.segments.read(pointer)

    def list_segments(self, queue: str) -> list[int]:
        return self.segments.list_segments(queue)

    def list_queue_dirs(self) -> list[str]:
        return self.segments.list_queues()

    def delete_segment(self, queue: str, segment_id: int) -> None:
        self.segments.delete_segment(queue, segment_id)

    def delete_queue_dir(self, queue: str) -> None:
        self.segments.delete_queue(queue)
