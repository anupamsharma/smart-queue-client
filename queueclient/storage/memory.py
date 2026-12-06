"""In-memory storage used by tests and by callers that do not need durability."""

from __future__ import annotations

import json
import threading
from contextlib import contextmanager
from typing import Iterator

from queueclient.batch import EventBatch
from queueclient.checksum import payload_crc
from queueclient.constants import SEGMENT_HEADER_SIZE
from queueclient.errors import CorruptData, LockTimeout
from queueclient.pointer import Pointer


class MemoryStorage:
    """Process-local journal, snapshot, and segment bytes.

    Two engines that share one `MemoryStorage` observe each other's commits
    after the next locked operation, the same way two file engines share a
    directory.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._batches: list[EventBatch] = []
        self._snapshot: dict | None = None
        self._sizes: dict[tuple[str, int], int] = {}
        self._blobs: dict[tuple[str, int, int], bytes] = {}

    def open(self) -> None:
        return None

    def repair(self) -> None:
        return None

    @contextmanager
    def exclusive(self, timeout_s: float) -> Iterator[None]:
        if not self._lock.acquire(timeout=timeout_s):
            raise LockTimeout("storage lock timed out")
        try:
            yield
        finally:
            self._lock.release()

    def append_batch(self, batch: EventBatch) -> None:
        parsed = EventBatch.parse(batch.line())
        if self._batches and parsed.seq <= self._batches[-1].seq:
            raise CorruptData("journal sequence went backwards")
        self._batches.append(parsed)

    def read_all_batches(self) -> list[EventBatch]:
        return list(self._batches)

    def load_snapshot(self) -> dict | None:
        if self._snapshot is None:
            return None
        return json.loads(json.dumps(self._snapshot))

    def save_snapshot(self, payload: dict) -> None:
        self._snapshot = json.loads(json.dumps(payload))

    def reset_journal(self) -> None:
        self._batches.clear()

    def journal_batch_count(self) -> int:
        return len(self._batches)

    def segment_size(self, queue: str, segment_id: int) -> int:
        return self._sizes.get((queue, segment_id), 0)

    def append_payload(self, queue: str, segment_id: int, payload: bytes) -> Pointer:
        key = (queue, segment_id)
        size = self._sizes.get(key, 0)
        if size == 0:
            size = SEGMENT_HEADER_SIZE
        crc = payload_crc(payload)
        self._blobs[(queue, segment_id, size)] = bytes(payload)
        self._sizes[key] = size + 8 + len(payload)
        return Pointer(queue=queue, segment=segment_id, position=size, length=len(payload), crc=crc)

    def read_payload(self, pointer: Pointer) -> bytes:
        payload = self._blobs.get((pointer.queue, pointer.segment, pointer.position))
        if payload is None or len(payload) != pointer.length or payload_crc(payload) != pointer.crc:
            raise CorruptData("segment payload failed its checksum")
        return bytes(payload)

    def list_segments(self, queue: str) -> list[int]:
        return sorted(segment for name, segment in self._sizes if name == queue)

    def list_queue_dirs(self) -> list[str]:
        return sorted({name for name, _segment in self._sizes})

    def delete_segment(self, queue: str, segment_id: int) -> None:
        self._sizes.pop((queue, segment_id), None)
        stale = [key for key in self._blobs if key[0] == queue and key[1] == segment_id]
        for key in stale:
            self._blobs.pop(key, None)

    def delete_queue_dir(self, queue: str) -> None:
        for segment in self.list_segments(queue):
            self.delete_segment(queue, segment)
