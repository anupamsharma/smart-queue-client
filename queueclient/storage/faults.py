"""Storage wrapper that fails selected operations on purpose."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

from queueclient.batch import EventBatch
from queueclient.errors import StorageError
from queueclient.pointer import Pointer


class FaultStorage:
    """Delegate to another storage object and inject a limited number of failures.

    The failures are deterministic: each injected error consumes one count.
    This is the stand-in used when a test needs a queue that reports an error
    without a real service outage.
    """

    def __init__(self, inner: object) -> None:
        self.inner = inner
        self.fail_appends = 0
        self.fail_reads = 0
        self.fail_snapshots = 0

    def open(self) -> None:
        self.inner.open()

    def repair(self) -> None:
        self.inner.repair()

    @contextmanager
    def exclusive(self, timeout_s: float) -> Iterator[None]:
        with self.inner.exclusive(timeout_s):
            yield

    def append_batch(self, batch: EventBatch) -> None:
        if self.fail_appends > 0:
            self.fail_appends -= 1
            raise StorageError("injected append failure")
        self.inner.append_batch(batch)

    def read_all_batches(self) -> list[EventBatch]:
        return self.inner.read_all_batches()

    def load_snapshot(self) -> dict | None:
        return self.inner.load_snapshot()

    def save_snapshot(self, payload: dict) -> None:
        if self.fail_snapshots > 0:
            self.fail_snapshots -= 1
            raise StorageError("injected snapshot failure")
        self.inner.save_snapshot(payload)

    def reset_journal(self) -> None:
        self.inner.reset_journal()

    def journal_batch_count(self) -> int:
        return self.inner.journal_batch_count()

    def segment_size(self, queue: str, segment_id: int) -> int:
        return self.inner.segment_size(queue, segment_id)

    def append_payload(self, queue: str, segment_id: int, payload: bytes) -> Pointer:
        return self.inner.append_payload(queue, segment_id, payload)

    def read_payload(self, pointer: Pointer) -> bytes:
        if self.fail_reads > 0:
            self.fail_reads -= 1
            raise StorageError("injected read failure")
        return self.inner.read_payload(pointer)

    def list_segments(self, queue: str) -> list[int]:
        return self.inner.list_segments(queue)

    def list_queue_dirs(self) -> list[str]:
        return self.inner.list_queue_dirs()

    def delete_segment(self, queue: str, segment_id: int) -> None:
        self.inner.delete_segment(queue, segment_id)

    def delete_queue_dir(self, queue: str) -> None:
        self.inner.delete_queue_dir(queue)
