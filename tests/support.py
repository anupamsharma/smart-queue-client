"""Shared fixtures for queue tests."""

from __future__ import annotations

import tempfile
import unittest

from queueclient.clock import ManualClock
from queueclient.engine import Engine
from queueclient.program import EngineOptions
from queueclient.serialize import build_request
from queueclient.specs import GroupSpec, QueueSpec
from queueclient.storage.file import FileStorage
from queueclient.storage.memory import MemoryStorage


class QueueHarness(unittest.TestCase):
    """Engine fixture. Subclasses choose memory or file storage."""

    storage_kind = "memory"

    def setUp(self) -> None:
        self.clock = ManualClock(1_000_000)
        self._tmp = None
        if self.storage_kind == "memory":
            storage = MemoryStorage()
        else:
            self._tmp = tempfile.TemporaryDirectory()
            storage = FileStorage(self._tmp.name)
        self.engine = Engine(storage, self.clock, EngineOptions(snapshot_every=1000))
        self.engine.open()

    def tearDown(self) -> None:
        self.engine.close()
        if self._tmp is not None:
            self._tmp.cleanup()

    def work(self, name: str = "jobs", **kwargs) -> None:
        dead = kwargs.get("dead_letter") or ""
        if dead:
            self.engine.declare_queue(QueueSpec(dead))
        self.engine.declare_queue(QueueSpec(name, **kwargs))
        self.engine.declare_group(
            GroupSpec(name="g", queue=name, visibility_timeout_ms=1_000, prefetch=10, max_inflight=10)
        )

    def send(self, body: bytes | str | dict, queue: str = "jobs", **kwargs):
        return self.engine.publish_requests([build_request(body, queue=queue, **kwargs)])

    def take(self, queue: str = "jobs", group: str = "g", limit: int = 10):
        return self.engine.poll(queue, group, limit=limit, consumer_id="tester")
