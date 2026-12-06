"""Crash recovery, comparison of the two backends, and injected failures."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path

from queueclient.clock import ManualClock
from queueclient.engine import Engine
from queueclient.errors import StorageError
from queueclient.program import EngineOptions
from queueclient.serialize import build_request
from queueclient.specs import GroupSpec, QueueSpec
from queueclient.storage.faults import FaultStorage
from queueclient.storage.file import FileStorage
from queueclient.storage.memory import MemoryStorage


def _script(engine: Engine) -> None:
    engine.declare_queue(QueueSpec("jobs.dlq"))
    engine.declare_queue(
        QueueSpec("jobs", dead_letter="jobs.dlq", max_deliveries=3, retry_delay_ms=10)
    )
    engine.declare_group(GroupSpec("g", "jobs", visibility_timeout_ms=100, prefetch=5, max_inflight=5))
    engine.publish_requests(
        [
            build_request(b"a", queue="jobs", priority=1),
            build_request({"n": 2}, queue="jobs", priority=3),
        ]
    )
    first = engine.poll("jobs", "g", limit=1, consumer_id="cmp")[0]
    engine.ack("jobs", "g", first.delivery_tag)


class RecoveryTests(unittest.TestCase):
    def test_memory_and_file_follow_the_same_decisions(self) -> None:
        clock_a = ManualClock(10_000)
        clock_b = ManualClock(10_000)
        memory = Engine(MemoryStorage(), clock_a, EngineOptions(snapshot_every=1000))
        with tempfile.TemporaryDirectory() as directory:
            stored = Engine(FileStorage(directory), clock_b, EngineOptions(snapshot_every=1000))
            memory.open()
            stored.open()
            try:
                _script(memory)
                _script(stored)
                self.assertEqual(memory.logical(), stored.logical())
            finally:
                memory.close()
                stored.close()

    def test_partial_journal_line_is_discarded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            clock = ManualClock(20)
            engine = Engine(FileStorage(directory), clock, EngineOptions(snapshot_every=1000))
            engine.open()
            engine.declare_queue(QueueSpec("jobs"))
            engine.publish_requests([build_request(b"keep", queue="jobs")])
            journal = Path(directory) / "journal.log"
            with journal.open("ab") as handle:
                handle.write(b'{"crc":1,"events":')
            reopened = Engine(FileStorage(directory), clock, EngineOptions(snapshot_every=1000))
            reopened.open()
            try:
                self.assertEqual(reopened.stats("jobs")["messages"], 1)
                self.assertNotIn(b'{"crc":1,', journal.read_bytes())
                reopened.audit(deep=True)
            finally:
                reopened.close()
                engine.close()

    def test_ephemeral_messages_do_not_survive_restart(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            first = Engine(FileStorage(directory), ManualClock(5), EngineOptions(snapshot_every=1000))
            first.open()
            first.declare_queue(QueueSpec("temp", durable=False))
            first.declare_queue(QueueSpec("perm"))
            first.publish_requests(
                [build_request(b"t", queue="temp"), build_request(b"p", queue="perm")]
            )
            first.close()
            second = Engine(FileStorage(directory), ManualClock(5))
            second.open()
            try:
                self.assertEqual(second.stats("temp")["messages"], 0)
                self.assertEqual(second.stats("perm")["messages"], 1)
                second.audit(deep=True)
            finally:
                second.close()

    def test_restart_keeps_durable_inflight_claims(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            clock = ManualClock(100)
            engine = Engine(FileStorage(directory), clock, EngineOptions(snapshot_every=1000))
            engine.open()
            engine.declare_queue(QueueSpec("jobs"))
            engine.declare_group(
                GroupSpec("g", "jobs", visibility_timeout_ms=10_000, prefetch=2, max_inflight=2)
            )
            engine.publish_requests([build_request(b"held", queue="jobs")])
            delivery = engine.poll("jobs", "g", consumer_id="worker")[0]
            engine.close()
            restored = Engine(FileStorage(directory), clock)
            restored.open()
            try:
                self.assertEqual(restored.stats("jobs")["inflight"], 1)
                self.assertEqual(restored.poll("jobs", "g", consumer_id="worker"), [])
                restored.ack("jobs", "g", delivery.delivery_tag)
                self.assertEqual(restored.stats("jobs")["messages"], 0)
            finally:
                restored.close()

    def test_injected_append_failure_does_not_publish(self) -> None:
        fault = FaultStorage(MemoryStorage())
        engine = Engine(fault, ManualClock(1))
        engine.open()
        engine.declare_queue(QueueSpec("jobs"))
        fault.fail_appends = 1
        with self.assertRaises(StorageError):
            engine.publish_requests([build_request(b"x", queue="jobs")])
        self.assertEqual(engine.stats("jobs")["messages"], 0)
        engine.publish_requests([build_request(b"y", queue="jobs")])
        self.assertEqual(engine.peek("jobs")[0].body, b"y")
        engine.close()

    def test_concurrent_file_publishers_do_not_lose_messages(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            setup = Engine(FileStorage(directory), ManualClock(1))
            setup.open()
            setup.declare_queue(QueueSpec("jobs"))
            setup.declare_group(
                GroupSpec("g", "jobs", visibility_timeout_ms=30_000, prefetch=40, max_inflight=40)
            )
            setup.close()
            errors: list[str] = []

            def worker(index: int) -> None:
                try:
                    engine = Engine(FileStorage(directory), ManualClock(1))
                    engine.open()
                    for number in range(15):
                        engine.publish_requests(
                            [build_request(f"{index}-{number}".encode(), queue="jobs")]
                        )
                    engine.close()
                except Exception as exc:
                    errors.append(f"{type(exc).__name__}: {exc}")

            threads = [threading.Thread(target=worker, args=(index,)) for index in range(3)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
            self.assertEqual(errors, [])
            reader = Engine(FileStorage(directory), ManualClock(1))
            reader.open()
            try:
                seen = []
                while True:
                    batch = reader.poll("jobs", "g", limit=20, consumer_id="reader")
                    if not batch:
                        break
                    for delivery in batch:
                        seen.append(delivery.body)
                        reader.ack("jobs", "g", delivery.delivery_tag)
                self.assertEqual(len(seen), 45)
                self.assertEqual(len(set(seen)), 45)
                reader.audit(deep=True)
            finally:
                reader.close()

    def test_snapshot_round_trip_preserves_claims(self) -> None:
        engine = Engine(MemoryStorage(), ManualClock(8), EngineOptions(snapshot_every=1))
        engine.open()
        engine.declare_queue(QueueSpec("jobs"))
        engine.declare_group(GroupSpec("g", "jobs", visibility_timeout_ms=500, prefetch=2, max_inflight=2))
        engine.publish_requests([build_request(b"z", queue="jobs", headers={"kind": "unit"})])
        engine.poll("jobs", "g", consumer_id="snap")
        raw = json.dumps(engine.dump(), sort_keys=True)
        from queueclient.runtime.state import load_state

        restored = load_state(json.loads(raw))
        self.assertEqual(restored.queues["jobs"].messages[1].headers["kind"], "unit")
        self.assertEqual(len(restored.queues["jobs"].inflight), 1)
        engine.close()
