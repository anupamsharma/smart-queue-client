"""Client helpers: encoding, transactions, consumers, and metrics."""

from __future__ import annotations

import unittest

from queueclient import QueueClient
from queueclient.clock import ManualClock
from queueclient.errors import ValidationError


class ClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.clock = ManualClock(50_000)
        self.client = QueueClient.open_memory(clock=self.clock)
        self.client.declare_queue("jobs", dead_letter="", max_deliveries=4, retry_delay_ms=0)
        self.client.declare_group("workers", "jobs", visibility_timeout_ms=1_000, prefetch=8, max_inflight=8)

    def tearDown(self) -> None:
        self.client.close()

    def test_json_and_compression_round_trip(self) -> None:
        self.client.publish({"ok": True, "n": 2}, queue="jobs", compression="zlib")
        delivery = self.client.poll("jobs", "workers")[0]
        self.assertEqual(delivery.content_encoding, "zlib")
        self.assertEqual(delivery.json(), {"n": 2, "ok": True})
        self.assertNotEqual(delivery.body, delivery.payload())
        self.client.ack(delivery)
        self.assertGreater(self.client.metrics.snapshot()["publish_ok"], 0)
        self.assertGreater(self.client.metrics.snapshot()["deliveries"], 0)

    def test_producer_defaults_come_from_the_script(self) -> None:
        source = """
queue("jobs")
producer("app", queue="jobs", content_type="application/json", priority=4)
"""
        with QueueClient.open_memory(dsl=source, clock=self.clock) as client:
            client.declare_group("workers", "jobs", visibility_timeout_ms=1_000, prefetch=4, max_inflight=4)
            client.producer().publish({"n": 1})
            delivery = client.poll("jobs", "workers")[0]
            self.assertEqual(delivery.priority, 4)
            self.assertEqual(delivery.json(), {"n": 1})

    def test_transaction_commit_and_rollback(self) -> None:
        with self.client.transaction() as tx:
            tx.publish({"n": 1}, queue="jobs")
            tx.publish({"n": 2}, queue="jobs")
        bodies = [item.json()["n"] for item in self.client.poll("jobs", "workers", limit=10)]
        self.assertEqual(bodies, [1, 2])
        for delivery in self.client.poll("jobs", "workers", limit=10):
            self.client.ack(delivery)
        try:
            with self.client.transaction() as tx:
                tx.publish(b"hidden", queue="jobs")
                raise RuntimeError("stop")
        except RuntimeError:
            pass
        self.assertEqual(self.client.poll("jobs", "workers"), [])

    def test_consumer_iterator_and_handling(self) -> None:
        self.client.publish(b"ok", queue="jobs")
        self.client.publish(b"bad", queue="jobs")
        consumer = self.client.consumer(
            "jobs",
            "workers",
            limit=2,
            max_empty=1,
            poll_interval=0.01,
            consumer_id="loop",
        )
        seen = []
        for delivery in consumer:
            seen.append(delivery.body)
            if delivery.body == b"bad":
                with self.assertRaises(RuntimeError):
                    with consumer.handling(delivery):
                        raise RuntimeError("fail")
            else:
                with consumer.handling(delivery):
                    pass
        self.assertEqual(seen, [b"ok", b"bad"])
        self.clock.advance(1_000)
        again = self.client.poll("jobs", "workers", consumer_id="loop")
        self.assertEqual([item.body for item in again], [b"bad"])
        self.assertEqual(again[0].attempt, 2)

    def test_non_finite_numbers_are_rejected(self) -> None:
        with self.assertRaises(ValidationError):
            self.client.publish(float("nan"), queue="jobs")

    def test_settings_can_be_overridden(self) -> None:
        client = QueueClient.open_memory(dsl='setting("snapshot_every", 2)\n', snapshot_every=11)
        self.addCleanup(client.close)
        self.assertEqual(client.engine.options.snapshot_every, 11)

    def test_reply_uses_the_requested_queue(self) -> None:
        self.client.declare_queue("replies")
        self.client.publish(b"ping", queue="jobs", reply_to="replies", correlation_id="c1")
        delivery = self.client.poll("jobs", "workers")[0]
        from queueclient.session import reply_request

        fields = reply_request(delivery, {"ok": True})
        self.client.publish(fields.pop("body"), **fields)
        self.client.declare_group("readers", "replies", visibility_timeout_ms=1_000, prefetch=2, max_inflight=2)
        reply = self.client.poll("replies", "readers")[0]
        self.assertEqual(reply.correlation_id, "c1")
        self.assertEqual(reply.json(), {"ok": True})
