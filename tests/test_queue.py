"""Behavior shared by the memory backend and the file backend."""

from __future__ import annotations

from queueclient.errors import (
    Conflict,
    DeliveryNotFound,
    QueueFull,
    QueueNotFound,
    Unroutable,
)
from queueclient.serialize import build_request
from queueclient.specs import BindingSpec, ExchangeSpec, GroupSpec, QueueSpec
from tests.support import QueueHarness


class QueueBehavior:
    def test_publish_ack_removes_message(self) -> None:
        self.work()
        result = self.send(b"hello")
        self.assertEqual(result[0].message_id, "m_1")
        self.assertEqual(result[0].offset, 1)
        delivery = self.take(limit=1)[0]
        self.assertEqual(delivery.body, b"hello")
        self.assertEqual(delivery.attempt, 1)
        self.assertFalse(delivery.redelivered)
        self.engine.ack("jobs", "g", delivery.delivery_tag)
        self.assertEqual(self.take(), [])
        self.assertEqual(self.engine.stats("jobs")["messages"], 0)
        self.engine.audit(deep=True)

    def test_priority_orders_ready_messages(self) -> None:
        self.work()
        self.send(b"low", priority=1)
        self.send(b"high", priority=7)
        self.send(b"mid", priority=3)
        self.assertEqual([item.body for item in self.take()], [b"high", b"mid", b"low"])

    def test_delay_hides_a_message_until_the_clock_advances(self) -> None:
        self.work()
        self.send(b"now")
        self.send(b"later", delay_ms=5_000)
        ready = self.take()
        self.assertEqual([item.body for item in ready], [b"now"])
        self.engine.ack("jobs", "g", ready[0].delivery_tag)
        self.clock.advance(4_999)
        self.assertEqual(self.take(), [])
        self.clock.advance(1)
        delayed = self.take()
        self.assertEqual([item.body for item in delayed], [b"later"])

    def test_nack_requeue_uses_retry_delay(self) -> None:
        self.work(retry_delay_ms=250, max_deliveries=4)
        self.send(b"job")
        first = self.take(limit=1)[0]
        self.engine.nack("jobs", "g", first.delivery_tag, requeue=True)
        self.assertEqual(self.take(), [])
        self.clock.advance(250)
        second = self.take(limit=1)[0]
        self.assertEqual(second.body, b"job")
        self.assertEqual(second.attempt, 2)
        self.assertTrue(second.redelivered)

    def test_visibility_timeout_redelivers(self) -> None:
        self.work(retry_delay_ms=0, max_deliveries=4)
        self.send(b"job")
        first = self.take(limit=1)[0]
        self.clock.advance(1_000)
        second = self.take(limit=1)[0]
        self.assertEqual(second.attempt, 2)
        self.assertNotEqual(first.delivery_tag, second.delivery_tag)
        self.engine.ack("jobs", "g", second.delivery_tag)

    def test_extend_pushes_the_visibility_deadline(self) -> None:
        self.work(retry_delay_ms=0, max_deliveries=4)
        self.send(b"job")
        delivery = self.take(limit=1)[0]
        self.engine.extend("jobs", "g", delivery.delivery_tag, 5_000)
        self.clock.advance(1_000)
        self.assertEqual(self.take(), [])
        self.clock.advance(4_000)
        again = self.take(limit=1)[0]
        self.assertEqual(again.attempt, 2)

    def test_max_deliveries_moves_the_message_to_the_dead_letter_queue(self) -> None:
        self.work(max_deliveries=2, retry_delay_ms=0, dead_letter="jobs.dlq")
        self.engine.declare_group(
            GroupSpec("g", "jobs.dlq", visibility_timeout_ms=1_000, prefetch=5, max_inflight=5)
        )
        self.send(b"job")
        first = self.take(limit=1)[0]
        self.clock.advance(1_000)
        second = self.take(limit=1)[0]
        self.assertEqual(second.attempt, 2)
        self.clock.advance(1_000)
        self.assertEqual(self.take(), [])
        dead = self.engine.poll("jobs.dlq", "g", consumer_id="tester")
        self.assertEqual(dead[0].body, b"job")
        self.assertEqual(dead[0].headers["x-death-reason"], "max_deliveries")
        self.assertEqual(dead[0].headers["x-origin-queue"], "jobs")
        self.assertEqual(dead[0].headers["x-first-queue"], "jobs")

    def test_nack_without_requeue_drops_the_message(self) -> None:
        self.work(nack_without_requeue="drop")
        self.send(b"job")
        delivery = self.take(limit=1)[0]
        self.engine.nack("jobs", "g", delivery.delivery_tag, requeue=False)
        self.assertEqual(self.take(), [])
        self.assertEqual(self.engine.stats("jobs")["counters"]["dropped"], 1)

    def test_nack_without_requeue_can_dead_letter(self) -> None:
        self.work(nack_without_requeue="dead_letter", dead_letter="jobs.dlq")
        self.engine.declare_group(
            GroupSpec("g", "jobs.dlq", visibility_timeout_ms=1_000, prefetch=5, max_inflight=5)
        )
        self.send(b"job")
        delivery = self.take(limit=1)[0]
        self.engine.nack("jobs", "g", delivery.delivery_tag, requeue=False)
        dead = self.engine.poll("jobs.dlq", "g", consumer_id="tester")
        self.assertEqual(dead[0].headers["x-death-reason"], "rejected")

    def test_ttl_expires_a_waiting_message(self) -> None:
        self.work(message_ttl_ms=40)
        self.send(b"old")
        self.clock.advance(40)
        self.assertEqual(self.take(), [])
        self.assertEqual(self.engine.stats("jobs")["counters"]["expired"], 1)

    def test_explicit_ttl_overrides_the_queue_default(self) -> None:
        self.work(message_ttl_ms=10_000)
        self.send(b"short", ttl_ms=30)
        self.clock.advance(30)
        self.assertEqual(self.take(), [])

    def test_delayed_message_can_expire_before_it_is_ready(self) -> None:
        self.work()
        self.send(b"late", delay_ms=1_000, ttl_ms=100)
        self.clock.advance(100)
        self.engine.maintain("jobs")
        self.clock.advance(1_000)
        self.assertEqual(self.take(), [])

    def test_reject_overflow_leaves_the_existing_message(self) -> None:
        self.work(max_length=1, overflow="reject")
        self.send(b"keep")
        with self.assertRaises(QueueFull):
            self.send(b"extra")
        self.assertEqual([item.body for item in self.take()], [b"keep"])

    def test_drop_head_keeps_the_newest_message(self) -> None:
        self.work(max_length=1, overflow="drop_head")
        self.send(b"old")
        self.send(b"new")
        self.assertEqual([item.body for item in self.take()], [b"new"])
        self.assertEqual(self.engine.stats("jobs")["counters"]["dropped"], 1)

    def test_prefetch_and_inflight_limit(self) -> None:
        self.engine.declare_queue(QueueSpec("jobs"))
        self.engine.declare_group(
            GroupSpec("g", "jobs", visibility_timeout_ms=5_000, prefetch=2, max_inflight=2)
        )
        for name in (b"a", b"b", b"c"):
            self.send(name)
        first = self.take(limit=10)
        self.assertEqual(len(first), 2)
        self.assertEqual(self.take(), [])
        self.engine.ack("jobs", "g", first[0].delivery_tag)
        self.assertEqual(len(self.take(limit=10)), 1)

    def test_double_ack_is_rejected(self) -> None:
        self.work()
        self.send(b"job")
        delivery = self.take(limit=1)[0]
        self.engine.ack("jobs", "g", delivery.delivery_tag)
        with self.assertRaises(DeliveryNotFound):
            self.engine.ack("jobs", "g", delivery.delivery_tag)

    def test_unknown_queue_is_rejected(self) -> None:
        with self.assertRaises(QueueNotFound):
            self.send(b"job", queue="missing")

    def test_peek_does_not_claim(self) -> None:
        self.work()
        self.send(b"now")
        self.send(b"later", delay_ms=50)
        before = self.engine.logical()
        ready = self.engine.peek("jobs", limit=10)
        self.assertEqual([item.body for item in ready], [b"now"])
        delayed = self.engine.peek("jobs", limit=10, include_delayed=True)
        self.assertEqual(sorted(item.body for item in delayed), [b"later", b"now"])
        self.assertEqual(self.engine.logical(), before)
        self.assertEqual(len(self.take()), 1)

    def test_purge_clears_messages_and_keeps_the_queue(self) -> None:
        self.work()
        self.send(b"a")
        self.send(b"b")
        self.assertEqual(self.engine.purge("jobs"), 2)
        self.assertEqual(self.take(), [])
        self.assertIn("jobs", self.engine.list_queues())

    def test_replay_moves_ready_messages(self) -> None:
        self.work()
        self.engine.declare_queue(QueueSpec("copy"))
        self.engine.declare_group(
            GroupSpec("g", "copy", visibility_timeout_ms=1_000, prefetch=5, max_inflight=5)
        )
        self.send(b"move")
        moved = self.engine.replay("jobs", "copy", limit=10)
        self.assertEqual(moved, 1)
        self.assertEqual(self.take(), [])
        copied = self.engine.poll("copy", "g", consumer_id="tester")
        self.assertEqual(copied[0].body, b"move")
        self.assertEqual(copied[0].headers["x-replayed"], "1")

    def test_topic_fanout_and_headers_routing(self) -> None:
        self.engine.declare_queue(QueueSpec("orders"))
        self.engine.declare_queue(QueueSpec("billing"))
        self.engine.declare_queue(QueueSpec("all"))
        self.engine.declare_queue(QueueSpec("typed"))
        self.engine.bind(BindingSpec("topic", "orders", routing_key="order.*"))
        self.engine.bind(BindingSpec("topic", "billing", routing_key="order.#"))
        self.engine.bind(BindingSpec("fanout", "all"))
        self.engine.bind(BindingSpec("headers", "typed", arguments=(("format", "json"),), match="all"))
        routed = self.engine.publish_requests(
            [build_request(b"o", exchange="topic", routing_key="order.created")]
        )
        self.assertEqual(sorted(item.queue for item in routed), ["billing", "orders"])
        fanned = self.engine.publish_requests([build_request(b"f", exchange="fanout")])
        self.assertEqual([item.queue for item in fanned], ["all"])
        matched = self.engine.publish_requests(
            [build_request(b"h", exchange="headers", headers={"format": "json"})]
        )
        self.assertEqual([item.queue for item in matched], ["typed"])
        with self.assertRaises(Unroutable):
            self.engine.publish_requests(
                [build_request(b"h", exchange="headers", headers={"format": "text"})]
            )

    def test_drop_policy_records_unroutable_messages(self) -> None:
        self.engine.declare_exchange(ExchangeSpec("shop", type="topic", unroutable="drop"))
        self.engine.declare_queue(QueueSpec("orders"))
        self.engine.bind(BindingSpec("shop", "orders", routing_key="order.#"))
        result = self.engine.publish_requests(
            [build_request(b"x", exchange="shop", routing_key="other.key")]
        )
        self.assertEqual(result, [])
        self.assertEqual(self.engine.stats()["counters"]["unroutable"], 1)

    def test_direct_exchange_matches_the_routing_key(self) -> None:
        self.engine.declare_queue(QueueSpec("jobs"))
        self.engine.bind(BindingSpec("direct", "jobs", routing_key="jobs"))
        result = self.engine.publish_requests(
            [build_request(b"d", exchange="direct", routing_key="jobs")]
        )
        self.assertEqual(result[0].queue, "jobs")

    def test_builtin_exchange_cannot_be_deleted(self) -> None:
        with self.assertRaises(Conflict):
            self.engine.delete_exchange("topic")

    def test_redeclare_is_idempotent_and_conflict_is_rejected(self) -> None:
        self.engine.declare_queue(QueueSpec("jobs", max_length=5))
        seq = self.engine.stats()["last_seq"]
        self.engine.declare_queue(QueueSpec("jobs", max_length=5))
        self.assertEqual(self.engine.stats()["last_seq"], seq)
        with self.assertRaises(Conflict):
            self.engine.declare_queue(QueueSpec("jobs", max_length=6))

    def test_delete_queue_guards(self) -> None:
        self.work()
        self.send(b"x")
        with self.assertRaises(Conflict):
            self.engine.delete_queue("jobs", if_empty=True)
        self.engine.purge("jobs")
        with self.assertRaises(Conflict):
            self.engine.delete_queue("jobs", if_unused=True)
        self.engine.delete_group("jobs", "g")
        self.engine.delete_queue("jobs", if_empty=True, if_unused=True)
        self.assertNotIn("jobs", self.engine.list_queues())

    def test_broadcast_groups_each_receive_a_copy(self) -> None:
        self.engine.declare_queue(QueueSpec("events", delivery="broadcast"))
        self.engine.declare_group(
            GroupSpec("a", "events", visibility_timeout_ms=1_000, prefetch=5, max_inflight=5)
        )
        self.send(b"one", queue="events")
        self.engine.declare_group(
            GroupSpec(
                "b",
                "events",
                start="latest",
                visibility_timeout_ms=1_000,
                prefetch=5,
                max_inflight=5,
            )
        )
        self.assertEqual(len(self.engine.poll("events", "a", consumer_id="tester")), 1)
        self.assertEqual(self.engine.poll("events", "b", consumer_id="tester"), [])

    def test_broadcast_release_waits_for_every_group(self) -> None:
        self.engine.declare_queue(QueueSpec("events", delivery="broadcast"))
        for name in ("a", "b"):
            self.engine.declare_group(
                GroupSpec(name, "events", visibility_timeout_ms=1_000, prefetch=5, max_inflight=5)
            )
        self.send(b"one", queue="events")
        first = self.engine.poll("events", "a", consumer_id="tester")[0]
        second = self.engine.poll("events", "b", consumer_id="tester")[0]
        self.engine.ack("events", "a", first.delivery_tag)
        self.assertEqual(self.engine.stats("events")["messages"], 1)
        self.engine.ack("events", "b", second.delivery_tag)
        self.assertEqual(self.engine.stats("events")["messages"], 0)

    def test_retention_drops_old_messages(self) -> None:
        self.work(retention_ms=100)
        self.send(b"old")
        self.clock.advance(100)
        self.engine.maintain("jobs")
        self.assertEqual(self.take(), [])
        self.assertEqual(self.engine.stats("jobs")["counters"]["dropped"], 1)

    def test_transaction_batch_is_atomic_on_the_engine(self) -> None:
        self.work(max_length=2, overflow="reject")
        self.send(b"existing")
        with self.assertRaises(QueueFull):
            self.engine.publish_requests(
                [
                    build_request(b"one", queue="jobs"),
                    build_request(b"two", queue="jobs"),
                ]
            )
        self.assertEqual([item.body for item in self.take()], [b"existing"])

    def test_health_and_list(self) -> None:
        self.work()
        health = self.engine.health()
        self.assertTrue(health["ok"])
        self.assertIn("jobs", self.engine.list_queues())
        self.assertIn("direct", self.engine.list_exchanges())

    def test_segment_roll_and_compact_keep_payloads(self) -> None:
        self.engine.declare_queue(QueueSpec("jobs", segment_max_bytes=64, max_message_bytes=1000))
        self.engine.declare_group(
            GroupSpec("g", "jobs", visibility_timeout_ms=1_000, prefetch=10, max_inflight=10)
        )
        for index in range(6):
            self.send(f"payload-{index:02d}".encode())
        self.engine.compact()
        bodies = [item.body for item in self.take()]
        self.assertEqual(bodies, [f"payload-{index:02d}".encode() for index in range(6)])
        self.engine.audit(deep=True)

    def test_checkpoint_truncates_the_journal(self) -> None:
        self.work()
        self.send(b"a")
        self.assertGreater(self.engine.storage.journal_batch_count(), 0)
        self.engine.checkpoint()
        self.assertEqual(self.engine.storage.journal_batch_count(), 0)
        self.assertEqual(self.engine.stats("jobs")["messages"], 1)

    def test_audit_passes_after_a_mixed_sequence(self) -> None:
        self.work(max_deliveries=5, retry_delay_ms=0, dead_letter="jobs.dlq")
        for index in range(4):
            self.send(f"m{index}".encode(), priority=index % 3)
        delivered = self.take(limit=2)
        self.engine.ack("jobs", "g", delivered[0].delivery_tag)
        self.engine.nack("jobs", "g", delivered[1].delivery_tag, requeue=True)
        self.clock.advance(1_000)
        self.engine.maintain("jobs")
        self.engine.peek("jobs")
        self.engine.audit(deep=True)


class MemoryQueueTests(QueueBehavior, QueueHarness):
    storage_kind = "memory"


class FileQueueTests(QueueBehavior, QueueHarness):
    storage_kind = "file"
