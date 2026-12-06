"""Queue engine shared by the file backend and the in-memory backend."""

from __future__ import annotations

import logging
from typing import Any

from queueclient.batch import EventBatch
from queueclient.clock import Clock, SystemClock
from queueclient.errors import Closed, CorruptData, QueueNotFound
from queueclient.message import Delivery, PeekedMessage, PublishRequest, PublishResult
from queueclient.program import EngineOptions, Program
from queueclient.runtime.audit import audit_state
from queueclient.runtime.planner import (
    _candidates,
    _expired,
    _inflight_offsets,
    missing_builtin_events,
    plan_ack,
    plan_bind,
    plan_declare_exchange,
    plan_declare_group,
    plan_declare_queue,
    plan_delete_exchange,
    plan_delete_group,
    plan_delete_queue,
    plan_extend,
    plan_maintain,
    plan_nack,
    plan_poll,
    plan_program,
    plan_publish,
    plan_purge,
    plan_replay,
    plan_unbind,
    _write_payload,
)
from queueclient.runtime.reducer import apply_batch
from queueclient.runtime.state import (
    EngineState,
    dump_state,
    load_state,
    logical_view,
    referenced_segments,
)
from queueclient.specs import BindingSpec, ExchangeSpec, GroupSpec, QueueSpec, builtin_exchanges

logger = logging.getLogger("queueclient")


class Engine:
    """Apply the queue rules on top of a storage object.

    Every public method reloads journal records written by other engines before
    it plans a change. Payloads are stored in segments. The journal records
    what happened, and snapshots fold that journal so restarts stay short.
    """

    def __init__(
        self,
        storage: Any,
        clock: Clock | None = None,
        options: EngineOptions | None = None,
    ) -> None:
        self.storage = storage
        self.clock = clock or SystemClock()
        self.options = options or EngineOptions()
        self.state = EngineState()
        self._gate = __import__("threading").RLock()
        self._opened = False
        self._closed = False
        self._batches_since = 0

    def open(self) -> None:
        with self._gate:
            if self._opened and not self._closed:
                return
            if self._closed:
                raise Closed("engine is closed")
            self.storage.open()
            with self.storage.exclusive(self.options.lock_timeout_s):
                self.storage.repair()
                self._recover_locked()
                self._commit_events_locked(missing_builtin_events(self.state.clone()))
                self._purge_ephemeral_locked()
                self._gc_locked()
            self._opened = True

    def close(self) -> None:
        with self._gate:
            if not self._opened or self._closed:
                return
            with self.storage.exclusive(self.options.lock_timeout_s):
                self._catch_up_locked()
                self._checkpoint_locked()
                self._gc_locked()
            self._closed = True
            self._opened = False

    def __enter__(self) -> Engine:
        self.open()
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def publish_requests(self, requests: list[PublishRequest]) -> list[PublishResult]:
        def run() -> list[PublishResult]:
            events = plan_publish(self.state.clone(), self.storage, requests, self.clock.now_ms())
            seq = self._commit_events_locked(events)
            return _publish_results(events, seq)

        return self._locked(run)

    def poll(
        self,
        queue: str,
        group: str,
        *,
        limit: int | None = None,
        visibility_timeout_ms: int | None = None,
        consumer_id: str = "consumer",
        group_spec: GroupSpec | None = None,
    ) -> list[Delivery]:
        def run() -> list[Delivery]:
            events = plan_poll(
                self.state.clone(),
                self.storage,
                queue_name=queue,
                group_name=group,
                limit=limit,
                visibility_timeout_ms=visibility_timeout_ms,
                consumer_id=consumer_id,
                group_spec=group_spec,
                now_ms=self.clock.now_ms(),
            )
            self._commit_events_locked(events)
            return self._deliveries(events)

        return self._locked(run)

    def ack(self, queue: str, group: str, delivery_tag: str) -> None:
        self._locked(
            lambda: self._commit_events_locked(plan_ack(self.state.clone(), queue, group, delivery_tag))
        )

    def nack(self, queue: str, group: str, delivery_tag: str, *, requeue: bool = True) -> None:
        def run() -> None:
            events = plan_nack(
                self.state.clone(),
                self.storage,
                queue,
                group,
                delivery_tag,
                requeue,
                self.clock.now_ms(),
            )
            self._commit_events_locked(events)

        self._locked(run)

    def extend(self, queue: str, group: str, delivery_tag: str, visibility_timeout_ms: int) -> None:
        def run() -> None:
            events = plan_extend(
                self.state.clone(),
                queue,
                group,
                delivery_tag,
                visibility_timeout_ms,
                self.clock.now_ms(),
            )
            self._commit_events_locked(events)

        self._locked(run)

    def maintain(self, queue: str | None = None) -> int:
        def run() -> int:
            events = plan_maintain(self.state.clone(), self.storage, queue, self.clock.now_ms())
            self._commit_events_locked(events)
            return len(events)

        return self._locked(run)

    def peek(
        self,
        queue: str,
        *,
        limit: int = 10,
        include_delayed: bool = False,
    ) -> list[PeekedMessage]:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 256:
            raise ValueError("limit must be between 1 and 256")

        def run() -> list[PeekedMessage]:
            runtime = self.state.queue(queue)
            now = self.clock.now_ms()
            blocked = _inflight_offsets(runtime)
            chosen = []
            for message in runtime.messages.values():
                if message.offset in blocked or _expired(message, now):
                    continue
                delayed = message.ready_at_ms > now
                if runtime.spec.delivery == "broadcast":
                    delayed = False
                if delayed and not include_delayed:
                    continue
                chosen.append((message, delayed))
            chosen.sort(key=lambda item: (-item[0].priority, item[0].offset))
            peeked: list[PeekedMessage] = []
            for message, delayed in chosen[:limit]:
                peeked.append(
                    PeekedMessage(
                        message_id=message.message_id,
                        queue=message.queue,
                        offset=message.offset,
                        body=self.storage.read_payload(message.pointer),
                        headers=dict(message.headers),
                        attempt=message.attempt,
                        routing_key=message.routing_key,
                        content_type=message.content_type,
                        content_encoding=message.content_encoding,
                        correlation_id=message.correlation_id,
                        reply_to=message.reply_to,
                        created_at_ms=message.created_at_ms,
                        ready_at_ms=message.ready_at_ms,
                        expire_at_ms=message.expire_at_ms,
                        priority=message.priority,
                        delayed=delayed,
                    )
                )
            return peeked

        return self._locked(run)

    def declare_queue(self, spec: QueueSpec) -> None:
        self._locked(lambda: self._commit_events_locked(plan_declare_queue(self.state.clone(), spec)))

    def declare_exchange(self, spec: ExchangeSpec) -> None:
        self._locked(
            lambda: self._commit_events_locked(plan_declare_exchange(self.state.clone(), spec))
        )

    def declare_group(self, spec: GroupSpec) -> None:
        self._locked(lambda: self._commit_events_locked(plan_declare_group(self.state.clone(), spec)))

    def bind(self, spec: BindingSpec) -> None:
        self._locked(lambda: self._commit_events_locked(plan_bind(self.state.clone(), spec)))

    def unbind(self, spec: BindingSpec) -> None:
        self._locked(lambda: self._commit_events_locked(plan_unbind(self.state.clone(), spec)))

    def delete_queue(self, name: str, *, if_empty: bool = False, if_unused: bool = False) -> None:
        self._locked(
            lambda: self._commit_events_locked(
                plan_delete_queue(self.state.clone(), name, if_empty=if_empty, if_unused=if_unused)
            )
        )

    def delete_exchange(self, name: str, *, if_unused: bool = False) -> None:
        self._locked(
            lambda: self._commit_events_locked(
                plan_delete_exchange(self.state.clone(), name, if_unused=if_unused)
            )
        )

    def delete_group(self, queue: str, group: str) -> None:
        self._locked(lambda: self._commit_events_locked(plan_delete_group(self.state.clone(), queue, group)))

    def purge(self, queue: str) -> int:
        def run() -> int:
            events, count = plan_purge(self.state.clone(), queue)
            self._commit_events_locked(events)
            return count

        return self._locked(run)

    def replay(self, source: str, target: str, *, limit: int = 100) -> int:
        def run() -> int:
            events = plan_replay(
                self.state.clone(), self.storage, source, target, limit, self.clock.now_ms()
            )
            self._commit_events_locked(events)
            return sum(1 for event in events if event["op"] == "enqueue")

        return self._locked(run)

    def apply_program(self, program: Program) -> None:
        self._locked(lambda: self._commit_events_locked(plan_program(self.state.clone(), program)))

    def checkpoint(self) -> None:
        def run() -> None:
            self._checkpoint_locked()

        self._locked(run)

    def compact(self) -> None:
        with self._gate:
            self._require_open()
            with self.storage.exclusive(self.options.lock_timeout_s):
                try:
                    self._catch_up_locked()
                    self._gc_locked()
                    trial = self._rewrite_trial()
                    trial.epoch = self.state.epoch + 1
                    self.storage.save_snapshot(dump_state(trial))
                    self.storage.reset_journal()
                    self.state = trial
                    self._batches_since = 0
                    self._gc_locked()
                except Exception:
                    self._recover_locked()
                    raise

    def audit(self, *, deep: bool = False) -> None:
        def run() -> None:
            problems = audit_state(self.state, self.clock.now_ms())
            if deep:
                for queue in self.state.queues.values():
                    for message in queue.messages.values():
                        payload = self.storage.read_payload(message.pointer)
                        if len(payload) != message.pointer.length:
                            problems.append("payload length does not match its pointer")
            if problems:
                raise CorruptData(problems[0])

        self._locked(run)

    def stats(self, queue: str | None = None) -> dict[str, Any]:
        def run() -> dict[str, Any]:
            now = self.clock.now_ms()
            if queue is None:
                return {
                    "last_seq": self.state.last_seq,
                    "id_counter": self.state.id_counter,
                    "journal_batches": self.storage.journal_batch_count(),
                    "counters": dict(self.state.counters),
                    "queues": {name: _queue_stats(item, now) for name, item in sorted(self.state.queues.items())},
                    "exchanges": sorted(self.state.exchanges),
                }
            if queue not in self.state.queues:
                raise QueueNotFound(queue)
            return _queue_stats(self.state.queues[queue], now)

        return self._locked(run)

    def health(self) -> dict[str, Any]:
        if not self._opened or self._closed:
            return {"ok": False, "error": "Closed", "queues": 0, "last_seq": 0}
        try:
            self.audit(deep=False)
        except CorruptData:
            return {"ok": False, "error": "CorruptData", "queues": len(self.state.queues), "last_seq": self.state.last_seq}
        summary = self.stats()
        return {
            "ok": True,
            "error": "",
            "queues": len(self.state.queues),
            "exchanges": len(self.state.exchanges),
            "last_seq": summary["last_seq"],
            "journal_batches": summary["journal_batches"],
        }

    def list_queues(self) -> list[str]:
        return self._locked(lambda: sorted(self.state.queues))

    def list_exchanges(self) -> list[str]:
        return self._locked(lambda: sorted(self.state.exchanges))

    def list_bindings(self, exchange: str | None = None) -> list[dict[str, object]]:
        def run() -> list[dict[str, object]]:
            rows = []
            for binding in self.state.bindings:
                if exchange is None or binding.exchange == exchange:
                    rows.append(binding.to_dict())
            return rows

        return self._locked(run)

    def dump(self) -> dict[str, Any]:
        return self._locked(lambda: dump_state(self.state))

    def logical(self) -> dict[str, Any]:
        return self._locked(lambda: logical_view(self.state))

    def _locked(self, fn):
        with self._gate:
            self._require_open()
            with self.storage.exclusive(self.options.lock_timeout_s):
                self._catch_up_locked()
                return fn()

    def _require_open(self) -> None:
        if not self._opened or self._closed:
            raise Closed("engine is not open")

    def _recover_locked(self) -> None:
        raw = self.storage.load_snapshot()
        self.state = load_state(raw) if raw else EngineState()
        self._batches_since = 0
        self._catch_up_locked()

    def _catch_up_locked(self) -> None:
        self._adopt_snapshot_locked()
        batches = self.storage.read_all_batches()
        expected = self.state.last_seq
        applied = 0
        for batch in batches:
            if batch.seq <= self.state.last_seq:
                continue
            if batch.seq != expected + 1:
                raise CorruptData("journal sequence gap")
            apply_batch(self.state, batch)
            expected = batch.seq
            applied += 1
        self._batches_since += applied

    def _commit_events_locked(self, events: list[dict]) -> int:
        if not events:
            return self.state.last_seq
        batch = EventBatch(seq=self.state.last_seq + 1, events=events)
        trial = self.state.clone()
        apply_batch(trial, batch)
        self.storage.append_batch(batch)
        self.state = trial
        self._batches_since += 1
        logger.debug(
            "commit seq=%s ops=%s",
            batch.seq,
            [event.get("op") for event in events],
        )
        if self._batches_since >= self.options.snapshot_every:
            self._checkpoint_locked()
        return batch.seq

    def _adopt_snapshot_locked(self) -> None:
        """Pick up a snapshot written by another engine after it truncated the journal."""
        raw = self.storage.load_snapshot()
        if not raw:
            return
        disk = load_state(raw)
        if disk.epoch != self.state.epoch or disk.last_seq > self.state.last_seq:
            self.state = disk
            self._batches_since = 0

    def _checkpoint_locked(self) -> None:
        self.state.epoch += 1
        self.storage.save_snapshot(dump_state(self.state))
        self.storage.reset_journal()
        self._batches_since = 0

    def _purge_ephemeral_locked(self) -> None:
        events = []
        for name, queue in self.state.queues.items():
            if queue.spec.durable:
                continue
            busy = bool(queue.messages) or bool(queue.inflight) or any(
                group.inflight for group in queue.groups.values()
            )
            if busy:
                events.append({"op": "purge", "queue": name})
        if events:
            self._commit_events_locked(events)
            self._checkpoint_locked()

    def _gc_locked(self) -> None:
        raw = self.storage.load_snapshot()
        disk = load_state(raw) if raw else None
        refs, actives, queues = referenced_segments(self.state)
        if disk is not None:
            extra_refs, extra_actives, extra_queues = referenced_segments(disk)
            refs |= extra_refs
            actives |= extra_actives
            queues |= extra_queues
        protected = refs | actives
        for name in self.storage.list_queue_dirs():
            if name not in queues and all(item[0] != name for item in protected):
                self.storage.delete_queue_dir(name)
                continue
            for segment in self.storage.list_segments(name):
                if (name, segment) not in protected:
                    self.storage.delete_segment(name, segment)

    def _rewrite_trial(self) -> EngineState:
        trial = self.state.clone()
        for name, queue in trial.queues.items():
            messages = sorted(queue.messages.values(), key=lambda item: item.offset)
            if not messages:
                continue
            queue.active_segment_id = queue.next_segment_id
            queue.next_segment_id = queue.active_segment_id + 1
            for message in messages:
                payload = self.storage.read_payload(message.pointer)
                pointer, active, nxt = _write_payload(trial, self.storage, name, payload)
                message.pointer = pointer
                queue.active_segment_id = active
                queue.next_segment_id = nxt
        return trial

    def _deliveries(self, events: list[dict]) -> list[Delivery]:
        deliveries: list[Delivery] = []
        for event in events:
            if event.get("op") != "claim":
                continue
            queue = self.state.queues[event["queue"]]
            message = queue.messages[event["offset"]]
            deliveries.append(
                Delivery(
                    delivery_tag=event["delivery_tag"],
                    queue=event["queue"],
                    group=event["group"],
                    message_id=message.message_id,
                    body=self.storage.read_payload(message.pointer),
                    headers=dict(message.headers),
                    offset=message.offset,
                    attempt=event["attempt"],
                    routing_key=message.routing_key,
                    content_type=message.content_type,
                    content_encoding=message.content_encoding,
                    correlation_id=message.correlation_id,
                    reply_to=message.reply_to,
                    created_at_ms=message.created_at_ms,
                    ready_at_ms=message.ready_at_ms,
                    expire_at_ms=message.expire_at_ms,
                    priority=message.priority,
                    consumer_id=event["consumer_id"],
                )
            )
        return deliveries


def _publish_results(events: list[dict], seq: int) -> list[PublishResult]:
    return [
        PublishResult(
            message_id=event["message_id"],
            queue=event["queue"],
            offset=event["offset"],
            seq=seq,
        )
        for event in events
        if event.get("op") == "enqueue"
    ]


def _queue_stats(queue, now_ms: int) -> dict[str, Any]:
    blocked = _inflight_offsets(queue)
    ready = 0
    delayed = 0
    expired = 0
    for message in queue.messages.values():
        if _expired(message, now_ms):
            expired += 1
            continue
        if message.offset in blocked:
            continue
        if queue.spec.delivery == "competing" and message.ready_at_ms > now_ms:
            delayed += 1
        else:
            ready += 1
    inflight = (
        len(queue.inflight)
        if queue.spec.delivery == "competing"
        else sum(len(group.inflight) for group in queue.groups.values())
    )
    return {
        "name": queue.spec.name,
        "delivery": queue.spec.delivery,
        "durable": queue.spec.durable,
        "messages": len(queue.messages),
        "ready": ready,
        "delayed": delayed,
        "expired_pending": expired,
        "inflight": inflight,
        "next_offset": queue.next_offset,
        "counters": dict(queue.counters),
        "groups": {
            name: {
                "inflight": len(group.inflight),
                "acked": len(group.acked),
                "skip_before": group.skip_before,
            }
            for name, group in sorted(queue.groups.items())
        },
    }


def builtin_names() -> tuple[str, ...]:
    return tuple(spec.name for spec in builtin_exchanges())


# Imported for tests that want the candidate helper without reaching into planner.
visible_candidates = _candidates
