"""Apply journal events to in-memory state.

The reducer never reads payloads. Callers persist events before swapping the
resulting state into the live engine, so a failed apply does not change the
caller's current image.
"""

from __future__ import annotations

from queueclient.batch import EventBatch
from queueclient.constants import DROP_REASONS
from queueclient.errors import CorruptData
from queueclient.pointer import Pointer
from queueclient.runtime.state import (
    EngineState,
    GroupRuntime,
    Inflight,
    QueueRuntime,
    StoredMessage,
    empty_counters,
)
from queueclient.specs import BindingSpec, ExchangeSpec, GroupSpec, QueueSpec


def apply_batch(state: EngineState, batch: EventBatch) -> None:
    """Apply `batch` when it is the next sequence number."""
    if batch.seq <= state.last_seq:
        return
    if batch.seq != state.last_seq + 1:
        raise CorruptData("journal sequence gap")
    if not batch.events:
        raise CorruptData("empty event batch")
    for event in batch.events:
        apply_event(state, event)
    state.last_seq = batch.seq


def apply_event(state: EngineState, event: object) -> None:
    if not isinstance(event, dict) or not isinstance(event.get("op"), str):
        raise CorruptData("event is invalid")
    handler = _HANDLERS.get(event["op"])
    if handler is None:
        raise CorruptData("unknown event")
    handler(state, event)


def bump(state: EngineState, key: str, n: int = 1, queue: str | None = None) -> None:
    if key not in state.counters:
        raise CorruptData("unknown counter")
    if n < 0:
        raise CorruptData("negative counter update")
    state.counters[key] += n
    if queue is not None:
        state.queues[queue].counters[key] += n


def _require(event: dict, *keys: str) -> None:
    missing = [key for key in keys if key not in event]
    if missing:
        raise CorruptData("event is missing fields")


def _touch_counter(state: EngineState, event: dict) -> None:
    if "id_counter" not in event:
        return
    value = event["id_counter"]
    if isinstance(value, bool) or not isinstance(value, int):
        raise CorruptData("id counter is invalid")
    if value != state.id_counter + 1:
        raise CorruptData("id counter gap")
    state.id_counter = value


def _queue(state: EngineState, name: object) -> QueueRuntime:
    if not isinstance(name, str) or name not in state.queues:
        raise CorruptData("event references a missing queue")
    return state.queues[name]


def _inflight_map(queue: QueueRuntime, group: str) -> dict[str, Inflight]:
    if group not in queue.groups:
        raise CorruptData("event references a missing group")
    if queue.spec.delivery == "competing":
        return queue.inflight
    return queue.groups[group].inflight


def _take_inflight(queue: QueueRuntime, group: str, tag: object) -> Inflight:
    if not isinstance(tag, str):
        raise CorruptData("delivery tag is invalid")
    found = _inflight_map(queue, group).pop(tag, None)
    if found is None or found.group != group:
        raise CorruptData("delivery is not in flight")
    return found


def _find_inflight(queue: QueueRuntime, group: str, tag: object) -> Inflight:
    if not isinstance(tag, str):
        raise CorruptData("delivery tag is invalid")
    found = _inflight_map(queue, group).get(tag)
    if found is None or found.group != group:
        raise CorruptData("delivery is not in flight")
    return found


def _forget_offset(queue: QueueRuntime, offset: int) -> StoredMessage:
    message = queue.messages.pop(offset, None)
    if message is None:
        raise CorruptData("message offset is missing")
    if queue.spec.delivery == "competing":
        stale = [tag for tag, item in queue.inflight.items() if item.offset == offset]
        for tag in stale:
            queue.inflight.pop(tag)
    for group in queue.groups.values():
        stale = [tag for tag, item in group.inflight.items() if item.offset == offset]
        for tag in stale:
            group.inflight.pop(tag)
        group.acked.discard(offset)
        group.holds.pop(offset, None)
        group.attempts.pop(offset, None)
    return message


def _release_broadcast(state: EngineState, queue: QueueRuntime, offset: int) -> None:
    if queue.spec.delivery != "broadcast" or not queue.groups:
        return
    if offset not in queue.messages:
        return
    for group in queue.groups.values():
        if offset < group.skip_before or offset in group.acked:
            continue
        return
    queue.messages.pop(offset)
    bump(state, "released", queue=queue.spec.name)


def _apply_queue_declare(state: EngineState, event: dict) -> None:
    _require(event, "spec", "active_segment_id", "next_segment_id")
    spec = QueueSpec.from_dict(event["spec"])
    if spec.name in state.queues:
        raise CorruptData("queue already exists")
    if event["active_segment_id"] != 1 or event["next_segment_id"] != 2:
        raise CorruptData("new queue segment cursor is invalid")
    state.queues[spec.name] = QueueRuntime(spec=spec, counters=empty_counters())


def _apply_queue_delete(state: EngineState, event: dict) -> None:
    _require(event, "queue")
    queue = _queue(state, event["queue"])
    bump(state, "purged", len(queue.messages), queue.spec.name)
    name = queue.spec.name
    state.queues.pop(name)
    state.bindings = [item for item in state.bindings if item.queue != name]


def _apply_exchange_declare(state: EngineState, event: dict) -> None:
    _require(event, "spec")
    spec = ExchangeSpec.from_dict(event["spec"])
    existing = state.exchanges.get(spec.name)
    if existing is not None:
        if existing.equivalent(spec):
            return
        raise CorruptData("exchange already exists")
    state.exchanges[spec.name] = spec


def _apply_exchange_delete(state: EngineState, event: dict) -> None:
    _require(event, "exchange")
    name = event["exchange"]
    if not isinstance(name, str) or name not in state.exchanges:
        raise CorruptData("event references a missing exchange")
    if state.exchanges[name].builtin:
        raise CorruptData("builtin exchange cannot be deleted")
    state.exchanges.pop(name)
    state.bindings = [item for item in state.bindings if item.exchange != name]


def _apply_bind(state: EngineState, event: dict) -> None:
    _require(event, "spec")
    spec = BindingSpec.from_dict(event["spec"])
    if spec.exchange not in state.exchanges or spec.queue not in state.queues:
        raise CorruptData("binding references a missing endpoint")
    if any(item.identity() == spec.identity() for item in state.bindings):
        raise CorruptData("binding already exists")
    state.bindings.append(spec)


def _apply_unbind(state: EngineState, event: dict) -> None:
    _require(event, "spec")
    spec = BindingSpec.from_dict(event["spec"])
    kept = [item for item in state.bindings if item.identity() != spec.identity()]
    if len(kept) == len(state.bindings):
        raise CorruptData("binding does not exist")
    state.bindings = kept


def _apply_group_declare(state: EngineState, event: dict) -> None:
    _require(event, "spec", "skip_before")
    spec = GroupSpec.from_dict(event["spec"])
    queue = _queue(state, spec.queue)
    if event.get("queue") not in (None, spec.queue):
        raise CorruptData("group queue does not match")
    if spec.name in queue.groups:
        raise CorruptData("group already exists")
    skip = event["skip_before"]
    if isinstance(skip, bool) or not isinstance(skip, int) or skip < 1:
        raise CorruptData("group cursor is invalid")
    queue.groups[spec.name] = GroupRuntime(spec=spec, skip_before=skip)


def _apply_group_delete(state: EngineState, event: dict) -> None:
    _require(event, "queue", "group")
    queue = _queue(state, event["queue"])
    name = event["group"]
    if not isinstance(name, str) or name not in queue.groups:
        raise CorruptData("event references a missing group")
    if any(item.group == name for item in queue.inflight.values()):
        raise CorruptData("group still has in-flight deliveries")
    if queue.groups[name].inflight:
        raise CorruptData("group still has in-flight deliveries")
    queue.groups.pop(name)


def _apply_enqueue(state: EngineState, event: dict) -> None:
    _require(
        event,
        "queue",
        "offset",
        "message_id",
        "id_counter",
        "pointer",
        "headers",
        "priority",
        "routing_key",
        "content_type",
        "content_encoding",
        "created_at_ms",
        "ready_at_ms",
        "expire_at_ms",
        "attempt",
        "correlation_id",
        "reply_to",
        "origin_queue",
        "active_segment_id",
        "next_segment_id",
    )
    _touch_counter(state, event)
    queue = _queue(state, event["queue"])
    if event["message_id"] != f"m_{event['id_counter']:x}":
        raise CorruptData("message id does not match the id counter")
    if event["offset"] != queue.next_offset:
        raise CorruptData("message offset is out of order")
    if event["attempt"] != 0:
        raise CorruptData("new message attempt must be zero")
    headers = event["headers"]
    if not isinstance(headers, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in headers.items()
    ):
        raise CorruptData("enqueue headers are invalid")
    pointer = Pointer.from_dict(event["pointer"])
    if pointer.queue != queue.spec.name:
        raise CorruptData("pointer queue does not match")
    active = event["active_segment_id"]
    nxt = event["next_segment_id"]
    if isinstance(active, bool) or not isinstance(active, int) or active < 1:
        raise CorruptData("segment id is invalid")
    if isinstance(nxt, bool) or not isinstance(nxt, int) or nxt <= active:
        raise CorruptData("segment id is invalid")
    expire = event["expire_at_ms"]
    if expire is not None and (isinstance(expire, bool) or not isinstance(expire, int)):
        raise CorruptData("expiry is invalid")
    message = StoredMessage(
        offset=event["offset"],
        message_id=event["message_id"],
        queue=queue.spec.name,
        pointer=pointer,
        headers=dict(headers),
        priority=event["priority"],
        routing_key=event["routing_key"],
        content_type=event["content_type"],
        content_encoding=event["content_encoding"],
        created_at_ms=event["created_at_ms"],
        ready_at_ms=event["ready_at_ms"],
        expire_at_ms=expire,
        attempt=0,
        correlation_id=event["correlation_id"],
        reply_to=event["reply_to"],
        origin_queue=event["origin_queue"],
    )
    queue.messages[message.offset] = message
    queue.next_offset += 1
    queue.active_segment_id = active
    queue.next_segment_id = nxt
    bump(state, "enqueued", queue=queue.spec.name)


def _apply_claim(state: EngineState, event: dict) -> None:
    _require(
        event,
        "queue",
        "group",
        "offset",
        "delivery_tag",
        "id_counter",
        "visible_until_ms",
        "attempt",
        "consumer_id",
    )
    _touch_counter(state, event)
    queue = _queue(state, event["queue"])
    group_name = event["group"]
    if not isinstance(group_name, str) or group_name not in queue.groups:
        raise CorruptData("claim group is missing")
    if event["delivery_tag"] != f"d_{event['id_counter']:x}":
        raise CorruptData("delivery tag does not match the id counter")
    message = queue.messages.get(event["offset"])
    if message is None:
        raise CorruptData("claim offset is missing")
    inflight = _inflight_map(queue, group_name)
    if event["delivery_tag"] in inflight:
        raise CorruptData("delivery tag already exists")
    if any(item.offset == message.offset for item in inflight.values()):
        raise CorruptData("message is already in flight")
    if not isinstance(event["attempt"], int) or isinstance(event["attempt"], bool):
        raise CorruptData("claim attempt is invalid")
    if queue.spec.delivery == "broadcast":
        group = queue.groups[group_name]
        if message.offset < group.skip_before or message.offset in group.acked:
            raise CorruptData("claim conflicts with the group cursor")
        expected = group.attempts.get(message.offset, 0) + 1
        if event["attempt"] != expected:
            raise CorruptData("claim attempt does not match the group")
        group.attempts[message.offset] = event["attempt"]
        group.holds.pop(message.offset, None)
    else:
        if event["attempt"] != message.attempt + 1:
            raise CorruptData("claim attempt does not match the message")
        message.attempt = event["attempt"]
    record = Inflight(
        delivery_tag=event["delivery_tag"],
        offset=message.offset,
        group=group_name,
        consumer_id=event["consumer_id"],
        visible_until_ms=event["visible_until_ms"],
        attempt=event["attempt"],
    )
    inflight[record.delivery_tag] = record
    bump(state, "delivered", queue=queue.spec.name)


def _apply_ack(state: EngineState, event: dict) -> None:
    _require(event, "queue", "group", "delivery_tag")
    queue = _queue(state, event["queue"])
    inflight = _take_inflight(queue, event["group"], event["delivery_tag"])
    if queue.spec.delivery == "competing":
        if queue.messages.pop(inflight.offset, None) is None:
            raise CorruptData("acked message is missing")
    else:
        group = queue.groups[event["group"]]
        group.acked.add(inflight.offset)
        group.holds.pop(inflight.offset, None)
        _release_broadcast(state, queue, inflight.offset)
    bump(state, "acked", queue=queue.spec.name)


def _apply_requeue(state: EngineState, event: dict) -> None:
    _require(event, "queue", "group", "delivery_tag", "ready_at_ms", "attempt")
    queue = _queue(state, event["queue"])
    inflight = _take_inflight(queue, event["group"], event["delivery_tag"])
    message = queue.messages.get(inflight.offset)
    if message is None:
        raise CorruptData("requeued message is missing")
    if isinstance(event["attempt"], bool) or not isinstance(event["attempt"], int):
        raise CorruptData("requeue attempt is invalid")
    if isinstance(event["ready_at_ms"], bool) or not isinstance(event["ready_at_ms"], int):
        raise CorruptData("requeue time is invalid")
    if queue.spec.delivery == "competing":
        message.attempt = event["attempt"]
        message.ready_at_ms = event["ready_at_ms"]
    else:
        group = queue.groups[event["group"]]
        group.attempts[inflight.offset] = event["attempt"]
        group.holds[inflight.offset] = event["ready_at_ms"]
    bump(state, "requeued", queue=queue.spec.name)


def _apply_drop(state: EngineState, event: dict) -> None:
    _require(event, "queue", "offset", "reason")
    queue = _queue(state, event["queue"])
    reason = event["reason"]
    if reason not in DROP_REASONS:
        raise CorruptData("drop reason is invalid")
    tag = event.get("delivery_tag")
    if isinstance(tag, str):
        inflight = _take_inflight(queue, event["group"], tag)
        if inflight.offset != event["offset"]:
            raise CorruptData("drop delivery does not match the offset")
    _forget_offset(queue, event["offset"])
    bump(state, DROP_REASONS[reason], queue=queue.spec.name)


def _apply_extend(state: EngineState, event: dict) -> None:
    _require(event, "queue", "group", "delivery_tag", "visible_until_ms")
    queue = _queue(state, event["queue"])
    inflight = _find_inflight(queue, event["group"], event["delivery_tag"])
    inflight.visible_until_ms = event["visible_until_ms"]


def _apply_purge(state: EngineState, event: dict) -> None:
    _require(event, "queue")
    queue = _queue(state, event["queue"])
    count = len(queue.messages)
    queue.messages.clear()
    queue.inflight.clear()
    for group in queue.groups.values():
        group.inflight.clear()
        group.acked.clear()
        group.holds.clear()
        group.attempts.clear()
        group.skip_before = queue.next_offset
    bump(state, "purged", count, queue.spec.name)


def _apply_unroutable(state: EngineState, event: dict) -> None:
    _require(event, "exchange", "routing_key", "size")
    if event["exchange"] not in state.exchanges:
        raise CorruptData("unroutable exchange is missing")
    bump(state, "unroutable")


_HANDLERS = {
    "queue_declare": _apply_queue_declare,
    "queue_delete": _apply_queue_delete,
    "exchange_declare": _apply_exchange_declare,
    "exchange_delete": _apply_exchange_delete,
    "bind": _apply_bind,
    "unbind": _apply_unbind,
    "group_declare": _apply_group_declare,
    "group_delete": _apply_group_delete,
    "enqueue": _apply_enqueue,
    "claim": _apply_claim,
    "ack": _apply_ack,
    "requeue": _apply_requeue,
    "drop": _apply_drop,
    "extend": _apply_extend,
    "purge": _apply_purge,
    "unroutable": _apply_unroutable,
}
