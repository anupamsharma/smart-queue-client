"""Turn API calls into journal events.

Planning mutates a clone and, when a payload must move, writes it through the
storage object. The caller commits the returned events or throws them away.
A raised error leaves the live engine image unchanged.
"""

from __future__ import annotations

from typing import Any

from queueclient.backoff import retry_delay_ms
from queueclient.constants import MAX_DEATH_DEPTH, MAX_POLL, SEGMENT_HEADER_SIZE
from queueclient.errors import (
    Conflict,
    ConfigError,
    DeliveryNotFound,
    ExchangeNotFound,
    GroupNotFound,
    MessageTooLarge,
    QueueFull,
    QueueNotFound,
    Unroutable,
    ValidationError,
)
from queueclient.message import PublishRequest
from queueclient.names import validate_name, validate_token
from queueclient.pointer import Pointer
from queueclient.program import Program, find_dead_letter_issues
from queueclient.routing import binding_matches, validate_topic_pattern
from queueclient.runtime.reducer import apply_event
from queueclient.runtime.state import EngineState, Inflight, QueueRuntime, StoredMessage
from queueclient.specs import (
    BindingSpec,
    ExchangeSpec,
    GroupSpec,
    QueueSpec,
    effective_ttl_ms,
)
from queueclient.validate import validate_visibility


class Emitter:
    """Apply each event to a simulation immediately so later decisions see it."""

    def __init__(self, sim: EngineState) -> None:
        self.sim = sim
        self.events: list[dict] = []

    def __call__(self, event: dict) -> None:
        apply_event(self.sim, event)
        self.events.append(event)


def choose_segment(
    active: int,
    nxt: int,
    current_size: int,
    payload_len: int,
    max_segment: int,
) -> int:
    """Pick the segment that should receive the next record."""
    record = 8 + payload_len
    if current_size <= 0:
        return active
    if current_size + record > max_segment and current_size > SEGMENT_HEADER_SIZE:
        return nxt
    return active


def _segment_fields(active: int, nxt: int, chosen: int) -> tuple[int, int]:
    if chosen >= nxt:
        return chosen, chosen + 1
    return chosen, nxt


def _alloc(sim: EngineState) -> int:
    return sim.id_counter + 1


def _stored_bytes(queue: QueueRuntime) -> int:
    return sum(message.pointer.length for message in queue.messages.values())


def _inflight_offsets(queue: QueueRuntime) -> set[int]:
    if queue.spec.delivery == "competing":
        return {item.offset for item in queue.inflight.values()}
    found: set[int] = set()
    for group in queue.groups.values():
        found.update(item.offset for item in group.inflight.values())
    return found


def _oldest_droppable(queue: QueueRuntime) -> StoredMessage | None:
    blocked = _inflight_offsets(queue)
    candidates = [message for message in queue.messages.values() if message.offset not in blocked]
    if not candidates:
        return None
    return min(candidates, key=lambda message: message.offset)


def _ensure_capacity(sim: EngineState, queue_name: str, add_bytes: int, emit: Emitter) -> None:
    guard = 0
    while True:
        queue = sim.queues[queue_name]
        over_length = queue.spec.max_length > 0 and len(queue.messages) + 1 > queue.spec.max_length
        over_bytes = queue.spec.max_bytes > 0 and _stored_bytes(queue) + add_bytes > queue.spec.max_bytes
        if not over_length and not over_bytes:
            return
        if queue.spec.overflow != "drop_head":
            raise QueueFull(queue_name)
        victim = _oldest_droppable(queue)
        if victim is None:
            raise QueueFull(queue_name)
        emit({"op": "drop", "queue": queue_name, "offset": victim.offset, "reason": "overflow"})
        guard += 1
        if guard > 100_000:
            raise QueueFull(queue_name)


def _write_payload(sim: EngineState, storage: Any, queue_name: str, payload: bytes) -> tuple[Pointer, int, int]:
    queue = sim.queues[queue_name]
    chosen = choose_segment(
        queue.active_segment_id,
        queue.next_segment_id,
        storage.segment_size(queue_name, queue.active_segment_id),
        len(payload),
        queue.spec.segment_max_bytes,
    )
    pointer = storage.append_payload(queue_name, chosen, payload)
    active, nxt = _segment_fields(queue.active_segment_id, queue.next_segment_id, chosen)
    return pointer, active, nxt


def _message_size(request: PublishRequest) -> int:
    return max(len(request.body), request.logical_size)


def resolve_targets(sim: EngineState, request: PublishRequest) -> tuple[list[str], str]:
    """Return destination queues and the policy to use when nothing matches."""
    if request.queue and request.exchange:
        raise ValidationError("set queue or exchange, not both")
    if request.queue:
        if request.queue not in sim.queues:
            raise QueueNotFound(request.queue)
        return [request.queue], "error"
    if not request.exchange:
        raise ValidationError("queue or exchange is required")
    if request.exchange not in sim.exchanges:
        raise ExchangeNotFound(request.exchange)
    exchange = sim.exchanges[request.exchange]
    found: list[str] = []
    seen: set[str] = set()
    for binding in sim.bindings:
        if binding.exchange != exchange.name:
            continue
        if not binding_matches(exchange.type, binding, request.routing_key, request.headers):
            continue
        if binding.queue in seen or binding.queue not in sim.queues:
            continue
        seen.add(binding.queue)
        found.append(binding.queue)
    policy = exchange.unroutable
    if request.mandatory is True:
        policy = "error"
    elif request.mandatory is False:
        policy = "drop"
    return found, policy


def _check_message_size(sim: EngineState, targets: list[str], request: PublishRequest) -> None:
    size = _message_size(request)
    for target in targets:
        limit = sim.queues[target].spec.max_message_bytes
        if size > limit or len(request.body) > limit:
            raise MessageTooLarge(target, size, limit)


def _enqueue_event(
    sim: EngineState,
    *,
    queue_name: str,
    pointer: Pointer,
    active: int,
    nxt: int,
    headers: dict[str, str],
    priority: int,
    routing_key: str,
    content_type: str,
    content_encoding: str,
    created_at_ms: int,
    ready_at_ms: int,
    expire_at_ms: int | None,
    correlation_id: str,
    reply_to: str,
    origin_queue: str,
) -> dict:
    number = _alloc(sim)
    queue = sim.queues[queue_name]
    return {
        "op": "enqueue",
        "queue": queue_name,
        "offset": queue.next_offset,
        "message_id": f"m_{number:x}",
        "id_counter": number,
        "pointer": pointer.to_dict(),
        "headers": dict(headers),
        "priority": priority,
        "routing_key": routing_key,
        "content_type": content_type,
        "content_encoding": content_encoding,
        "created_at_ms": created_at_ms,
        "ready_at_ms": ready_at_ms,
        "expire_at_ms": expire_at_ms,
        "attempt": 0,
        "correlation_id": correlation_id,
        "reply_to": reply_to,
        "origin_queue": origin_queue,
        "active_segment_id": active,
        "next_segment_id": nxt,
    }


def plan_publish(
    sim: EngineState,
    storage: Any,
    requests: list[PublishRequest],
    now_ms: int,
) -> list[dict]:
    """Plan one atomic batch of publishes."""
    prepared: list[tuple[PublishRequest, list[str], str]] = []
    for request in requests:
        targets, policy = resolve_targets(sim, request)
        _check_message_size(sim, targets, request)
        if not targets and policy == "error":
            raise Unroutable(request.exchange, request.routing_key)
        prepared.append((request, targets, policy))
    emit = Emitter(sim)
    for request, targets, policy in prepared:
        if not targets:
            emit(
                {
                    "op": "unroutable",
                    "exchange": request.exchange,
                    "routing_key": request.routing_key,
                    "size": len(request.body),
                }
            )
            continue
        for target in targets:
            _ensure_capacity(sim, target, len(request.body), emit)
            pointer, active, nxt = _write_payload(sim, storage, target, request.body)
            routing_key = request.routing_key
            if request.queue and not routing_key:
                routing_key = target
            ttl = effective_ttl_ms(sim.queues[target].spec, request.ttl_ms)
            expire = None if ttl == 0 else now_ms + ttl
            emit(
                _enqueue_event(
                    sim,
                    queue_name=target,
                    pointer=pointer,
                    active=active,
                    nxt=nxt,
                    headers=request.headers,
                    priority=request.priority,
                    routing_key=routing_key,
                    content_type=request.content_type,
                    content_encoding=request.content_encoding,
                    created_at_ms=now_ms,
                    ready_at_ms=now_ms + request.delay_ms,
                    expire_at_ms=expire,
                    correlation_id=request.correlation_id,
                    reply_to=request.reply_to,
                    origin_queue="",
                )
            )
    return emit.events


def _expired(message: StoredMessage, now_ms: int) -> bool:
    return message.expire_at_ms is not None and message.expire_at_ms <= now_ms


def _live_inflight(queue: QueueRuntime) -> list[Inflight]:
    if queue.spec.delivery == "competing":
        return list(queue.inflight.values())
    records: list[Inflight] = []
    for group in queue.groups.values():
        records.extend(group.inflight.values())
    return records


def _still_inflight(queue: QueueRuntime, item: Inflight) -> bool:
    current = _inflight_map_get(queue, item.group, item.delivery_tag)
    return current is item or (
        current is not None and current.delivery_tag == item.delivery_tag and current.offset == item.offset
    )


def _inflight_map_get(queue: QueueRuntime, group: str, tag: str) -> Inflight | None:
    if group not in queue.groups:
        return None
    if queue.spec.delivery == "competing":
        return queue.inflight.get(tag)
    return queue.groups[group].inflight.get(tag)


def _death_count(message: StoredMessage) -> int:
    raw = message.headers.get("x-death-count", "0")
    try:
        value = int(raw)
    except ValueError:
        return 0
    return value if value >= 0 else 0


def _death_headers(message: StoredMessage, reason: str, attempt: int) -> dict[str, str]:
    headers = dict(message.headers)
    if "x-first-queue" not in headers:
        headers["x-first-queue"] = message.origin_queue or message.queue
    headers["x-origin-queue"] = message.queue
    headers["x-origin-id"] = message.message_id
    headers["x-death-reason"] = reason
    headers["x-death-attempt"] = str(attempt)
    headers["x-death-count"] = str(_death_count(message) + 1)
    return headers


def _replay_headers(message: StoredMessage) -> dict[str, str]:
    headers = dict(message.headers)
    raw = headers.get("x-replayed", "0")
    try:
        previous = int(raw)
    except ValueError:
        previous = 0
    headers["x-replayed"] = str(previous + 1)
    return headers


def _drop_expired(sim: EngineState, queue_name: str, now_ms: int, emit: Emitter) -> None:
    queue = sim.queues[queue_name]
    for message in list(queue.messages.values()):
        if message.offset not in queue.messages:
            continue
        if _expired(message, now_ms):
            emit({"op": "drop", "queue": queue_name, "offset": message.offset, "reason": "ttl"})


def _drop_retained(sim: EngineState, queue_name: str, now_ms: int, emit: Emitter) -> None:
    queue = sim.queues[queue_name]
    if queue.spec.retention_ms <= 0:
        return
    for message in list(queue.messages.values()):
        if message.offset not in queue.messages:
            continue
        if now_ms - message.created_at_ms < queue.spec.retention_ms:
            continue
        if any(item.visible_until_ms > now_ms for item in _live_inflight(queue) if item.offset == message.offset):
            continue
        emit({"op": "drop", "queue": queue_name, "offset": message.offset, "reason": "retention"})


def _forward_or_drop(
    sim: EngineState,
    storage: Any,
    queue: QueueRuntime,
    message: StoredMessage,
    *,
    reason: str,
    attempt: int,
    now_ms: int,
    emit: Emitter,
    settle_group: str | None,
    settle_tag: str | None,
) -> None:
    """Dead-letter `message`, or drop it when forwarding is not possible."""
    target_name = queue.spec.dead_letter
    blocked = not target_name or _death_count(message) >= MAX_DEATH_DEPTH
    if blocked:
        emit({"op": "drop", "queue": queue.spec.name, "offset": message.offset, "reason": "depth" if _death_count(message) >= MAX_DEATH_DEPTH else "rejected"})
        return
    payload = storage.read_payload(message.pointer)
    _ensure_capacity(sim, target_name, len(payload), emit)
    pointer, active, nxt = _write_payload(sim, storage, target_name, payload)
    if queue.spec.delivery == "broadcast" and settle_group and settle_tag:
        emit(
            {
                "op": "ack",
                "queue": queue.spec.name,
                "group": settle_group,
                "delivery_tag": settle_tag,
            }
        )
    else:
        emit(
            {
                "op": "drop",
                "queue": queue.spec.name,
                "offset": message.offset,
                "reason": "dead_letter",
                "group": settle_group,
                "delivery_tag": settle_tag,
            }
        )
    target = sim.queues[target_name]
    ttl = effective_ttl_ms(target.spec, None)
    emit(
        _enqueue_event(
            sim,
            queue_name=target_name,
            pointer=pointer,
            active=active,
            nxt=nxt,
            headers=_death_headers(message, reason, attempt),
            priority=message.priority,
            routing_key=message.routing_key,
            content_type=message.content_type,
            content_encoding=message.content_encoding,
            created_at_ms=now_ms,
            ready_at_ms=now_ms,
            expire_at_ms=None if ttl == 0 else now_ms + ttl,
            correlation_id=message.correlation_id,
            reply_to=message.reply_to,
            origin_queue=message.queue,
        )
    )


def _reap_visibility(sim: EngineState, storage: Any, queue_name: str, now_ms: int, emit: Emitter) -> None:
    queue = sim.queues[queue_name]
    snapshot = _live_inflight(queue)
    for item in snapshot:
        queue = sim.queues[queue_name]
        if not _still_inflight(queue, item):
            continue
        if item.visible_until_ms > now_ms:
            continue
        message = queue.messages.get(item.offset)
        if message is None or _expired(message, now_ms):
            continue
        if item.attempt >= queue.spec.max_deliveries:
            _forward_or_drop(
                sim,
                storage,
                queue,
                message,
                reason="max_deliveries",
                attempt=item.attempt,
                now_ms=now_ms,
                emit=emit,
                settle_group=item.group,
                settle_tag=item.delivery_tag,
            )
            continue
        delay = retry_delay_ms(item.attempt, queue.spec)
        emit(
            {
                "op": "requeue",
                "queue": queue_name,
                "group": item.group,
                "delivery_tag": item.delivery_tag,
                "ready_at_ms": now_ms + delay,
                "attempt": item.attempt,
            }
        )


def maintain_queue(sim: EngineState, storage: Any, queue_name: str, now_ms: int, emit: Emitter) -> None:
    """Drop expired messages and return invisible claims that have timed out."""
    _drop_expired(sim, queue_name, now_ms, emit)
    _drop_retained(sim, queue_name, now_ms, emit)
    _reap_visibility(sim, storage, queue_name, now_ms, emit)


def plan_maintain(
    sim: EngineState,
    storage: Any,
    queue_name: str | None,
    now_ms: int,
) -> list[dict]:
    emit = Emitter(sim)
    if queue_name is None:
        for name in list(sim.queues):
            maintain_queue(sim, storage, name, now_ms, emit)
        return emit.events
    if queue_name not in sim.queues:
        raise QueueNotFound(queue_name)
    maintain_queue(sim, storage, queue_name, now_ms, emit)
    return emit.events


def _declare_group_event(sim: EngineState, spec: GroupSpec, emit: Emitter) -> None:
    if spec.queue not in sim.queues:
        raise QueueNotFound(spec.queue)
    queue = sim.queues[spec.queue]
    existing = queue.groups.get(spec.name)
    if existing is not None:
        if existing.spec.to_dict() != spec.to_dict():
            raise Conflict(f"group already exists with a different spec: {spec.name}")
        return
    skip = queue.next_offset if spec.start == "latest" and queue.spec.delivery == "broadcast" else 1
    emit({"op": "group_declare", "queue": spec.queue, "spec": spec.to_dict(), "skip_before": skip})


def _candidates(queue: QueueRuntime, group_name: str, now_ms: int) -> list[StoredMessage]:
    group = queue.groups[group_name]
    if queue.spec.delivery == "competing":
        blocked = {item.offset for item in queue.inflight.values()}
    else:
        blocked = {item.offset for item in group.inflight.values()}
    chosen: list[StoredMessage] = []
    for message in queue.messages.values():
        if message.offset in blocked or _expired(message, now_ms):
            continue
        if queue.spec.delivery == "broadcast":
            if message.offset < group.skip_before or message.offset in group.acked:
                continue
            held = group.holds.get(message.offset)
            if held is not None and held > now_ms:
                continue
        elif message.ready_at_ms > now_ms:
            continue
        chosen.append(message)
    chosen.sort(key=lambda message: (-message.priority, message.offset))
    return chosen


def plan_poll(
    sim: EngineState,
    storage: Any,
    *,
    queue_name: str,
    group_name: str,
    limit: int | None,
    visibility_timeout_ms: int | None,
    consumer_id: str,
    group_spec: GroupSpec | None,
    now_ms: int,
) -> list[dict]:
    """Maintain one queue, declare the group when needed, and claim messages."""
    validate_name("queue", queue_name)
    validate_name("group", group_name)
    consumer_id = validate_token("consumer_id", consumer_id, allow_empty=False)
    if queue_name not in sim.queues:
        raise QueueNotFound(queue_name)
    emit = Emitter(sim)
    if group_name not in sim.queues[queue_name].groups:
        spec = group_spec or GroupSpec(name=group_name, queue=queue_name)
        if spec.name != group_name or spec.queue != queue_name:
            raise ValidationError("group spec does not match the poll request")
        _declare_group_event(sim, spec, emit)
    maintain_queue(sim, storage, queue_name, now_ms, emit)
    queue = sim.queues[queue_name]
    group = queue.groups[group_name]
    if visibility_timeout_ms is None:
        visibility = group.spec.visibility_timeout_ms
    else:
        visibility = validate_visibility(visibility_timeout_ms)
    inflight = queue.inflight if queue.spec.delivery == "competing" else group.inflight
    mine = [item for item in inflight.values() if item.group == group_name]
    room = group.spec.max_inflight - len(mine)
    requested = group.spec.prefetch if limit is None else limit
    if isinstance(requested, bool) or not isinstance(requested, int) or requested < 1:
        raise ValidationError("limit must be a positive integer")
    take = min(requested, MAX_POLL, max(room, 0))
    for message in _candidates(queue, group_name, now_ms)[:take]:
        number = _alloc(sim)
        if queue.spec.delivery == "broadcast":
            attempt = group.attempts.get(message.offset, 0) + 1
        else:
            attempt = message.attempt + 1
        emit(
            {
                "op": "claim",
                "queue": queue_name,
                "group": group_name,
                "offset": message.offset,
                "delivery_tag": f"d_{number:x}",
                "id_counter": number,
                "visible_until_ms": now_ms + visibility,
                "attempt": attempt,
                "consumer_id": consumer_id,
            }
        )
    return emit.events


def plan_ack(sim: EngineState, queue_name: str, group_name: str, delivery_tag: str) -> list[dict]:
    _require_delivery(sim, queue_name, group_name, delivery_tag)
    return [{"op": "ack", "queue": queue_name, "group": group_name, "delivery_tag": delivery_tag}]


def plan_nack(
    sim: EngineState,
    storage: Any,
    queue_name: str,
    group_name: str,
    delivery_tag: str,
    requeue: bool,
    now_ms: int,
) -> list[dict]:
    queue, item = _require_delivery(sim, queue_name, group_name, delivery_tag)
    message = queue.messages[item.offset]
    emit = Emitter(sim)
    if requeue and item.attempt < queue.spec.max_deliveries:
        delay = retry_delay_ms(item.attempt, queue.spec)
        emit(
            {
                "op": "requeue",
                "queue": queue_name,
                "group": group_name,
                "delivery_tag": delivery_tag,
                "ready_at_ms": now_ms + delay,
                "attempt": item.attempt,
            }
        )
        return emit.events
    reason = "max_deliveries" if requeue else "rejected"
    if not requeue and queue.spec.nack_without_requeue == "drop":
        if queue.spec.delivery == "broadcast":
            emit({"op": "ack", "queue": queue_name, "group": group_name, "delivery_tag": delivery_tag})
        else:
            emit({"op": "drop", "queue": queue_name, "offset": item.offset, "reason": "rejected"})
        return emit.events
    _forward_or_drop(
        sim,
        storage,
        queue,
        message,
        reason=reason,
        attempt=item.attempt,
        now_ms=now_ms,
        emit=emit,
        settle_group=group_name,
        settle_tag=delivery_tag,
    )
    return emit.events


def plan_extend(
    sim: EngineState,
    queue_name: str,
    group_name: str,
    delivery_tag: str,
    visibility_timeout_ms: int,
    now_ms: int,
) -> list[dict]:
    _require_delivery(sim, queue_name, group_name, delivery_tag)
    visibility = validate_visibility(visibility_timeout_ms)
    return [
        {
            "op": "extend",
            "queue": queue_name,
            "group": group_name,
            "delivery_tag": delivery_tag,
            "visible_until_ms": now_ms + visibility,
        }
    ]


def _require_delivery(
    sim: EngineState, queue_name: str, group_name: str, delivery_tag: str
) -> tuple[QueueRuntime, Inflight]:
    if queue_name not in sim.queues:
        raise QueueNotFound(queue_name)
    queue = sim.queues[queue_name]
    if group_name not in queue.groups:
        raise GroupNotFound(queue_name, group_name)
    if queue.spec.delivery == "competing":
        item = queue.inflight.get(delivery_tag)
    else:
        item = queue.groups[group_name].inflight.get(delivery_tag)
    if item is None or item.group != group_name:
        raise DeliveryNotFound(delivery_tag)
    return queue, item


def plan_declare_queue(sim: EngineState, spec: QueueSpec) -> list[dict]:
    existing = sim.queues.get(spec.name)
    if existing is not None:
        if existing.spec.to_dict() != spec.to_dict():
            raise Conflict(f"queue already exists with a different spec: {spec.name}")
        return []
    graph = {name: queue.spec.dead_letter for name, queue in sim.queues.items()}
    graph[spec.name] = spec.dead_letter
    known = set(graph)
    if spec.dead_letter and spec.dead_letter not in known:
        raise ConfigError(f"dead letter queue not found: {spec.dead_letter}")
    find_dead_letter_issues(graph, require_targets=True, known=known)
    return [
        {
            "op": "queue_declare",
            "spec": spec.to_dict(),
            "active_segment_id": 1,
            "next_segment_id": 2,
        }
    ]


def plan_declare_exchange(sim: EngineState, spec: ExchangeSpec, *, allow_builtin: bool = False) -> list[dict]:
    if spec.builtin and not allow_builtin:
        raise ValidationError("builtin exchanges are created by the engine")
    existing = sim.exchanges.get(spec.name)
    if existing is not None:
        if not existing.equivalent(spec):
            raise Conflict(f"exchange already exists with a different spec: {spec.name}")
        return []
    return [{"op": "exchange_declare", "spec": spec.to_dict()}]


def plan_bind(sim: EngineState, spec: BindingSpec) -> list[dict]:
    if spec.exchange not in sim.exchanges:
        raise ExchangeNotFound(spec.exchange)
    if spec.queue not in sim.queues:
        raise QueueNotFound(spec.queue)
    if sim.exchanges[spec.exchange].type == "topic":
        validate_topic_pattern(spec.routing_key)
    if any(item.identity() == spec.identity() for item in sim.bindings):
        return []
    return [{"op": "bind", "spec": spec.to_dict()}]


def plan_unbind(sim: EngineState, spec: BindingSpec) -> list[dict]:
    if not any(item.identity() == spec.identity() for item in sim.bindings):
        raise ConfigError("binding does not exist")
    return [{"op": "unbind", "spec": spec.to_dict()}]


def plan_declare_group(sim: EngineState, spec: GroupSpec) -> list[dict]:
    emit = Emitter(sim)
    _declare_group_event(sim, spec, emit)
    return emit.events


def plan_delete_group(sim: EngineState, queue_name: str, group_name: str) -> list[dict]:
    if queue_name not in sim.queues:
        raise QueueNotFound(queue_name)
    queue = sim.queues[queue_name]
    if group_name not in queue.groups:
        raise GroupNotFound(queue_name, group_name)
    if any(item.group == group_name for item in queue.inflight.values()):
        raise Conflict("group has in-flight deliveries")
    if queue.groups[group_name].inflight:
        raise Conflict("group has in-flight deliveries")
    return [{"op": "group_delete", "queue": queue_name, "group": group_name}]


def plan_delete_queue(sim: EngineState, name: str, *, if_empty: bool, if_unused: bool) -> list[dict]:
    if name not in sim.queues:
        raise QueueNotFound(name)
    queue = sim.queues[name]
    busy = bool(queue.messages) or bool(queue.inflight) or any(group.inflight for group in queue.groups.values())
    if if_empty and busy:
        raise Conflict("queue is not empty")
    used = any(item.queue == name for item in sim.bindings) or bool(queue.groups)
    if if_unused and used:
        raise Conflict("queue is still in use")
    return [{"op": "queue_delete", "queue": name}]


def plan_delete_exchange(sim: EngineState, name: str, *, if_unused: bool) -> list[dict]:
    if name not in sim.exchanges:
        raise ExchangeNotFound(name)
    if sim.exchanges[name].builtin:
        raise Conflict("builtin exchange cannot be deleted")
    if if_unused and any(item.exchange == name for item in sim.bindings):
        raise Conflict("exchange is still in use")
    return [{"op": "exchange_delete", "exchange": name}]


def plan_purge(sim: EngineState, name: str) -> tuple[list[dict], int]:
    if name not in sim.queues:
        raise QueueNotFound(name)
    count = len(sim.queues[name].messages)
    return [{"op": "purge", "queue": name}], count


def plan_replay(
    sim: EngineState,
    storage: Any,
    source_name: str,
    target_name: str,
    limit: int,
    now_ms: int,
) -> list[dict]:
    if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > MAX_POLL:
        raise ValidationError("replay limit is out of range")
    if source_name not in sim.queues:
        raise QueueNotFound(source_name)
    if target_name not in sim.queues:
        raise QueueNotFound(target_name)
    source = sim.queues[source_name]
    if source.spec.delivery != "competing":
        raise Conflict("replay supports competing queues")
    blocked = _inflight_offsets(source)
    messages = [
        message
        for message in source.messages.values()
        if message.offset not in blocked and not _expired(message, now_ms)
    ]
    messages.sort(key=lambda message: message.offset)
    emit = Emitter(sim)
    for message in messages[:limit]:
        payload = storage.read_payload(message.pointer)
        _ensure_capacity(sim, target_name, len(payload), emit)
        pointer, active, nxt = _write_payload(sim, storage, target_name, payload)
        emit({"op": "drop", "queue": source_name, "offset": message.offset, "reason": "replay"})
        target = sim.queues[target_name]
        ttl = effective_ttl_ms(target.spec, None)
        emit(
            _enqueue_event(
                sim,
                queue_name=target_name,
                pointer=pointer,
                active=active,
                nxt=nxt,
                headers=_replay_headers(message),
                priority=message.priority,
                routing_key=message.routing_key,
                content_type=message.content_type,
                content_encoding=message.content_encoding,
                created_at_ms=now_ms,
                ready_at_ms=now_ms,
                expire_at_ms=None if ttl == 0 else now_ms + ttl,
                correlation_id=message.correlation_id,
                reply_to=message.reply_to,
                origin_queue=source_name,
            )
        )
    return emit.events


def plan_program(sim: EngineState, program: Program) -> list[dict]:
    """Declare every object in `program`, then reject a dead-letter cycle."""
    program.validate()
    emit = Emitter(sim)
    for spec in program.exchanges:
        events = plan_declare_exchange(sim, spec, allow_builtin=False)
        for event in events:
            emit(event)
    for spec in program.queues:
        existing = sim.queues.get(spec.name)
        if existing is not None:
            if existing.spec.to_dict() != spec.to_dict():
                raise Conflict(f"queue already exists with a different spec: {spec.name}")
            continue
        emit(
            {
                "op": "queue_declare",
                "spec": spec.to_dict(),
                "active_segment_id": 1,
                "next_segment_id": 2,
            }
        )
    graph = {name: queue.spec.dead_letter for name, queue in sim.queues.items()}
    find_dead_letter_issues(graph, require_targets=True, known=set(graph))
    for spec in program.bindings:
        for event in plan_bind(sim, spec):
            emit(event)
    for spec in program.groups:
        _declare_group_event(sim, spec, emit)
    return emit.events


def missing_builtin_events(sim: EngineState) -> list[dict]:
    from queueclient.specs import builtin_exchanges

    events: list[dict] = []
    for spec in builtin_exchanges():
        events.extend(plan_declare_exchange(sim, spec, allow_builtin=True))
    return events
