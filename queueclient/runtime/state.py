"""In-memory image of durable queue state, plus snapshot conversion."""

from __future__ import annotations

from dataclasses import dataclass, field

from queueclient.constants import COUNTER_KEYS, SCHEMA_VERSION
from queueclient.errors import CorruptData, QueueNotFound
from queueclient.pointer import Pointer
from queueclient.specs import BindingSpec, ExchangeSpec, GroupSpec, QueueSpec


def empty_counters() -> dict[str, int]:
    return {key: 0 for key in COUNTER_KEYS}


def _copy_counters(raw: object) -> dict[str, int]:
    if not isinstance(raw, dict):
        raise CorruptData("counters must be an object")
    if set(raw) != set(COUNTER_KEYS):
        raise CorruptData("counter names do not match this version")
    copied: dict[str, int] = {}
    for key in COUNTER_KEYS:
        value = raw[key]
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise CorruptData("counter value is invalid")
        copied[key] = value
    return copied


@dataclass
class StoredMessage:
    """Metadata for one live message. The payload lives in a segment."""

    offset: int
    message_id: str
    queue: str
    pointer: Pointer
    headers: dict[str, str]
    priority: int
    routing_key: str
    content_type: str
    content_encoding: str
    created_at_ms: int
    ready_at_ms: int
    expire_at_ms: int | None
    attempt: int
    correlation_id: str
    reply_to: str
    origin_queue: str


@dataclass
class Inflight:
    """A claim that hides a message until ack, reject, or the visibility deadline."""

    delivery_tag: str
    offset: int
    group: str
    consumer_id: str
    visible_until_ms: int
    attempt: int


@dataclass
class GroupRuntime:
    """Cursor and in-flight set for one consumer group.

    `holds` and `attempts` are used by broadcast queues so one group can delay
    or count a redelivery without changing the shared message record.
    """

    spec: GroupSpec
    inflight: dict[str, Inflight] = field(default_factory=dict)
    acked: set[int] = field(default_factory=set)
    skip_before: int = 1
    holds: dict[int, int] = field(default_factory=dict)
    attempts: dict[int, int] = field(default_factory=dict)


@dataclass
class QueueRuntime:
    """Live messages and groups for one queue."""

    spec: QueueSpec
    messages: dict[int, StoredMessage] = field(default_factory=dict)
    next_offset: int = 1
    inflight: dict[str, Inflight] = field(default_factory=dict)
    groups: dict[str, GroupRuntime] = field(default_factory=dict)
    active_segment_id: int = 1
    next_segment_id: int = 2
    counters: dict[str, int] = field(default_factory=empty_counters)


@dataclass
class EngineState:
    """Everything a restart must rebuild, except payload bytes."""

    queues: dict[str, QueueRuntime] = field(default_factory=dict)
    exchanges: dict[str, ExchangeSpec] = field(default_factory=dict)
    bindings: list[BindingSpec] = field(default_factory=list)
    last_seq: int = 0
    id_counter: int = 0
    epoch: int = 0
    counters: dict[str, int] = field(default_factory=empty_counters)

    def clone(self) -> EngineState:
        return load_state(dump_state(self))

    def queue(self, name: str) -> QueueRuntime:
        found = self.queues.get(name)
        if found is None:
            raise QueueNotFound(name)
        return found


def dump_state(state: EngineState) -> dict:
    """Serialize state to JSON-compatible data. Payload bytes are not included."""
    return {
        "schema": SCHEMA_VERSION,
        "last_seq": state.last_seq,
        "id_counter": state.id_counter,
        "epoch": state.epoch,
        "counters": dict(state.counters),
        "exchanges": [spec.to_dict() for spec in state.exchanges.values()],
        "bindings": [spec.to_dict() for spec in state.bindings],
        "queues": [_dump_queue(queue) for queue in state.queues.values()],
    }


def load_state(data: object) -> EngineState:
    """Rebuild state from a snapshot produced by `dump_state`."""
    if not isinstance(data, dict):
        raise CorruptData("snapshot must be an object")
    expected = {
        "schema",
        "last_seq",
        "id_counter",
        "epoch",
        "counters",
        "exchanges",
        "bindings",
        "queues",
    }
    if set(data) != expected:
        raise CorruptData("snapshot fields do not match this version")
    if data["schema"] != SCHEMA_VERSION:
        raise CorruptData("snapshot schema is not supported")
    last_seq = data["last_seq"]
    id_counter = data["id_counter"]
    epoch = data["epoch"]
    if isinstance(last_seq, bool) or not isinstance(last_seq, int) or last_seq < 0:
        raise CorruptData("snapshot sequence is invalid")
    if isinstance(id_counter, bool) or not isinstance(id_counter, int) or id_counter < 0:
        raise CorruptData("snapshot id counter is invalid")
    if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
        raise CorruptData("snapshot epoch is invalid")
    if not isinstance(data["exchanges"], list) or not isinstance(data["bindings"], list):
        raise CorruptData("snapshot collections are invalid")
    if not isinstance(data["queues"], list):
        raise CorruptData("snapshot queues are invalid")
    state = EngineState(
        last_seq=last_seq,
        id_counter=id_counter,
        epoch=epoch,
        counters=_copy_counters(data["counters"]),
    )
    for raw in data["exchanges"]:
        spec = ExchangeSpec.from_dict(raw)
        if spec.name in state.exchanges:
            raise CorruptData("duplicate exchange in snapshot")
        state.exchanges[spec.name] = spec
    for raw in data["bindings"]:
        state.bindings.append(BindingSpec.from_dict(raw))
    for raw in data["queues"]:
        queue = _load_queue(raw)
        if queue.spec.name in state.queues:
            raise CorruptData("duplicate queue in snapshot")
        state.queues[queue.spec.name] = queue
    return state


def logical_view(state: EngineState) -> dict:
    """Comparable view of messages and cursors without segment coordinates."""
    queues: dict[str, object] = {}
    for name in sorted(state.queues):
        queue = state.queues[name]
        messages = []
        for offset in sorted(queue.messages):
            msg = queue.messages[offset]
            messages.append(
                {
                    "offset": msg.offset,
                    "message_id": msg.message_id,
                    "headers": dict(sorted(msg.headers.items())),
                    "priority": msg.priority,
                    "routing_key": msg.routing_key,
                    "content_type": msg.content_type,
                    "content_encoding": msg.content_encoding,
                    "created_at_ms": msg.created_at_ms,
                    "ready_at_ms": msg.ready_at_ms,
                    "expire_at_ms": msg.expire_at_ms,
                    "attempt": msg.attempt,
                    "correlation_id": msg.correlation_id,
                    "reply_to": msg.reply_to,
                    "origin_queue": msg.origin_queue,
                    "length": msg.pointer.length,
                    "crc": msg.pointer.crc,
                }
            )
        groups = {}
        for gname in sorted(queue.groups):
            group = queue.groups[gname]
            groups[gname] = {
                "skip_before": group.skip_before,
                "acked": sorted(group.acked),
                "holds": sorted(group.holds.items()),
                "attempts": sorted(group.attempts.items()),
                "inflight": _logical_inflight(group.inflight),
                "spec": group.spec.to_dict(),
            }
        queues[name] = {
            "spec": queue.spec.to_dict(),
            "next_offset": queue.next_offset,
            "messages": messages,
            "inflight": _logical_inflight(queue.inflight),
            "groups": groups,
            "counters": dict(queue.counters),
        }
    return {
        "last_seq": state.last_seq,
        "id_counter": state.id_counter,
        "epoch": state.epoch,
        "counters": dict(state.counters),
        "exchanges": [state.exchanges[name].to_dict() for name in sorted(state.exchanges)],
        "bindings": [item.to_dict() for item in state.bindings],
        "queues": queues,
    }


def referenced_segments(state: EngineState) -> tuple[set[tuple[str, int]], set[tuple[str, int]], set[str]]:
    """Return referenced segments, active segments, and queue names."""
    refs: set[tuple[str, int]] = set()
    actives: set[tuple[str, int]] = set()
    for name, queue in state.queues.items():
        actives.add((name, queue.active_segment_id))
        for message in queue.messages.values():
            refs.add((message.pointer.queue, message.pointer.segment))
    return refs, actives, set(state.queues)


def _logical_inflight(inflight: dict[str, Inflight]) -> list[dict[str, object]]:
    rows = []
    for tag in sorted(inflight):
        item = inflight[tag]
        rows.append(
            {
                "delivery_tag": item.delivery_tag,
                "offset": item.offset,
                "group": item.group,
                "consumer_id": item.consumer_id,
                "visible_until_ms": item.visible_until_ms,
                "attempt": item.attempt,
            }
        )
    return rows


def _dump_queue(queue: QueueRuntime) -> dict:
    return {
        "spec": queue.spec.to_dict(),
        "next_offset": queue.next_offset,
        "active_segment_id": queue.active_segment_id,
        "next_segment_id": queue.next_segment_id,
        "counters": dict(queue.counters),
        "messages": [_dump_message(queue.messages[offset]) for offset in sorted(queue.messages)],
        "inflight": [_dump_inflight(queue.inflight[tag]) for tag in sorted(queue.inflight)],
        "groups": [_dump_group(queue.groups[name]) for name in sorted(queue.groups)],
    }


def _dump_message(message: StoredMessage) -> dict:
    return {
        "offset": message.offset,
        "message_id": message.message_id,
        "queue": message.queue,
        "pointer": message.pointer.to_dict(),
        "headers": dict(sorted(message.headers.items())),
        "priority": message.priority,
        "routing_key": message.routing_key,
        "content_type": message.content_type,
        "content_encoding": message.content_encoding,
        "created_at_ms": message.created_at_ms,
        "ready_at_ms": message.ready_at_ms,
        "expire_at_ms": message.expire_at_ms,
        "attempt": message.attempt,
        "correlation_id": message.correlation_id,
        "reply_to": message.reply_to,
        "origin_queue": message.origin_queue,
    }


def _dump_inflight(item: Inflight) -> dict:
    return {
        "delivery_tag": item.delivery_tag,
        "offset": item.offset,
        "group": item.group,
        "consumer_id": item.consumer_id,
        "visible_until_ms": item.visible_until_ms,
        "attempt": item.attempt,
    }


def _dump_group(group: GroupRuntime) -> dict:
    return {
        "spec": group.spec.to_dict(),
        "skip_before": group.skip_before,
        "acked": sorted(group.acked),
        "holds": [{"offset": offset, "ready_at_ms": ready} for offset, ready in sorted(group.holds.items())],
        "attempts": [{"offset": offset, "attempt": attempt} for offset, attempt in sorted(group.attempts.items())],
        "inflight": [_dump_inflight(group.inflight[tag]) for tag in sorted(group.inflight)],
    }


def _load_queue(raw: object) -> QueueRuntime:
    if not isinstance(raw, dict):
        raise CorruptData("queue snapshot must be an object")
    expected = {
        "spec",
        "next_offset",
        "active_segment_id",
        "next_segment_id",
        "counters",
        "messages",
        "inflight",
        "groups",
    }
    if set(raw) != expected:
        raise CorruptData("queue snapshot fields are invalid")
    spec = QueueSpec.from_dict(raw["spec"])
    next_offset = raw["next_offset"]
    active = raw["active_segment_id"]
    nxt = raw["next_segment_id"]
    for value in (next_offset, active, nxt):
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise CorruptData("queue cursor is invalid")
    if nxt <= active:
        raise CorruptData("segment cursor is invalid")
    queue = QueueRuntime(
        spec=spec,
        next_offset=next_offset,
        active_segment_id=active,
        next_segment_id=nxt,
        counters=_copy_counters(raw["counters"]),
    )
    if not isinstance(raw["messages"], list) or not isinstance(raw["inflight"], list):
        raise CorruptData("queue collections are invalid")
    if not isinstance(raw["groups"], list):
        raise CorruptData("queue groups are invalid")
    for item in raw["messages"]:
        message = _load_message(item, spec.name)
        if message.offset in queue.messages:
            raise CorruptData("duplicate message offset")
        queue.messages[message.offset] = message
    for item in raw["inflight"]:
        inflight = _load_inflight(item)
        if inflight.delivery_tag in queue.inflight:
            raise CorruptData("duplicate delivery tag")
        queue.inflight[inflight.delivery_tag] = inflight
    for item in raw["groups"]:
        group = _load_group(item, spec.name)
        if group.spec.name in queue.groups:
            raise CorruptData("duplicate group")
        queue.groups[group.spec.name] = group
    return queue


def _load_message(raw: object, queue_name: str) -> StoredMessage:
    if not isinstance(raw, dict):
        raise CorruptData("message snapshot must be an object")
    expected = {
        "offset",
        "message_id",
        "queue",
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
    }
    if set(raw) != expected:
        raise CorruptData("message snapshot fields are invalid")
    if raw["queue"] != queue_name:
        raise CorruptData("message queue does not match its parent")
    headers = raw["headers"]
    if not isinstance(headers, dict) or not all(
        isinstance(key, str) and isinstance(value, str) for key, value in headers.items()
    ):
        raise CorruptData("message headers are invalid")
    expire = raw["expire_at_ms"]
    if expire is not None and (isinstance(expire, bool) or not isinstance(expire, int)):
        raise CorruptData("message expiry is invalid")
    for key in ("offset", "priority", "created_at_ms", "ready_at_ms", "attempt"):
        if isinstance(raw[key], bool) or not isinstance(raw[key], int):
            raise CorruptData("message field is invalid")
    for key in (
        "message_id",
        "routing_key",
        "content_type",
        "content_encoding",
        "correlation_id",
        "reply_to",
        "origin_queue",
    ):
        if not isinstance(raw[key], str):
            raise CorruptData("message field is invalid")
    return StoredMessage(
        offset=raw["offset"],
        message_id=raw["message_id"],
        queue=queue_name,
        pointer=Pointer.from_dict(raw["pointer"]),
        headers=dict(headers),
        priority=raw["priority"],
        routing_key=raw["routing_key"],
        content_type=raw["content_type"],
        content_encoding=raw["content_encoding"],
        created_at_ms=raw["created_at_ms"],
        ready_at_ms=raw["ready_at_ms"],
        expire_at_ms=expire,
        attempt=raw["attempt"],
        correlation_id=raw["correlation_id"],
        reply_to=raw["reply_to"],
        origin_queue=raw["origin_queue"],
    )


def _load_inflight(raw: object) -> Inflight:
    if not isinstance(raw, dict):
        raise CorruptData("inflight snapshot must be an object")
    expected = {
        "delivery_tag",
        "offset",
        "group",
        "consumer_id",
        "visible_until_ms",
        "attempt",
    }
    if set(raw) != expected:
        raise CorruptData("inflight snapshot fields are invalid")
    for key in ("offset", "visible_until_ms", "attempt"):
        if isinstance(raw[key], bool) or not isinstance(raw[key], int):
            raise CorruptData("inflight field is invalid")
    for key in ("delivery_tag", "group", "consumer_id"):
        if not isinstance(raw[key], str):
            raise CorruptData("inflight field is invalid")
    return Inflight(
        delivery_tag=raw["delivery_tag"],
        offset=raw["offset"],
        group=raw["group"],
        consumer_id=raw["consumer_id"],
        visible_until_ms=raw["visible_until_ms"],
        attempt=raw["attempt"],
    )


def _load_group(raw: object, queue_name: str) -> GroupRuntime:
    if not isinstance(raw, dict):
        raise CorruptData("group snapshot must be an object")
    if set(raw) != {"spec", "skip_before", "acked", "holds", "attempts", "inflight"}:
        raise CorruptData("group snapshot fields are invalid")
    spec = GroupSpec.from_dict(raw["spec"])
    if spec.queue != queue_name:
        raise CorruptData("group queue does not match its parent")
    skip = raw["skip_before"]
    if isinstance(skip, bool) or not isinstance(skip, int) or skip < 1:
        raise CorruptData("group cursor is invalid")
    if not isinstance(raw["acked"], list) or not isinstance(raw["inflight"], list):
        raise CorruptData("group collections are invalid")
    acked: set[int] = set()
    for offset in raw["acked"]:
        if isinstance(offset, bool) or not isinstance(offset, int):
            raise CorruptData("acked offset is invalid")
        acked.add(offset)
    group = GroupRuntime(
        spec=spec,
        acked=acked,
        skip_before=skip,
        holds=_load_offset_map(raw["holds"], "ready_at_ms"),
        attempts=_load_offset_map(raw["attempts"], "attempt"),
    )
    for item in raw["inflight"]:
        inflight = _load_inflight(item)
        group.inflight[inflight.delivery_tag] = inflight
    return group


def _load_offset_map(raw: object, value_key: str) -> dict[int, int]:
    if not isinstance(raw, list):
        raise CorruptData("group map is invalid")
    loaded: dict[int, int] = {}
    for item in raw:
        if not isinstance(item, dict) or set(item) != {"offset", value_key}:
            raise CorruptData("group map entry is invalid")
        offset = item["offset"]
        value = item[value_key]
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 1:
            raise CorruptData("group map offset is invalid")
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise CorruptData("group map value is invalid")
        if offset in loaded:
            raise CorruptData("duplicate group map offset")
        loaded[offset] = value
    return loaded
