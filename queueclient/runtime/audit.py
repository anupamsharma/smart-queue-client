"""Integrity checks over an engine image."""

from __future__ import annotations

from queueclient.program import find_dead_letter_issues
from queueclient.runtime.state import EngineState, QueueRuntime


def audit_state(state: EngineState, now_ms: int) -> list[str]:
    """Return human-readable problems. An empty list means the image is consistent."""
    problems: list[str] = []
    if state.last_seq < 0 or state.id_counter < 0:
        problems.append("negative sequence or id counter")
    for key, value in state.counters.items():
        if value < 0:
            problems.append(f"negative global counter {key}")
    graph = {name: queue.spec.dead_letter for name, queue in state.queues.items()}
    try:
        find_dead_letter_issues(graph, require_targets=True, known=set(state.queues))
    except Exception as exc:
        problems.append(str(exc))
    binding_ids = [item.identity() for item in state.bindings]
    if len(binding_ids) != len(set(binding_ids)):
        problems.append("duplicate binding")
    for binding in state.bindings:
        if binding.exchange not in state.exchanges:
            problems.append("binding exchange is missing")
        if binding.queue not in state.queues:
            problems.append("binding queue is missing")
    for name, queue in state.queues.items():
        problems.extend(_audit_queue(name, queue, now_ms))
    return problems


def _audit_queue(name: str, queue: QueueRuntime, now_ms: int) -> list[str]:
    del now_ms
    problems: list[str] = []
    if queue.spec.name != name:
        problems.append("queue name mismatch")
    if queue.next_offset < 1:
        problems.append(f"{name} next offset is invalid")
    if queue.next_segment_id <= queue.active_segment_id:
        problems.append(f"{name} segment cursor is invalid")
    for key, value in queue.counters.items():
        if value < 0:
            problems.append(f"{name} counter {key} is negative")
    seen_offsets: set[int] = set()
    for offset, message in queue.messages.items():
        if offset != message.offset or offset in seen_offsets:
            problems.append(f"{name} offset mismatch")
        seen_offsets.add(offset)
        if offset >= queue.next_offset or offset < 1:
            problems.append(f"{name} message offset is outside the cursor")
        if message.queue != name or message.pointer.queue != name:
            problems.append(f"{name} message points at another queue")
        if message.attempt < 0 or message.priority < 0 or message.priority > 9:
            problems.append(f"{name} message fields are out of range")
        if message.pointer.length < 0:
            problems.append(f"{name} pointer length is invalid")
    inflight_offsets: list[int] = []
    if queue.spec.delivery == "competing":
        for tag, item in queue.inflight.items():
            inflight_offsets.append(item.offset)
            if item.delivery_tag != tag or item.offset not in queue.messages:
                problems.append(f"{name} in-flight record is dangling")
            if item.group not in queue.groups:
                problems.append(f"{name} in-flight group is missing")
    else:
        if queue.inflight:
            problems.append(f"{name} broadcast queue stores competing in-flight records")
    if len(inflight_offsets) != len(set(inflight_offsets)):
        problems.append(f"{name} offset is in flight more than once")
    for gname, group in queue.groups.items():
        if group.spec.name != gname or group.spec.queue != name:
            problems.append(f"{name} group identity mismatch")
        if group.skip_before < 1:
            problems.append(f"{name} group cursor is invalid")
        for offset in group.acked:
            if offset < 1:
                problems.append(f"{name} acked offset is invalid")
        for offset, ready in group.holds.items():
            if offset < 1 or ready < 0:
                problems.append(f"{name} hold is invalid")
        for offset, attempt in group.attempts.items():
            if offset < 1 or attempt < 0:
                problems.append(f"{name} attempt map is invalid")
        if queue.spec.delivery == "broadcast":
            local: list[int] = []
            for tag, item in group.inflight.items():
                local.append(item.offset)
                if item.delivery_tag != tag or item.group != gname:
                    problems.append(f"{name} broadcast in-flight identity mismatch")
                if item.offset not in queue.messages:
                    problems.append(f"{name} broadcast in-flight message is missing")
            if len(local) != len(set(local)):
                problems.append(f"{name} group has a duplicate in-flight offset")
    return problems
