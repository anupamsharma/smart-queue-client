"""Text tables for the command line."""

from __future__ import annotations

from typing import Any


def format_stats(stats: dict[str, Any]) -> str:
    """Render engine stats as aligned text."""
    if "queues" not in stats:
        return _format_queue(stats)
    lines = [
        f"last_seq {stats['last_seq']}",
        f"id_counter {stats['id_counter']}",
        f"journal_batches {stats['journal_batches']}",
        "counters " + _pairs(stats["counters"]),
    ]
    queues = stats["queues"]
    if not queues:
        lines.append("queues none")
        return "\n".join(lines)
    lines.append("queues")
    for name in sorted(queues):
        lines.append(_format_queue(queues[name], indent="  "))
    return "\n".join(lines)


def format_health(health: dict[str, Any]) -> str:
    parts = [f"ok {str(health.get('ok', False)).lower()}"]
    if health.get("error"):
        parts.append(f"error {health['error']}")
    for key in ("queues", "exchanges", "last_seq", "journal_batches"):
        if key in health:
            parts.append(f"{key} {health[key]}")
    return "\n".join(parts)


def _format_queue(stats: dict[str, Any], indent: str = "") -> str:
    lines = [
        f"{indent}{stats['name']} delivery={stats['delivery']} durable={str(stats['durable']).lower()}",
        (
            f"{indent}  messages={stats['messages']} ready={stats['ready']} "
            f"delayed={stats['delayed']} inflight={stats['inflight']} "
            f"expired_pending={stats['expired_pending']}"
        ),
        f"{indent}  counters {_pairs(stats['counters'])}",
    ]
    return "\n".join(lines)


def _pairs(counters: dict[str, int]) -> str:
    return " ".join(f"{key}={value}" for key, value in counters.items() if value)
