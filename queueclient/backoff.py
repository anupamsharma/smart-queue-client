"""Integer retry delays used when a delivery is returned to a queue."""

from __future__ import annotations

from queueclient.specs import QueueSpec


def retry_delay_ms(attempt: int, spec: QueueSpec) -> int:
    """Delay before another delivery after `attempt` failed attempts.

    Attempt 1 uses `retry_delay_ms`. Each further attempt multiplies the delay
    by `retry_multiplier` and caps it at `retry_max_delay_ms`.
    """
    if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
        raise ValueError("attempt must be a positive integer")
    delay = spec.retry_delay_ms
    for _ in range(attempt - 1):
        if delay >= spec.retry_max_delay_ms:
            return spec.retry_max_delay_ms
        delay *= spec.retry_multiplier
    if delay > spec.retry_max_delay_ms:
        return spec.retry_max_delay_ms
    return delay
