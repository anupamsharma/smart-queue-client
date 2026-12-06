"""Round trip through the in-memory backend."""

from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from queueclient import QueueClient


def main() -> int:
    with QueueClient.open_memory() as client:
        client.declare_queue("jobs")
        client.declare_group("workers", "jobs", visibility_timeout_ms=1000, prefetch=8)
        client.publish({"n": 1}, queue="jobs")
        delivery = client.poll("jobs", "workers")[0]
        if delivery.json() != {"n": 1}:
            return 1
        client.ack(delivery)
        if client.poll("jobs", "workers"):
            return 1
    print("ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
