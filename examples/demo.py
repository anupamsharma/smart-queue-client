"""Publish three jobs and acknowledge them with the file backend."""

from __future__ import annotations

import argparse
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from queueclient import QueueClient


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish and acknowledge sample jobs")
    parser.add_argument("--data", help="directory for the queue files")
    args = parser.parse_args()
    dsl = Path(__file__).with_name("queues.qpy").read_text(encoding="utf-8")
    if args.data:
        _run(Path(args.data), dsl)
    else:
        with tempfile.TemporaryDirectory(prefix="queue-demo-") as directory:
            _run(Path(directory), dsl)
    return 0


def _run(directory: Path, dsl: str) -> None:
    with QueueClient.open_file(directory, dsl=dsl) as client:
        for number in (1, 2, 3):
            client.publish({"job": "ping", "n": number})
        seen = []
        while True:
            deliveries = client.poll("jobs", "workers", limit=10, consumer_id="demo")
            if not deliveries:
                break
            for delivery in deliveries:
                seen.append(delivery.json()["n"])
                client.ack(delivery)
        stats = client.stats("jobs")
        print(f"acked {len(seen)} jobs")
        print(f"enqueued {stats['counters']['enqueued']}")
        print(f"remaining {stats['messages']}")
        if seen != [1, 2, 3] or stats["messages"] != 0:
            raise SystemExit(1)


if __name__ == "__main__":
    raise SystemExit(main())
