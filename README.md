# Queue client

A Python queue client with two backends that share one set of queue rules:

- **File backend.** Messages, claims, and configuration are stored in a directory. A checksummed journal records changes, segment files hold payloads, and a snapshot shortens restart.
- **Memory backend.** The same rules run against process memory. Tests and local tools use it when they do not need a directory.

No third-party packages are required. Run the commands below from the repository root with Python 3.10 or newer.

## What you can do

- Declare queues, exchanges, bindings, and consumer groups.
- Publish one message or a batch. A batch is stored in a single journal record.
- Route through `direct`, `topic`, `fanout`, and `headers` exchanges. Topic patterns use `.` between words, `*` for one word, and `#` for zero or more words.
- Consume with competing workers or with broadcast groups that each receive a copy.
- Acknowledge, reject, or extend the visibility deadline of a delivery.
- Delay a message, expire it with a TTL, order it by priority (0 through 9), and limit queue length.
- Retry with a capped delay and, after the delivery limit, copy the message to a dead-letter queue.
- Drop aged messages with a retention window.
- Purge, replay, compact, and checkpoint a queue.
- Check integrity with `audit`. A deep audit rereads every live payload and its checksum.
- Describe the layout in a restricted Python script. The script can call the configuration functions, use arithmetic, and assign names. Imports, attribute access, loops, and other general Python syntax are rejected.

Logs and health output record queue names, sizes, and counters. They do not include payloads.

## Run the tests

```bash
python3 -m unittest discover -s tests -v
```

Example scripts:

```bash
python3 examples/memory_roundtrip.py
python3 examples/demo.py
```

`examples/demo.py` writes a temporary directory unless you pass `--data`.

## Configuration script

`examples/queues.qpy`:

```python
queue("jobs.dlq", durable=True, max_length=1000)
queue(
    "jobs",
    dead_letter="jobs.dlq",
    max_deliveries=5,
    retry_delay_ms=seconds(5),
    retry_multiplier=2,
    retry_max_delay_ms=minutes(2),
    max_length=10000,
    message_ttl_ms=hours(24),
)
group(
    "workers",
    queue="jobs",
    prefetch=16,
    visibility_timeout_ms=seconds(30),
    max_inflight=32,
)
producer("app", queue="jobs", content_type="application/json")
```

`seconds`, `minutes`, `hours`, `days`, `kb`, `mb`, and `gb` return integers. Time helpers return milliseconds. A dead-letter target must be another queue, and cycles are rejected.

Settings accepted by a script:

| Setting | Meaning |
| --- | --- |
| `fsync` | Flush the journal and segments on each write when using the file backend. |
| `snapshot_every` | Write a snapshot and truncate the journal after this many committed batches. |
| `lock_timeout_s` | How long a caller waits for the storage lock. |

Pass `snapshot_every=...` to `open_file` or `open_memory` when that call should win over the script.

## Python

```python
from queueclient import QueueClient

with QueueClient.open_memory() as client:
    client.declare_queue("jobs")
    client.declare_group("workers", "jobs", visibility_timeout_ms=1000, prefetch=8)
    client.publish({"n": 1}, queue="jobs")
    delivery = client.poll("jobs", "workers")[0]
    assert delivery.json() == {"n": 1}
    client.ack(delivery)
```

Open a directory with a script:

```python
from queueclient import QueueClient

with QueueClient.open_file("./data", dsl_path="examples/queues.qpy") as client:
    client.publish({"job": "ping", "n": 1})
    for delivery in client.consumer("jobs", "workers", max_empty=1):
        client.ack(delivery)
```

`publish` accepts bytes, text, or a JSON-compatible value. `compression="zlib"` stores the bytes compressed; `payload()`, `text()`, and `json()` return the original value.

```python
with client.transaction() as tx:
    tx.publish({"n": 1}, queue="jobs")
    tx.publish({"n": 2}, queue="jobs")
```

Leaving the block commits the batch. An exception rolls it back, and nothing from that batch is stored.

`delivery` objects from `poll` stay invisible to other consumers until `ack`, `nack`, or the visibility deadline. `nack(delivery, requeue=False)` drops the message or dead-letters it, following `nack_without_requeue`. A competing queue gives each message to one worker. A broadcast queue (`delivery="broadcast"`) gives each consumer group its own copy; a group created with `start="latest"` skips messages already in the queue.

`ManualClock` advances only when tests call `advance` or when client code sleeps. Pass `clock=ManualClock(...)` to either open method.

## Command line

Global options come before the subcommand.

```bash
python3 -m queueclient --help
python3 -m queueclient --data ./data --dsl examples/queues.qpy declare
python3 -m queueclient --data ./data publish --queue jobs --json-body --body '{"job":"ping","n":1}'
python3 -m queueclient --data ./data poll --queue jobs --group workers --ack
python3 -m queueclient --data ./data stats
python3 -m queueclient --data ./data health
python3 -m queueclient --data ./data audit --deep
python3 -m queueclient --data ./data compact
```

Other subcommands: `peek`, `ack`, `nack`, `list`, `purge`, `checkpoint`, `replay`, and `delete-queue`. `poll` prints one JSON object per delivery. `stats` and `health` print text unless you add `--json`.

## File layout

```text
data/
  engine.lock
  journal.log
  snapshot.json
  segments/<queue>/00000001.seg
```

Each journal line is one batch: a sequence number, the events, and a CRC-32. A trailing partial line is dropped the next time the directory is opened. A complete line with a bad checksum stops startup. Segment records are length-prefixed and checksummed. `compact` copies live payloads into new segments and deletes files that the snapshot no longer references.

`close` writes a snapshot and truncates the journal. Queues marked `durable=False` keep their declaration across restarts and discard any messages that were still stored.

## Queue arguments

| Argument | Role |
| --- | --- |
| `delivery` | `competing` (default) or `broadcast`. |
| `durable` | `False` drops stored messages on the next open. |
| `max_length`, `max_bytes` | `0` means no limit. `overflow` is `reject` or `drop_head`. |
| `max_message_bytes` | Largest accepted payload. The default is 1 MiB. |
| `message_ttl_ms` | `0` means messages do not expire. A publish can pass its own `ttl_ms`. |
| `retention_ms` | Drop messages older than this age. `0` disables the window. |
| `dead_letter` | Queue that receives messages after `max_deliveries` or a final reject. |
| `max_deliveries` | Claims allowed before a dead-letter or drop. |
| `retry_delay_ms`, `retry_multiplier`, `retry_max_delay_ms` | Delay before the next claim after a timeout or requeue. |
| `segment_max_bytes` | Roll the payload file after this size. |

Consumer groups take `prefetch`, `visibility_timeout_ms`, `max_inflight`, and `start` (`earliest` or `latest`).
