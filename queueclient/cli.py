"""Command line for declaring queues and moving messages."""

from __future__ import annotations

import argparse
import base64
import json
import sys
from pathlib import Path
from typing import Sequence

from queueclient.errors import QueueClientError
from queueclient.formatting import format_health, format_stats
from queueclient.client import QueueClient


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        return int(args.func(args))
    except QueueClientError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="queueclient", description="File-backed queue client")
    parser.add_argument("--data", required=True, help="directory used for journal, snapshot, and segments")
    parser.add_argument("--dsl", help="configuration script to apply before the command")
    sub = parser.add_subparsers(dest="command", required=True)

    declare = sub.add_parser("declare", help="apply a configuration script")
    declare.set_defaults(func=_declare)

    publish = sub.add_parser("publish", help="append one message")
    publish.add_argument("--queue", default="")
    publish.add_argument("--exchange", default="")
    publish.add_argument("--routing-key", default="")
    publish.add_argument("--body", default="")
    publish.add_argument("--body-file")
    publish.add_argument("--json-body", action="store_true")
    publish.add_argument("--header", action="append", default=[])
    publish.add_argument("--priority", type=int, default=0)
    publish.add_argument("--delay-ms", type=int, default=0)
    publish.set_defaults(func=_publish)

    poll = sub.add_parser("poll", help="claim messages and print them as JSON lines")
    poll.add_argument("--queue", required=True)
    poll.add_argument("--group", required=True)
    poll.add_argument("--limit", type=int, default=1)
    poll.add_argument("--visibility-ms", type=int)
    poll.add_argument("--consumer", default="cli")
    settle = poll.add_mutually_exclusive_group()
    settle.add_argument("--ack", action="store_true")
    settle.add_argument("--nack", action="store_true")
    poll.add_argument("--fail-empty", action="store_true")
    poll.set_defaults(func=_poll)

    ack = sub.add_parser("ack", help="acknowledge one delivery")
    ack.add_argument("--queue", required=True)
    ack.add_argument("--group", required=True)
    ack.add_argument("--delivery-tag", required=True)
    ack.set_defaults(func=_ack)

    nack = sub.add_parser("nack", help="reject one delivery")
    nack.add_argument("--queue", required=True)
    nack.add_argument("--group", required=True)
    nack.add_argument("--delivery-tag", required=True)
    nack.add_argument("--requeue", action=argparse.BooleanOptionalAction, default=True)
    nack.set_defaults(func=_nack)

    peek = sub.add_parser("peek", help="read ready messages without claiming them")
    peek.add_argument("--queue", required=True)
    peek.add_argument("--limit", type=int, default=10)
    peek.add_argument("--include-delayed", action="store_true")
    peek.set_defaults(func=_peek)

    stats = sub.add_parser("stats", help="show queue counters")
    stats.add_argument("--queue")
    stats.add_argument("--json", action="store_true")
    stats.set_defaults(func=_stats)

    listing = sub.add_parser("list", help="list queues, exchanges, and bindings")
    listing.add_argument("--json", action="store_true")
    listing.set_defaults(func=_list)

    purge = sub.add_parser("purge", help="delete every message in a queue")
    purge.add_argument("--queue", required=True)
    purge.set_defaults(func=_purge)

    health = sub.add_parser("health", help="report whether the data directory is consistent")
    health.add_argument("--json", action="store_true")
    health.set_defaults(func=_health)

    audit = sub.add_parser("audit", help="check in-memory state and, with --deep, payload checksums")
    audit.add_argument("--deep", action="store_true")
    audit.set_defaults(func=_audit)

    compact = sub.add_parser("compact", help="rewrite live payloads and drop unused segment files")
    compact.set_defaults(func=lambda args: _simple(args, "compact"))

    checkpoint = sub.add_parser("checkpoint", help="write a snapshot and truncate the journal")
    checkpoint.set_defaults(func=lambda args: _simple(args, "checkpoint"))

    replay = sub.add_parser("replay", help="move ready messages from one competing queue to another")
    replay.add_argument("--source", required=True)
    replay.add_argument("--target", required=True)
    replay.add_argument("--limit", type=int, default=100)
    replay.set_defaults(func=_replay)

    delete_queue = sub.add_parser("delete-queue", help="delete a queue")
    delete_queue.add_argument("--queue", required=True)
    delete_queue.add_argument("--if-empty", action="store_true")
    delete_queue.add_argument("--if-unused", action="store_true")
    delete_queue.set_defaults(func=_delete_queue)
    return parser


def _client(args: argparse.Namespace) -> QueueClient:
    kwargs = {}
    if args.dsl:
        kwargs["dsl_path"] = args.dsl
    return QueueClient.open_file(args.data, **kwargs)


def _declare(args: argparse.Namespace) -> int:
    if not args.dsl:
        raise QueueClientError("declare requires --dsl")
    with _client(args):
        return 0


def _publish(args: argparse.Namespace) -> int:
    body = _body(args)
    headers = _headers(args.header)
    with _client(args) as client:
        kwargs = {
            "headers": headers,
            "priority": args.priority,
            "delay_ms": args.delay_ms,
            "routing_key": args.routing_key,
        }
        if args.queue:
            kwargs["queue"] = args.queue
        if args.exchange:
            kwargs["exchange"] = args.exchange
        results = client.publish(body, **kwargs)
    for result in results:
        print(json.dumps({
            "message_id": result.message_id,
            "queue": result.queue,
            "offset": result.offset,
            "seq": result.seq,
        }))
    return 0


def _poll(args: argparse.Namespace) -> int:
    with _client(args) as client:
        deliveries = client.poll(
            args.queue,
            args.group,
            limit=args.limit,
            visibility_timeout_ms=args.visibility_ms,
            consumer_id=args.consumer,
        )
        if not deliveries and args.fail_empty:
            return 4
        for delivery in deliveries:
            print(json.dumps(_delivery_json(delivery)))
            if args.ack:
                client.ack(delivery)
            elif args.nack:
                client.nack(delivery, requeue=True)
    return 0


def _ack(args: argparse.Namespace) -> int:
    with _client(args) as client:
        client.ack(args.delivery_tag, queue=args.queue, group=args.group)
    return 0


def _nack(args: argparse.Namespace) -> int:
    with _client(args) as client:
        client.nack(args.delivery_tag, queue=args.queue, group=args.group, requeue=args.requeue)
    return 0


def _peek(args: argparse.Namespace) -> int:
    with _client(args) as client:
        for message in client.peek(args.queue, limit=args.limit, include_delayed=args.include_delayed):
            print(json.dumps({
                "message_id": message.message_id,
                "queue": message.queue,
                "offset": message.offset,
                "priority": message.priority,
                "delayed": message.delayed,
                "attempt": message.attempt,
                "body_text": _text_or_none(message.payload()),
                "body_b64": base64.b64encode(message.payload()).decode("ascii"),
            }))
    return 0


def _stats(args: argparse.Namespace) -> int:
    with _client(args) as client:
        payload = client.stats(args.queue)
    if args.json:
        print(json.dumps(payload, sort_keys=True))
    else:
        print(format_stats(payload))
    return 0


def _list(args: argparse.Namespace) -> int:
    with _client(args) as client:
        payload = {
            "queues": client.list_queues(),
            "exchanges": client.list_exchanges(),
            "bindings": client.list_bindings(),
        }
    if args.json:
        print(json.dumps(payload, sort_keys=True))
    else:
        print("queues " + (" ".join(payload["queues"]) or "none"))
        print("exchanges " + (" ".join(payload["exchanges"]) or "none"))
        if payload["bindings"]:
            for binding in payload["bindings"]:
                print(
                    f"bind {binding['exchange']} {binding['queue']} key={binding['routing_key']}"
                )
        else:
            print("bindings none")
    return 0


def _purge(args: argparse.Namespace) -> int:
    with _client(args) as client:
        count = client.purge(args.queue)
    print(json.dumps({"purged": count}))
    return 0


def _health(args: argparse.Namespace) -> int:
    with _client(args) as client:
        payload = client.health()
    if args.json:
        print(json.dumps(payload, sort_keys=True))
    else:
        print(format_health(payload))
    return 0 if payload.get("ok") else 1


def _audit(args: argparse.Namespace) -> int:
    with _client(args) as client:
        client.audit(deep=args.deep)
    print("ok")
    return 0


def _simple(args: argparse.Namespace, name: str) -> int:
    with _client(args) as client:
        getattr(client, name)()
    print("ok")
    return 0


def _replay(args: argparse.Namespace) -> int:
    with _client(args) as client:
        moved = client.replay(args.source, args.target, limit=args.limit)
    print(json.dumps({"moved": moved}))
    return 0


def _delete_queue(args: argparse.Namespace) -> int:
    with _client(args) as client:
        client.delete_queue(args.queue, if_empty=args.if_empty, if_unused=args.if_unused)
    print("ok")
    return 0


def _body(args: argparse.Namespace) -> object:
    if args.body_file:
        try:
            raw = Path(args.body_file).read_bytes()
        except OSError:
            raise QueueClientError("cannot read body file") from None
        return raw
    if args.json_body:
        try:
            return json.loads(args.body)
        except json.JSONDecodeError:
            raise QueueClientError("body is not json") from None
    return args.body


def _headers(items: list[str]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for item in items:
        if "=" not in item:
            raise QueueClientError("header must be name=value")
        name, value = item.split("=", 1)
        headers[name] = value
    return headers


def _delivery_json(delivery) -> dict[str, object]:
    payload = delivery.payload()
    return {
        "delivery_tag": delivery.delivery_tag,
        "message_id": delivery.message_id,
        "queue": delivery.queue,
        "group": delivery.group,
        "offset": delivery.offset,
        "attempt": delivery.attempt,
        "redelivered": delivery.redelivered,
        "routing_key": delivery.routing_key,
        "content_type": delivery.content_type,
        "priority": delivery.priority,
        "headers": delivery.headers,
        "body_text": _text_or_none(payload),
        "body_b64": base64.b64encode(payload).decode("ascii"),
    }


def _text_or_none(payload: bytes) -> str | None:
    try:
        return payload.decode("utf-8")
    except UnicodeDecodeError:
        return None
