"""Public client used by applications and the command line."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from queueclient.clock import Clock
from queueclient.dsl.loader import load, loads
from queueclient.engine import Engine
from queueclient.message import Delivery, PollRequest, PublishRequest, PublishResult
from queueclient.metrics import Metrics
from queueclient.middleware import MetricsMiddleware, Middleware, Pipeline, ValidationMiddleware
from queueclient.program import Program, merge_options
from queueclient.serialize import build_request
from queueclient.session import Consumer, Producer, TransactionScope
from queueclient.specs import BindingSpec, ExchangeSpec, GroupSpec, ProducerSpec, QueueSpec
from queueclient.storage.file import FileStorage
from queueclient.storage.memory import MemoryStorage


class QueueClient:
    """Encode payloads, run middleware, and talk to an engine."""

    def __init__(self, engine: Engine, program: Program, pipeline: Pipeline, metrics: Metrics) -> None:
        self.engine = engine
        self.program = program
        self.pipeline = pipeline
        self.metrics = metrics

    @classmethod
    def open_file(
        cls,
        path: str | Path,
        *,
        dsl: str | None = None,
        dsl_path: str | Path | None = None,
        clock: Clock | None = None,
        fsync: bool | None = None,
        snapshot_every: int | None = None,
        lock_timeout_s: float | None = None,
        middlewares: list[Middleware] | None = None,
    ) -> QueueClient:
        program = _load_program(dsl, dsl_path)
        options = merge_options(
            program,
            fsync=fsync,
            snapshot_every=snapshot_every,
            lock_timeout_s=lock_timeout_s,
        )
        engine = Engine(FileStorage(path, fsync=options.fsync), clock, options)
        return cls._start(engine, program, middlewares)

    @classmethod
    def open_memory(
        cls,
        *,
        dsl: str | None = None,
        dsl_path: str | Path | None = None,
        clock: Clock | None = None,
        fsync: bool | None = None,
        snapshot_every: int | None = None,
        lock_timeout_s: float | None = None,
        middlewares: list[Middleware] | None = None,
    ) -> QueueClient:
        program = _load_program(dsl, dsl_path)
        options = merge_options(
            program,
            fsync=fsync,
            snapshot_every=snapshot_every,
            lock_timeout_s=lock_timeout_s,
        )
        engine = Engine(MemoryStorage(), clock, options)
        return cls._start(engine, program, middlewares)

    @classmethod
    def _start(
        cls,
        engine: Engine,
        program: Program,
        middlewares: list[Middleware] | None,
    ) -> QueueClient:
        metrics = Metrics()
        hooks = list(middlewares) if middlewares is not None else [
            ValidationMiddleware(),
            MetricsMiddleware(metrics),
        ]
        engine.open()
        client = cls(engine, program, Pipeline(hooks), metrics)
        if program.queues or program.exchanges or program.bindings or program.groups:
            engine.apply_program(program)
        return client

    def close(self) -> None:
        self.engine.close()

    def __enter__(self) -> QueueClient:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def producer(self, name: str | None = None, **defaults: Any) -> Producer:
        spec = self.program.producer(name) if self.program.producers else None
        base = _producer_defaults(spec)
        base.update(defaults)
        return Producer(self, **base)

    def consumer(self, queue: str, group: str, **kwargs: Any) -> Consumer:
        return Consumer(self, queue, group, **kwargs)

    def transaction(self) -> TransactionScope:
        return TransactionScope(self)

    def prepare(self, body: object, **kwargs: Any) -> PublishRequest:
        fields = self._publish_fields(kwargs)
        return build_request(body, **fields)

    def publish(self, body: object, **kwargs: Any) -> list[PublishResult]:
        request = self.prepare(body, **kwargs)
        return self.pipeline.publish(request, lambda current: self.engine.publish_requests([current]))

    def commit_prepared(self, requests: list[PublishRequest]) -> list[PublishResult]:
        if not requests:
            return []

        def call(first: PublishRequest) -> list[PublishResult]:
            del first
            return self.engine.publish_requests(requests)

        return self.pipeline.publish(requests[0], call)

    def poll(
        self,
        queue: str,
        group: str,
        *,
        limit: int | None = None,
        visibility_timeout_ms: int | None = None,
        consumer_id: str = "consumer",
    ) -> list[Delivery]:
        request = PollRequest(
            queue=queue,
            group=group,
            limit=limit,
            visibility_timeout_ms=visibility_timeout_ms,
            consumer_id=consumer_id,
        )
        return self.pipeline.poll(request, lambda current: self.engine.poll(
            current.queue,
            current.group,
            limit=current.limit,
            visibility_timeout_ms=current.visibility_timeout_ms,
            consumer_id=current.consumer_id,
        ))

    def ack(self, delivery: Delivery | str, *, queue: str | None = None, group: str | None = None) -> None:
        target = _delivery_parts(delivery, queue, group)
        self.pipeline.ack(target, lambda current: self.engine.ack(current[0], current[1], current[2]))

    def nack(
        self,
        delivery: Delivery | str,
        *,
        queue: str | None = None,
        group: str | None = None,
        requeue: bool = True,
    ) -> None:
        target = _delivery_parts(delivery, queue, group)

        def call(current: tuple[str, str, str]) -> None:
            self.engine.nack(current[0], current[1], current[2], requeue=requeue)

        self.pipeline.nack(target, call)

    def extend(
        self,
        delivery: Delivery | str,
        visibility_timeout_ms: int,
        *,
        queue: str | None = None,
        group: str | None = None,
    ) -> None:
        queue_name, group_name, tag = _delivery_parts(delivery, queue, group)
        self.engine.extend(queue_name, group_name, tag, visibility_timeout_ms)

    def declare_queue(self, name: str | QueueSpec, **kwargs: Any) -> None:
        spec = name if isinstance(name, QueueSpec) else QueueSpec(name=name, **kwargs)
        self.engine.declare_queue(spec)

    def declare_exchange(self, name: str | ExchangeSpec, **kwargs: Any) -> None:
        spec = name if isinstance(name, ExchangeSpec) else ExchangeSpec(name=name, **kwargs)
        self.engine.declare_exchange(spec)

    def declare_group(self, name: str | GroupSpec, queue: str | None = None, **kwargs: Any) -> None:
        if isinstance(name, GroupSpec):
            spec = name
        else:
            if queue is None:
                raise TypeError("queue is required")
            spec = GroupSpec(name=name, queue=queue, **kwargs)
        self.engine.declare_group(spec)

    def bind(
        self,
        exchange: str,
        queue: str,
        routing_key: str = "",
        *,
        pattern: str | None = None,
        headers: dict | None = None,
        match: str = "all",
    ) -> None:
        key = routing_key if pattern is None else pattern
        self.engine.bind(
            BindingSpec(
                exchange=exchange,
                queue=queue,
                routing_key=key,
                match=match,
                arguments=() if headers is None else headers,
            )
        )

    def apply_dsl(self, source: str) -> None:
        program = loads(source)
        self.program = program
        self.engine.apply_program(program)

    def stats(self, queue: str | None = None) -> dict[str, Any]:
        return self.engine.stats(queue)

    def health(self) -> dict[str, Any]:
        return self.engine.health()

    def audit(self, *, deep: bool = False) -> None:
        self.engine.audit(deep=deep)

    def maintain(self, queue: str | None = None) -> int:
        return self.engine.maintain(queue)

    def peek(self, queue: str, **kwargs: Any) -> list:
        return self.engine.peek(queue, **kwargs)

    def purge(self, queue: str) -> int:
        return self.engine.purge(queue)

    def compact(self) -> None:
        self.engine.compact()

    def checkpoint(self) -> None:
        self.engine.checkpoint()

    def replay(self, source: str, target: str, *, limit: int = 100) -> int:
        return self.engine.replay(source, target, limit=limit)

    def list_queues(self) -> list[str]:
        return self.engine.list_queues()

    def list_exchanges(self) -> list[str]:
        return self.engine.list_exchanges()

    def list_bindings(self, exchange: str | None = None) -> list[dict[str, object]]:
        return self.engine.list_bindings(exchange)

    def delete_queue(self, name: str, **kwargs: Any) -> None:
        self.engine.delete_queue(name, **kwargs)

    def delete_exchange(self, name: str, **kwargs: Any) -> None:
        self.engine.delete_exchange(name, **kwargs)

    def delete_group(self, queue: str, group: str) -> None:
        self.engine.delete_group(queue, group)

    def _publish_fields(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        spec = self.program.producer(kwargs.pop("producer", None)) if self.program.producers else None
        defaults = _producer_defaults(spec)
        queue = kwargs.pop("queue", None)
        exchange = kwargs.pop("exchange", None)
        if queue is None and exchange is None:
            queue = defaults.get("queue") or None
            exchange = defaults.get("exchange") or None
        fields = {
            "queue": queue or "",
            "exchange": exchange or "",
            "headers": kwargs.pop("headers", None),
            "content_type": kwargs.pop("content_type", defaults.get("content_type") or None),
            "compression": kwargs.pop("compression", defaults.get("compression") or None),
            "priority": kwargs.pop("priority", defaults.get("priority", 0)),
            "routing_key": kwargs.pop("routing_key", defaults.get("routing_key", "")),
            "delay_ms": kwargs.pop("delay_ms", 0),
            "ttl_ms": kwargs.pop("ttl_ms", None),
            "correlation_id": kwargs.pop("correlation_id", ""),
            "reply_to": kwargs.pop("reply_to", ""),
            "mandatory": kwargs.pop("mandatory", None),
        }
        if kwargs:
            unknown = ", ".join(sorted(kwargs))
            raise TypeError(f"unknown publish arguments: {unknown}")
        return fields


def _load_program(dsl: str | None, dsl_path: str | Path | None) -> Program:
    if dsl is not None and dsl_path is not None:
        raise TypeError("pass dsl or dsl_path, not both")
    if dsl is not None:
        return loads(dsl)
    if dsl_path is not None:
        return load(dsl_path)
    return Program()


def _producer_defaults(spec: ProducerSpec | None) -> dict[str, Any]:
    if spec is None:
        return {}
    return {
        "queue": spec.queue,
        "exchange": spec.exchange,
        "routing_key": spec.routing_key,
        "content_type": spec.content_type,
        "compression": spec.compression,
        "priority": spec.priority,
    }


def _delivery_parts(
    delivery: Delivery | str,
    queue: str | None,
    group: str | None,
) -> tuple[str, str, str]:
    if isinstance(delivery, Delivery):
        return delivery.queue, delivery.group, delivery.delivery_tag
    if not queue or not group:
        raise TypeError("queue and group are required when acknowledging by delivery tag")
    return queue, group, delivery
