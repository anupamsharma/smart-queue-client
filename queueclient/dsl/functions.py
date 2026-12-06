"""Functions available inside a configuration script."""

from __future__ import annotations

from queueclient.errors import DslError, ValidationError
from queueclient.program import Program
from queueclient.specs import BindingSpec, ExchangeSpec, GroupSpec, ProducerSpec, QueueSpec


class Collector:
    """Accumulates declarations while a script runs."""

    def __init__(self) -> None:
        self.queues: list[QueueSpec] = []
        self.exchanges: list[ExchangeSpec] = []
        self.bindings: list[BindingSpec] = []
        self.groups: list[GroupSpec] = []
        self.producers: list[ProducerSpec] = []
        self.settings: dict[str, object] = {}

    def build(self) -> Program:
        program = Program(
            queues=list(self.queues),
            exchanges=list(self.exchanges),
            bindings=list(self.bindings),
            groups=list(self.groups),
            producers=list(self.producers),
            settings=dict(self.settings),
        )
        program.validate()
        return program


def _number(name: str, value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise DslError(f"{name} expects a number")
    if value < 0:
        raise DslError(f"{name} cannot be negative")
    return float(value)


def build_namespace(collector: Collector) -> dict[str, object]:
    """Return the names a configuration script is allowed to call."""

    def seconds(value: object) -> int:
        return int(_number("seconds", value) * 1000)

    def minutes(value: object) -> int:
        return seconds(value) * 60

    def hours(value: object) -> int:
        return minutes(value) * 60

    def days(value: object) -> int:
        return hours(value) * 24

    def kb(value: object) -> int:
        return int(_number("kb", value) * 1024)

    def mb(value: object) -> int:
        return kb(value) * 1024

    def gb(value: object) -> int:
        return mb(value) * 1024

    def queue(name: str, **kwargs: object) -> str:
        try:
            spec = QueueSpec(name=name, **kwargs)  # type: ignore[arg-type]
        except TypeError:
            raise DslError("unknown queue setting") from None
        except ValidationError:
            raise
        collector.queues.append(spec)
        return spec.name

    def exchange(name: str, type: str = "direct", unroutable: str = "error") -> str:
        try:
            spec = ExchangeSpec(name=name, type=type, unroutable=unroutable, builtin=False)
        except ValidationError:
            raise
        collector.exchanges.append(spec)
        return spec.name

    def bind(
        exchange: str,
        queue: str,
        routing_key: str = "",
        pattern: str | None = None,
        headers: dict | None = None,
        match: str = "all",
    ) -> str:
        if pattern is not None and routing_key:
            raise DslError("use routing_key or pattern, not both")
        key = routing_key if pattern is None else pattern
        try:
            spec = BindingSpec(
                exchange=exchange,
                queue=queue,
                routing_key=key,
                match=match,
                arguments=() if headers is None else headers,
            )
        except ValidationError:
            raise
        collector.bindings.append(spec)
        return spec.queue

    def group(name: str, queue: str, **kwargs: object) -> str:
        try:
            spec = GroupSpec(name=name, queue=queue, **kwargs)  # type: ignore[arg-type]
        except TypeError:
            raise DslError("unknown group setting") from None
        except ValidationError:
            raise
        collector.groups.append(spec)
        return spec.name

    def producer(
        name: str,
        queue: str = "",
        exchange: str = "",
        routing_key: str = "",
        content_type: str = "",
        compression: str = "",
        priority: int = 0,
    ) -> str:
        try:
            spec = ProducerSpec(
                name=name,
                queue=queue,
                exchange=exchange,
                routing_key=routing_key,
                content_type=content_type,
                compression=compression,
                priority=priority,
            )
        except ValidationError:
            raise
        collector.producers.append(spec)
        return spec.name

    def setting(name: str, value: object) -> object:
        if not isinstance(name, str) or name in collector.settings:
            raise DslError("invalid or duplicate setting")
        collector.settings[name] = value
        return value

    return {
        "seconds": seconds,
        "minutes": minutes,
        "hours": hours,
        "days": days,
        "kb": kb,
        "mb": mb,
        "gb": gb,
        "queue": queue,
        "exchange": exchange,
        "bind": bind,
        "group": group,
        "producer": producer,
        "setting": setting,
    }
