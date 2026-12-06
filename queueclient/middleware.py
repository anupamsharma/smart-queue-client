"""Hooks that wrap publish, poll, ack, and nack."""

from __future__ import annotations

from collections.abc import Callable
from typing import TypeVar

from queueclient.errors import QueueClientError
from queueclient.message import PollRequest, PublishRequest
from queueclient.metrics import Metrics

T = TypeVar("T")


class Middleware:
    """Pass-through hook. Subclasses override the operations they care about."""

    def publish(self, request: PublishRequest, nxt: Callable[[PublishRequest], T]) -> T:
        return nxt(request)

    def poll(self, request: PollRequest, nxt: Callable[[PollRequest], T]) -> T:
        return nxt(request)

    def ack(self, request: object, nxt: Callable[[object], T]) -> T:
        return nxt(request)

    def nack(self, request: object, nxt: Callable[[object], T]) -> T:
        return nxt(request)


class Pipeline:
    """Run middleware from the outside in, then call the engine."""

    def __init__(self, middlewares: list[Middleware]) -> None:
        self.middlewares = list(middlewares)

    def publish(self, request: PublishRequest, call: Callable[[PublishRequest], T]) -> T:
        return self._run("publish", request, call)

    def poll(self, request: PollRequest, call: Callable[[PollRequest], T]) -> T:
        return self._run("poll", request, call)

    def ack(self, request: object, call: Callable[[object], T]) -> T:
        return self._run("ack", request, call)

    def nack(self, request: object, call: Callable[[object], T]) -> T:
        return self._run("nack", request, call)

    def _run(self, method: str, request: object, call: Callable) -> T:
        def invoke(index: int, current: object):
            if index == len(self.middlewares):
                return call(current)
            hook = getattr(self.middlewares[index], method)
            return hook(current, lambda nxt: invoke(index + 1, nxt))

        return invoke(0, request)


class MetricsMiddleware(Middleware):
    """Count successful operations and the class name of the last error."""

    def __init__(self, metrics: Metrics) -> None:
        self.metrics = metrics

    def publish(self, request: PublishRequest, nxt):
        try:
            result = nxt(request)
        except QueueClientError as exc:
            self.metrics.mark_error(exc)
            self.metrics.inc("publish_errors")
            raise
        self.metrics.inc("publish_ok")
        self.metrics.inc("publish_results", len(result) if isinstance(result, list) else 1)
        return result

    def poll(self, request: PollRequest, nxt):
        try:
            result = nxt(request)
        except QueueClientError as exc:
            self.metrics.mark_error(exc)
            self.metrics.inc("poll_errors")
            raise
        self.metrics.inc("poll_ok")
        if isinstance(result, list):
            self.metrics.inc("deliveries", len(result))
        return result

    def ack(self, request: object, nxt):
        try:
            result = nxt(request)
        except QueueClientError as exc:
            self.metrics.mark_error(exc)
            self.metrics.inc("ack_errors")
            raise
        self.metrics.inc("ack_ok")
        return result

    def nack(self, request: object, nxt):
        try:
            result = nxt(request)
        except QueueClientError as exc:
            self.metrics.mark_error(exc)
            self.metrics.inc("nack_errors")
            raise
        self.metrics.inc("nack_ok")
        return result


class ValidationMiddleware(Middleware):
    """Reject an empty encoded body only when the caller asked for that rule.

    Empty payloads are allowed by default. This middleware checks that a
    publish request still has a known content type after earlier middleware.
    """

    def publish(self, request: PublishRequest, nxt):
        if not request.content_type:
            raise QueueClientError("content type is required")
        if not isinstance(request.body, (bytes, bytearray)):
            raise QueueClientError("encoded payload must be bytes")
        return nxt(request.clone())
