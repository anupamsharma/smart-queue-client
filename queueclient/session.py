"""Producer, consumer, and transaction helpers."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from queueclient.errors import TransactionError
from queueclient.message import Delivery, PublishRequest, PublishResult


class Producer:
    """Publish helper that fills in defaults for one part of an application."""

    def __init__(self, client: Any, **defaults: Any) -> None:
        self.client = client
        self.defaults = defaults

    def publish(self, body: object, **kwargs: Any) -> list[PublishResult]:
        merged = dict(self.defaults)
        merged.update(kwargs)
        return self.client.publish(body, **merged)

    def __enter__(self) -> Producer:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


class Transaction:
    """Buffer publishes and write them in one journal batch."""

    def __init__(self, client: Any) -> None:
        self.client = client
        self._items: list[PublishRequest] = []
        self._done = False

    def publish(self, body: object, **kwargs: Any) -> None:
        if self._done:
            raise TransactionError("transaction is closed")
        self._items.append(self.client.prepare(body, **kwargs))

    def commit(self) -> list[PublishResult]:
        if self._done:
            raise TransactionError("transaction is closed")
        results = self.client.commit_prepared(self._items)
        self._done = True
        self._items = []
        return results

    def rollback(self) -> None:
        if self._done:
            raise TransactionError("transaction is closed")
        self._done = True
        self._items = []


class TransactionScope:
    """Commit when the block finishes, or roll back when it raises."""

    def __init__(self, client: Any) -> None:
        self.client = client
        self.transaction: Transaction | None = None

    def __enter__(self) -> Transaction:
        self.transaction = Transaction(self.client)
        return self.transaction

    def __exit__(self, exc_type, exc, tb) -> bool:
        del exc, tb
        if self.transaction is None or self.transaction._done:
            return False
        if exc_type is None:
            self.transaction.commit()
        else:
            self.transaction.rollback()
        return False


class Consumer:
    """Poll a queue until it is idle or a requested number of messages arrive."""

    def __init__(
        self,
        client: Any,
        queue: str,
        group: str,
        *,
        limit: int | None = None,
        poll_limit: int = 10,
        visibility_timeout_ms: int | None = None,
        consumer_id: str = "consumer",
        poll_interval: float = 0.2,
        max_empty: int | None = None,
    ) -> None:
        self.client = client
        self.queue = queue
        self.group = group
        self.limit = limit
        self.poll_limit = poll_limit
        self.visibility_timeout_ms = visibility_timeout_ms
        self.consumer_id = consumer_id
        self.poll_interval = poll_interval
        self.max_empty = max_empty

    def __iter__(self) -> Iterator[Delivery]:
        yielded = 0
        empty = 0
        while True:
            if self.limit is not None and yielded >= self.limit:
                return
            batch_limit = self.poll_limit
            if self.limit is not None:
                batch_limit = min(batch_limit, self.limit - yielded)
            found = self.client.poll(
                self.queue,
                self.group,
                limit=batch_limit,
                visibility_timeout_ms=self.visibility_timeout_ms,
                consumer_id=self.consumer_id,
            )
            if not found:
                empty += 1
                if self.max_empty is not None and empty >= self.max_empty:
                    return
                self.client.engine.clock.sleep(self.poll_interval)
                continue
            empty = 0
            for delivery in found:
                yield delivery
                yielded += 1
                if self.limit is not None and yielded >= self.limit:
                    return

    @contextmanager
    def handling(self, delivery: Delivery) -> Iterator[Delivery]:
        """Ack the delivery when the block returns, or requeue it on an error."""
        try:
            yield delivery
        except Exception:
            self.client.nack(delivery, requeue=True)
            raise
        else:
            self.client.ack(delivery)


def reply_request(delivery: Delivery, body: object, **kwargs: Any) -> dict[str, Any]:
    """Arguments that publish a response to `delivery.reply_to`."""
    if not delivery.reply_to:
        raise ValueError("delivery has no reply_to queue")
    fields = {
        "queue": delivery.reply_to,
        "correlation_id": delivery.correlation_id or delivery.message_id,
    }
    fields.update(kwargs)
    fields["body"] = body
    return fields
