"""Process-local counters for the client pipeline."""

from __future__ import annotations

import threading


class Metrics:
    """Integer counters. Payloads and header values are never stored."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: dict[str, int] = {}
        self.last_error = ""

    def inc(self, name: str, amount: int = 1) -> None:
        with self._lock:
            self._values[name] = self._values.get(name, 0) + amount

    def mark_error(self, exc: BaseException) -> None:
        with self._lock:
            self.last_error = type(exc).__name__
            self._values["errors"] = self._values.get("errors", 0) + 1

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._values)

    def reset(self) -> None:
        with self._lock:
            self._values.clear()
            self.last_error = ""
