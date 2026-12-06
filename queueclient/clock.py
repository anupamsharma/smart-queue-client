"""Clocks used for visibility deadlines, delays, and retention.

`ManualClock` is deterministic. Its sleep call advances the clock and returns
without waiting, which lets tests move time forward explicitly.
"""

from __future__ import annotations

import threading
import time
from abc import ABC, abstractmethod


class Clock(ABC):
    """Source of milliseconds and a sleep primitive."""

    @abstractmethod
    def now_ms(self) -> int:
        """Return the current time in milliseconds."""

    @abstractmethod
    def sleep(self, seconds: float) -> None:
        """Wait for the given number of seconds, or advance a manual clock."""


class SystemClock(Clock):
    """Wall clock backed by `time.time`."""

    def now_ms(self) -> int:
        return int(time.time() * 1000)

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)


class ManualClock(Clock):
    """Clock whose time changes only when tests advance it or code sleeps."""

    def __init__(self, start_ms: int = 0) -> None:
        if isinstance(start_ms, bool) or not isinstance(start_ms, int) or start_ms < 0:
            raise ValueError("start_ms must be a non-negative integer")
        self._now = start_ms
        self._lock = threading.Lock()

    def now_ms(self) -> int:
        with self._lock:
            return self._now

    def advance(self, milliseconds: int) -> int:
        """Move the clock forward and return the new time."""
        if isinstance(milliseconds, bool) or not isinstance(milliseconds, int):
            raise ValueError("milliseconds must be an integer")
        if milliseconds < 0:
            raise ValueError("milliseconds must be non-negative")
        with self._lock:
            self._now += milliseconds
            return self._now

    def sleep(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("seconds must be non-negative")
        self.advance(int(seconds * 1000))
