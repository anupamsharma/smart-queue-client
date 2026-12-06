"""Process-wide and cross-process locks for a storage directory."""

from __future__ import annotations

import fcntl
import os
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from queueclient.errors import LockTimeout

_GUARD = threading.Lock()
_STATES: dict[str, "_LockState"] = {}


class _LockState:
    def __init__(self) -> None:
        self.thread_lock = threading.RLock()
        self.depth = 0
        self.fd: int | None = None


def _state(path: Path) -> _LockState:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        path.touch()
    key = str(path.resolve())
    with _GUARD:
        found = _STATES.get(key)
        if found is None:
            found = _LockState()
            _STATES[key] = found
        return found


class FileLock:
    """Serialize threads in this process and processes on this machine.

    `fcntl.flock` does not exclude threads of the same process, so a shared
    re-entrant lock covers that gap. The kernel lock is taken only by the
    outermost acquisition for the path.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)
        self._state = _state(self.path)

    @contextmanager
    def exclusive(self, timeout_s: float) -> Iterator[None]:
        state = self._state
        deadline = time.monotonic() + timeout_s
        remaining = deadline - time.monotonic()
        if not state.thread_lock.acquire(timeout=max(0.0, remaining)):
            raise LockTimeout("storage lock timed out")
        try:
            if state.depth == 0:
                fd = os.open(self.path, os.O_RDWR)
                try:
                    while True:
                        try:
                            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            if time.monotonic() >= deadline:
                                raise LockTimeout("storage lock timed out")
                            time.sleep(0.01)
                except Exception:
                    os.close(fd)
                    raise
                state.fd = fd
            state.depth += 1
            try:
                yield
            finally:
                state.depth -= 1
                if state.depth == 0 and state.fd is not None:
                    fcntl.flock(state.fd, fcntl.LOCK_UN)
                    os.close(state.fd)
                    state.fd = None
        finally:
            state.thread_lock.release()
