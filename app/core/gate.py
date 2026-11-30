"""Pause/resume gate and cooperative cancellation.

The gate is only ever waited on by the job's worker thread.  ``on_pause`` is
invoked *inside* the wait, under the gate condition, so a paused job can hand
back resources (its writer lease) exactly when it stops writing and before it
blocks.  That is what lets another statement finish while this one is paused.
"""

from __future__ import annotations

import threading
from typing import Callable

from .errors import JobCancelled


class PauseGate:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._paused = False
        self._cancelled = False
        self.pause_count = 0

    @property
    def paused(self) -> bool:
        with self._condition:
            return self._paused

    @property
    def cancelled(self) -> bool:
        with self._condition:
            return self._cancelled

    def flags(self) -> tuple[bool, bool]:
        """``(paused, cancelled)`` without taking the gate lock.

        These flags are only ever written as whole booleans under the gate
        lock, so reading them lock-free is safe in CPython.  The quota's wait
        loop calls this while holding its own lock; taking the gate lock
        there would invert the lock order used by :meth:`checkpoint` (gate
        first, then quota via ``on_pause``) and risk a deadlock.
        """
        return self._paused, self._cancelled

    def pause(self) -> None:
        with self._condition:
            self._paused = True
            self.pause_count += 1

    def resume(self) -> None:
        with self._condition:
            self._paused = False
            self._condition.notify_all()

    def cancel(self) -> None:
        with self._condition:
            self._cancelled = True
            self._paused = False
            self._condition.notify_all()

    def checkpoint(self, on_pause: Callable[[], None] | None = None) -> None:
        with self._condition:
            if self._paused and not self._cancelled:
                if on_pause is not None:
                    on_pause()
                while self._paused and not self._cancelled:
                    self._condition.wait()
            if self._cancelled:
                raise JobCancelled()
