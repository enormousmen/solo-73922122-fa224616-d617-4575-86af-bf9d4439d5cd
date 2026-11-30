"""Shared temporary-space quota and exclusive writer lease.

The web page's byte quota covers everything a sort writes while it is being
produced: spill runs, merge intermediates and the not-yet-finished result
file.  Bytes are charged as they hit disk and returned when the file is
deleted (a *finished* result is the deliverable and no longer counts as temp
space).

At most one job is allowed to write at a time (the *lease*).  A job is only
granted the lease when the space it still has to write fits in the free
quota, so a running job never blocks mid-write and two jobs can never wedge
each other.  A paused job keeps its already-written bytes charged but drops
the lease, which is exactly what lets a second statement finish while the
first waits: the paused statement's footprint is only what it already
spilled.

Waiters are served in arrival order but a waiter that would not fit does not
block a later one that fits.  Combined with the paused job's reduced "still to
write" need, this lets a paused statement finish as soon as it is resumed
even when the statement queued behind it is larger.
"""

from __future__ import annotations

import threading
from collections import deque
from typing import Callable


class QuotaExceeded(Exception):
    def __init__(self, required: int, free: int, capacity: int):
        super().__init__(
            f"暂存额度不足：本单最多需要 {required} 字节，"
            f"当前可用 {free} 字节，总额度 {capacity} 字节"
        )
        self.required = required
        self.free = free
        self.capacity = capacity


class LeaseCancelled(Exception):
    """A job was cancelled while waiting for the writer lease."""


class LeasePaused(Exception):
    """A job was paused while waiting for the writer lease."""


class Quota:
    def __init__(self, capacity: int):
        self._capacity = int(capacity)
        self._used = 0
        self._lease_owner: str | None = None
        self._cond = threading.Condition()
        self._waiters: deque[tuple[object, int]] = deque()
        # Optional hook invoked while a waiter is blocked on space.  It may
        # free bytes (for example by reclaiming a retained remnant); those
        # bytes are returned through release_bytes, which wakes the loop.
        self._reclaimer: Callable[[int, str], int] | None = None

    def set_reclaimer(self, hook: Callable[[int, str], int] | None) -> None:
        with self._cond:
            self._reclaimer = hook

    # -- inspection ----------------------------------------------------
    @property
    def capacity(self) -> int:
        with self._cond:
            return self._capacity

    @property
    def used(self) -> int:
        with self._cond:
            return self._used

    @property
    def free(self) -> int:
        with self._cond:
            return self._capacity - self._used

    def snapshot(self) -> dict:
        with self._cond:
            return {
                "capacity": self._capacity,
                "used": self._used,
                "free": self._capacity - self._used,
                "lease_owner": self._lease_owner,
                "waiting": len(self._waiters),
            }

    # -- configuration -------------------------------------------------
    def set_capacity(self, capacity: int) -> None:
        capacity = int(capacity)
        if capacity < 0:
            raise ValueError("quota must be non-negative")
        with self._cond:
            if capacity < self._used:
                raise QuotaExceeded(
                    required=self._used, free=0, capacity=self._capacity
                )
            self._capacity = capacity
            self._cond.notify_all()

    # -- writer lease --------------------------------------------------
    def acquire_lease(
        self,
        owner: str,
        need: int,
        is_cancelled: Callable[[], bool] | None = None,
        is_paused: Callable[[], bool] | None = None,
    ) -> None:
        """Wait until ``owner`` may safely write ``need`` more bytes.

        ``need`` is the part of the job's peak that has not been written yet.
        If ``need`` alone exceeds the whole quota, no amount of waiting can
        help and :class:`QuotaExceeded` is raised immediately.  A paused job
        leaves the queue instead of holding its place.

        Waiters are considered in arrival order, but a waiter that does not
        fit does not block a later one that does.  This matters when a paused
        statement still holds spill bytes: the paused statement needs only
        the remainder of its peak, so on resume it can take the lease, finish
        and free its bytes for the statement waiting behind it.  With a strict
        head-of-line rule those two would deadlock.
        """
        need = max(0, int(need))
        token = object()
        with self._cond:
            if need > self._capacity:
                raise QuotaExceeded(
                    required=need,
                    free=max(0, self._capacity - self._used),
                    capacity=self._capacity,
                )
            entry = (token, need)
            self._waiters.append(entry)
        try:
            while True:
                reclaim_need = 0
                with self._cond:
                    if is_cancelled is not None and is_cancelled():
                        raise LeaseCancelled()
                    if is_paused is not None and is_paused():
                        raise LeasePaused()
                    if need > self._capacity:
                        raise QuotaExceeded(
                            required=need,
                            free=max(0, self._capacity - self._used),
                            capacity=self._capacity,
                        )
                    free = self._capacity - self._used
                    blocked_by_earlier = False
                    if self._lease_owner is None or self._lease_owner == owner:
                        for queued_token, queued_need in list(self._waiters):
                            if free < queued_need:
                                continue
                            if queued_token is token:
                                self._lease_owner = owner
                                return
                            # An earlier waiter fits and must go first.
                            blocked_by_earlier = True
                            break
                    # If space (rather than a held lease or an earlier
                    # waiter) is what blocks this job, ask the reclaimer to
                    # free whatever it can.  This is evaluated on every pass,
                    # including the wake-up after another job released its
                    # lease, so a remnant produced while we waited is reclaimed
                    # immediately instead of waiting for a timeout.
                    if not blocked_by_earlier and free < need and self._reclaimer:
                        reclaim_need = need
                    self._cond.wait(timeout=0.05)
                # Call the hook without holding the quota lock: the remnant
                # store takes its own lock and then quota locks, so taking
                # the store lock here while holding the quota condition
                # would invert that order and risk a deadlock.
                if reclaim_need:
                    self._reclaimer(reclaim_need, owner)
        finally:
            with self._cond:
                try:
                    self._waiters.remove(entry)
                except ValueError:
                    pass
                self._cond.notify_all()

    def release_lease(self, owner: str) -> None:
        with self._cond:
            if self._lease_owner == owner:
                self._lease_owner = None
            self._cond.notify_all()

    def notify_waiters(self) -> None:
        """Wake lease waiters so they re-evaluate space and reclaim."""
        with self._cond:
            self._cond.notify_all()

    # -- byte accounting ----------------------------------------------
    def charge(self, owner: str, amount: int) -> None:
        """Record bytes written by the lease holder."""
        if amount <= 0:
            return
        with self._cond:
            if self._lease_owner != owner:
                raise RuntimeError(f"{owner} tried to write without the lease")
            self._used += amount

    def charge_remnant(self, owner: str, amount: int) -> None:
        """Charge bytes moved into an on-site remnant.

        Unlike regular writes, a remnant keeps occupying space after the
        job's writer lease has been released, so this charge is not tied to
        lease ownership.
        """
        if amount <= 0:
            return
        with self._cond:
            self._used += amount

    def release_bytes(self, owner: str, amount: int) -> None:
        with self._cond:
            self._used = max(0, self._used - amount)
            self._cond.notify_all()
