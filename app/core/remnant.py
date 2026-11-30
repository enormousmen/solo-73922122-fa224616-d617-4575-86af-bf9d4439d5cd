"""On-site remnants left behind by a failed merge write.

When the merge phase fails while writing the final result, the partial
``result.part`` is evidence for the operator: it shows exactly how far the
write got, including its unfinished last line.  This module keeps *one* such
remnant on site -- the most recent failure -- capped at
:data:`MAX_REMNANT_BYTES`.  When a partial file is larger than the cap its
last 64 KiB are kept, which always contains the unfinished final line.

Space accounting
----------------
A remnant is a file physically present on the staging volume, so its bytes
are charged against the shared quota exactly like spill runs: charged when
the bytes hit disk, returned only when the file is deleted successfully.  A
failed deletion never returns quota and the failure reason is published on
the owning job's snapshot instead.

Auto reclaim
------------
The quota asks :meth:`RemnantStore.maybe_reclaim` whenever a queued job
cannot fit.  If deleting the current remnant would make the job fit, the
remnant is deleted there and then, its bytes are returned and the waiting
job starts without any browser interaction.  Downloads do not pin a
remnant: :meth:`RemnantStore.read_bytes` snapshots the bytes into memory at
acceptance time, so a reclaim (or a newer failure replacing the remnant)
never touches a response that was already accepted, and later jobs never
wait for a browser to finish receiving.
"""

from __future__ import annotations

import os
import shutil
import threading
import time
import uuid
from dataclasses import dataclass

# Only the most recent failure is kept, and at most this many bytes of it.
MAX_REMNANT_BYTES = 64 * 1024

# Lifecycle states shown on the job page.
REMNANT_RETAINED = "retained"
REMNANT_RECLAIMED = "reclaimed"
REMNANT_UNAVAILABLE = "unavailable"
REMNANT_DELETE_FAILED = "delete_failed"


@dataclass
class Remnant:
    """The remnant record attached to one job (one per failed job at most)."""

    id: str
    job_id: str
    job_name: str
    state: str
    created_at: float
    path: str | None = None
    bytes_on_disk: int = 0
    original_bytes: int = 0
    truncated: bool = False
    reason: str = ""

    @property
    def downloadable(self) -> bool:
        return self.state == REMNANT_RETAINED and self.path is not None

    @classmethod
    def unavailable(cls, job_id: str, job_name: str, reason: str) -> "Remnant":
        return cls(
            id=uuid.uuid4().hex[:12],
            job_id=job_id,
            job_name=job_name,
            state=REMNANT_UNAVAILABLE,
            created_at=time.time(),
            reason=reason,
        )

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "state": self.state,
            "reason": self.reason,
            "bytes_on_disk": self.bytes_on_disk,
            "original_bytes": self.original_bytes,
            "truncated": self.truncated,
            "downloadable": self.downloadable,
            "job_name": self.job_name,
            "created_at": self.created_at,
            "max_bytes": MAX_REMNANT_BYTES,
        }


class RemnantStore:
    """Holds at most one retained remnant file for the whole site."""

    def __init__(self, workdir: str, quota):
        self.quota = quota
        self.dir = os.path.join(os.path.abspath(workdir), "_remnants")
        os.makedirs(self.dir, exist_ok=True)
        self._lock = threading.RLock()
        self._current: Remnant | None = None
        # A previous process may have left files behind; start clean.  A
        # failed sweep must not silently hide quota bytes, but with a fresh
        # quota object there are none charged yet, so best-effort is enough.
        for name in os.listdir(self.dir):
            path = os.path.join(self.dir, name)
            if os.path.isdir(path):
                shutil.rmtree(path, ignore_errors=True)
            else:
                try:
                    os.remove(path)
                except OSError:
                    pass

    # -- retention -----------------------------------------------------
    def retain(
        self,
        job_id: str,
        job_name: str,
        src_path: str,
        part_charged: int,
    ) -> tuple[Remnant, int]:
        """Move the failed partial result into the remnant slot.

        Returns ``(record, released_part_bytes)``.  The caller owns the
        job's on-disk ledger and must subtract ``released_part_bytes`` from
        it; the remnant's own bytes are charged separately through
        :meth:`Quota.charge_remnant`, so they survive the job's cleanup and
        lease release.  Raises ``OSError`` when the remnant cannot be stored
        (for example the previous remnant cannot be deleted or the copy
        fails); the caller then keeps the source under normal cleanup.
        """
        with self._lock:
            if self._current is not None and self._current.state == REMNANT_RETAINED:
                # Only one remnant on site: evict the previous one first.  A
                # failed eviction means we cannot store a new one.
                self._evict_locked(
                    self._current,
                    reason="已被更新一次失败的残件替换",
                )
                if self._current is not None and self._current.state == REMNANT_DELETE_FAILED:
                    raise OSError(self._current.reason)

            try:
                size = os.path.getsize(src_path)
            except OSError as exc:
                raise OSError(f"残件源文件无法读取：{exc}") from exc
            if size <= 0:
                raise OSError("归并写盘失败但结果文件为空，没有可留存的字节")

            remnant_id = uuid.uuid4().hex[:12]
            dst_path = os.path.join(self.dir, f"remnant-{remnant_id}.part")
            retained = self._copy_tail(src_path, dst_path, size)
            record = Remnant(
                id=remnant_id,
                job_id=job_id,
                job_name=job_name,
                state=REMNANT_RETAINED,
                created_at=time.time(),
                path=dst_path,
                bytes_on_disk=retained,
                original_bytes=size,
                truncated=size > retained,
            )

            # The partial leaves the job's ledger first (only the bytes the
            # job actually held), then the remnant is charged as its own
            # allocation, independent of the job's writer lease.
            released_part = min(part_charged, size)
            self.quota.release_bytes(job_id, released_part)
            self.quota.charge_remnant(job_id, retained)
            os.remove(src_path)
            self._current = record
            # A freshly retained remnant may itself be what a queued job is
            # waiting to reclaim; wake the lease waiters so they re-evaluate
            # immediately instead of waiting for their polling timeout.
            self.quota.notify_waiters()
            return record, released_part

    def _copy_tail(self, src_path: str, dst_path: str, size: int) -> int:
        """Copy at most the last :data:`MAX_REMNANT_BYTES` bytes."""
        offset = max(0, size - MAX_REMNANT_BYTES)
        written = 0
        try:
            with open(src_path, "rb") as src, open(dst_path, "wb") as dst:
                src.seek(offset)
                while True:
                    chunk = src.read(64 * 1024)
                    if not chunk:
                        break
                    dst.write(chunk)
                    written += len(chunk)
                dst.flush()
                os.fsync(dst.fileno())
        except OSError:
            # Never leave a half-written remnant behind as if it were valid.
            try:
                os.remove(dst_path)
            except OSError:
                pass
            raise
        return written

    # -- eviction ------------------------------------------------------
    def _evict_locked(self, record: Remnant, reason: str) -> None:
        """Delete a retained remnant; quota comes back only on success."""
        if record.state != REMNANT_RETAINED or not record.path:
            return
        try:
            os.remove(record.path)
        except OSError as exc:
            record.state = REMNANT_DELETE_FAILED
            record.reason = f"残件删除失败，额度暂不归还：{exc}"
            return
        self.quota.release_bytes(record.job_id, record.bytes_on_disk)
        record.state = REMNANT_RECLAIMED
        record.reason = reason
        record.path = None
        record.bytes_on_disk = 0

    def evict_for_job(self, job_id: str) -> None:
        """Manual eviction when a job is deleted; raise on failed deletion.

        A record stuck in :data:`REMNANT_DELETE_FAILED` is retried, so the
        operator can remove the job once the underlying disk issue clears.
        """
        with self._lock:
            current = self._current
            if current is None or current.job_id != job_id:
                return
            if current.state == REMNANT_RECLAIMED:
                return
            if current.state not in (REMNANT_RETAINED, REMNANT_DELETE_FAILED):
                return
            try:
                os.remove(current.path)
            except OSError as exc:
                current.state = REMNANT_DELETE_FAILED
                current.reason = f"残件删除失败，额度暂不归还：{exc}"
                raise
            self.quota.release_bytes(current.job_id, current.bytes_on_disk)
            current.state = REMNANT_RECLAIMED
            current.reason = "任务已删除，残件一并回收"
            current.path = None
            current.bytes_on_disk = 0

    def maybe_reclaim(self, need: int, reason_factory) -> int:
        """Reclaim the current remnant if its bytes would cover ``need``.

        Returns the number of bytes returned to the quota (0 when nothing
        was reclaimed).  A failed deletion returns 0 and leaves the reason
        visible on the owning job.
        """
        need = max(0, int(need))
        if need <= 0:
            return 0
        with self._lock:
            current = self._current
            if current is None or current.state != REMNANT_RETAINED:
                return 0
            free = self.quota.free
            if free + current.bytes_on_disk < need:
                # Even reclaiming would not let the queued job fit; leave
                # the evidence in place.
                return 0
            reclaimable = current.bytes_on_disk
            self._evict_locked(
                current,
                reason_factory(current) if callable(reason_factory) else reason_factory,
            )
            if current.state == REMNANT_RECLAIMED:
                # release_bytes already notified the quota's waiters.
                return reclaimable
            return 0

    # -- reads ---------------------------------------------------------
    def read_bytes(self, remnant_id: str) -> bytes | None:
        """Snapshot a remnant's bytes at download-acceptance time.

        The bytes are copied into memory while holding the store lock, so a
        concurrent reclaim or replacement can never change a response that
        was already accepted, and no later job has to wait for the browser
        to finish receiving.
        """
        with self._lock:
            current = self._current
            if current is None or current.id != remnant_id or not current.downloadable:
                return None
            path = current.path
            with open(path, "rb") as handle:
                return handle.read()

    def get(self, remnant_id: str) -> Remnant | None:
        with self._lock:
            current = self._current
            if current is not None and current.id == remnant_id:
                return current
        return None
