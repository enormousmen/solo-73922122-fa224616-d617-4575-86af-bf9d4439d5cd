"""Job registry and shared quota for the web application."""

from __future__ import annotations

import os
import shutil
import threading
import time
import uuid

from .quota import Quota
from .remnant import RemnantStore
from .sorter import JOB_CANCELLED, JOB_DONE, JOB_FAILED, JobConfig, SortJob

MAX_ACTIVE_JOBS = 2
MAX_RETAINED_RESULTS = 8


class JobLimitError(Exception):
    pass


class JobNotFoundError(Exception):
    pass


class RemnantDeleteError(Exception):
    """The retained remnant could not be deleted when the job was removed."""


class Manager:
    def __init__(self, workdir: str, quota_bytes: int):
        self.workdir = os.path.abspath(workdir)
        os.makedirs(self.workdir, exist_ok=True)
        self.quota = Quota(quota_bytes)
        self.remnants = RemnantStore(self.workdir, self.quota)
        # When a queued job cannot fit, give the on-site remnant a chance to
        # be reclaimed automatically.  The hook runs outside the quota lock.
        self.quota.set_reclaimer(self._reclaim_for_waiter)
        self._lock = threading.RLock()
        self._jobs: dict[str, SortJob] = {}
        self._order: list[str] = []

    def _reclaim_for_waiter(self, need: int, waiter_owner: str) -> int:
        def reason(record) -> str:
            waiter = self._jobs.get(waiter_owner)
            name = waiter.config.original_name if waiter else waiter_owner
            return (
                f"排队作业「{name}」需要 {need} 字节，自动回收该残件以腾出空间"
            )

        return self.remnants.maybe_reclaim(need, reason)

    # -- jobs ----------------------------------------------------------
    def active_count(self) -> int:
        with self._lock:
            return sum(1 for job in self._jobs.values() if job.active)

    def get(self, job_id: str) -> SortJob:
        with self._lock:
            job = self._jobs.get(job_id)
        if job is None:
            raise JobNotFoundError(job_id)
        return job

    def create_job(
        self,
        name: str,
        payload: bytes,
        write_fault_after: int | None = None,
    ) -> SortJob:
        with self._lock:
            if sum(1 for job in self._jobs.values() if job.active) >= MAX_ACTIVE_JOBS:
                raise JobLimitError(
                    f"最多同时运行 {MAX_ACTIVE_JOBS} 单，请等待或删除现有任务"
                )
            job_id = uuid.uuid4().hex[:12]
            job_dir = os.path.join(self.workdir, job_id)
            os.makedirs(job_dir, exist_ok=False)
            source_path = os.path.join(job_dir, "source.txt")
            with open(source_path, "wb") as handle:
                handle.write(payload)
            job = SortJob(
                job_id,
                JobConfig(
                    source_path=source_path,
                    original_name=name,
                    write_fault_after=write_fault_after,
                ),
                self.quota,
                self.workdir,
                remnants=self.remnants,
            )
            self._jobs[job_id] = job
            self._order.append(job_id)
        return job

    def remove(self, job_id: str) -> bool:
        with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                return False
            if job.active:
                raise JobLimitError("运行中的任务不能删除，请先取消")
        # Delete the remnant first, while the job is still registered: a
        # failed deletion must leave the job (and its failure reason) visible
        # instead of making it vanish.  Quota is returned only on success.
        try:
            self.remnants.evict_for_job(job_id)
        except OSError as exc:
            raise RemnantDeleteError(str(exc)) from exc
        with self._lock:
            self._jobs.pop(job_id, None)
            if job_id in self._order:
                self._order.remove(job_id)
        shutil.rmtree(job.dir, ignore_errors=True)
        return True

    def prune_results(self) -> None:
        """Keep only the newest finished results so retained files stay bounded."""
        with self._lock:
            finished = [
                job_id
                for job_id in self._order
                if self._jobs[job_id].state in (JOB_DONE, JOB_FAILED, JOB_CANCELLED)
            ]
            excess = (
                finished[:-MAX_RETAINED_RESULTS]
                if len(finished) > MAX_RETAINED_RESULTS
                else []
            )
            doomed = [self._jobs[job_id] for job_id in excess]
        for job in doomed:
            # Evict the remnant while the job is still registered.  Pruning
            # only trims excess history, so a remnant that refuses deletion
            # must not crash the submission: keep the job and leave the
            # failure reason visible on the current record instead.
            try:
                self.remnants.evict_for_job(job.id)
            except OSError:
                continue
            with self._lock:
                self._jobs.pop(job.id, None)
                if job.id in self._order:
                    self._order.remove(job.id)
            shutil.rmtree(job.dir, ignore_errors=True)

    # -- quota ---------------------------------------------------------
    def set_quota(self, capacity: int) -> None:
        self.quota.set_capacity(capacity)

    def status(self) -> dict:
        with self._lock:
            jobs = [self._jobs[job_id] for job_id in self._order]
        # Quota first, then jobs: a job publishes "failed" only after it has
        # deleted its files and returned its bytes, so any poll that sees the
        # failed state together with a quota snapshot sees the space freed.
        return {
            "quota": self.quota.snapshot(),
            "limits": {"max_active": MAX_ACTIVE_JOBS, "buffer_rows": 32},
            "jobs": [job.snapshot() for job in jobs],
            "now": time.time(),
        }
