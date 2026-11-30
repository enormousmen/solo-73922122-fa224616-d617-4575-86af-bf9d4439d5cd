"""The external merge sort worker.

One job = one statement file.  The job

* reads the statement in blocks of at most 32 parsed rows, sorts each block by
  ``(account, original line sequence)`` and spills it as a run file,
* merges run files with a 32-way heap (multi-pass when a statement produces
  more than 32 runs), and
* writes the result as ``result.part``; only after the merge completes is it
  renamed to ``result.sorted`` so the HTTP layer can never hand out a partial
  download.

Temporary-space accounting
--------------------------
The statement is scanned first (no rows retained) to learn its sizes.  The job
then asks the shared quota for the *writer lease* with the amount of
as-yet-unwritten peak space it needs.  While it holds the lease it charges
every byte it writes (runs, merge intermediates, the partial result); bytes
are returned when the file is deleted.  A paused job gives the lease back at
its next checkpoint but keeps its already-written bytes charged, so another
statement can use the remaining quota and complete normally.  A job that
fails deletes its directory first and only then returns its quota, and only
then publishes the failure, so a waiting statement can proceed immediately.
"""

from __future__ import annotations

import heapq
import os
import shutil
import struct
import threading
import time

from .errors import (
    InsufficientSpaceError,
    JobCancelled,
    SettlementError,
    SimulatedWriteError,
    WriteFailureError,
)
from .gate import PauseGate
from .parser import (
    MERGE_FAN_IN,
    SORT_BUFFER_ROWS,
    ParsedRow,
    ScanStats,
    iter_rows,
    read_run_record,
    scan_statement,
    sort_key,
    write_run_record,
)
from .quota import LeaseCancelled, LeasePaused, Quota, QuotaExceeded
from .remnant import Remnant, RemnantStore

JOB_PENDING = "pending"
JOB_RUNNING = "running"
JOB_PAUSED = "paused"
JOB_DONE = "done"
JOB_FAILED = "failed"
JOB_CANCELLED = "cancelled"

PHASE_SCAN = "scan"
PHASE_SPILL = "spill"
PHASE_MERGE = "merge"
PHASE_FINISH = "finish"

_ACTIVE = {JOB_PENDING, JOB_RUNNING, JOB_PAUSED}


class WriteFault:
    """Fault injection: fail the merge after ``after_bytes`` merge bytes."""

    def __init__(self, after_bytes: int | None = None):
        self.after_bytes = after_bytes
        self.written = 0

    def note(self, amount: int) -> None:
        if self.after_bytes is None:
            return
        self.written += amount
        if self.written > self.after_bytes:
            raise SimulatedWriteError(
                f"注入写盘故障：归并写到第 {self.written} 字节时失败"
            )


class JobConfig:
    """Settings for one statement."""

    def __init__(
        self,
        source_path: str,
        original_name: str,
        buffer_rows: int = SORT_BUFFER_ROWS,
        fan_in: int = MERGE_FAN_IN,
        write_fault_after: int | None = None,
        pause_before_merge: bool = False,
    ):
        self.source_path = source_path
        self.original_name = original_name
        self.buffer_rows = buffer_rows
        self.fan_in = fan_in
        self.write_fault_after = write_fault_after
        self.pause_before_merge = pause_before_merge


class SortJob:
    def __init__(
        self,
        job_id,
        config,
        quota: Quota,
        workdir: str,
        remnants: RemnantStore | None = None,
    ):
        self.id = job_id
        self.config = config
        self.quota = quota
        self.remnants = remnants
        self.dir = os.path.join(workdir, job_id)
        self.part_path = os.path.join(self.dir, "result.part")
        self.result_path = os.path.join(self.dir, "result.sorted")
        self.gate = PauseGate()
        self._lock = threading.Lock()
        self._state = JOB_PENDING
        self._phase = PHASE_SCAN
        self._progress = 0
        self._total = 0
        self._message = ""
        self._error_type: str | None = None
        self._stats: ScanStats | None = None
        self._on_disk = 0
        self._has_lease = False
        self._thread: threading.Thread | None = None
        self._result_rows = 0
        self._merge_spills = 0
        self._started_at = None
        self._finished_at = None
        self._finalized = False
        self._remnant: Remnant | None = None

    # -- state ---------------------------------------------------------
    def _set(self, **kwargs) -> None:
        with self._lock:
            for key, value in kwargs.items():
                setattr(self, key, value)

    @property
    def state(self) -> str:
        with self._lock:
            return self._state

    @property
    def active(self) -> bool:
        return self.state in _ACTIVE

    def snapshot(self) -> dict:
        with self._lock:
            stats = self._stats
            return {
                "id": self.id,
                "name": self.config.original_name,
                "state": self._state,
                "phase": self._phase,
                "progress": self._progress,
                "total": self._total,
                "message": self._message,
                "error_type": self._error_type,
                "temp_bytes": self._on_disk,
                "has_lease": self._has_lease,
                "stats": (
                    {
                        "rows": stats.rows,
                        "run_count": stats.run_count,
                        "spill_bytes": stats.spill_bytes,
                        "output_bytes": stats.output_bytes,
                        "peak_bytes": stats.peak_bytes,
                        "merge_levels": stats.merge_levels,
                        "format": stats.fmt.describe(),
                        "has_header": stats.fmt.has_header,
                    }
                    if stats
                    else None
                ),
                "result_rows": self._result_rows,
                "merge_spills": self._merge_spills,
                "started_at": self._started_at,
                "finished_at": self._finished_at,
                "remnant": self._remnant.to_dict() if self._remnant else None,
            }

    def plan(self) -> ScanStats:
        """Scan the statement without writing; used to size the lease need."""
        stats = scan_statement(self.config.source_path, self.config.buffer_rows)
        self._set(_stats=stats, _total=stats.rows)
        return stats

    # -- byte accounting (worker thread only) --------------------------
    def _need(self) -> int:
        stats = self._stats
        if stats is None:
            return 0
        return max(0, stats.peak_bytes - self._on_disk)

    def _charge(self, amount: int) -> None:
        if amount <= 0:
            return
        self.quota.charge(self.id, amount)
        with self._lock:
            self._on_disk += amount

    def _return_bytes(self, amount: int) -> None:
        if amount <= 0:
            return
        self.quota.release_bytes(self.id, amount)
        with self._lock:
            self._on_disk = max(0, self._on_disk - amount)

    def _delete(self, path: str) -> None:
        try:
            size = os.path.getsize(path)
        except OSError:
            size = 0
        try:
            os.remove(path)
        except OSError:
            return
        self._return_bytes(size)

    def _drop_lease(self) -> None:
        if self._has_lease:
            self._has_lease = False
            self.quota.release_lease(self.id)

    # -- lifecycle -----------------------------------------------------
    def start(self) -> None:
        with self._lock:
            if self._state != JOB_PENDING:
                raise RuntimeError(f"job {self.id} cannot start from {self._state}")
            self._state = JOB_RUNNING
            self._phase = PHASE_SPILL
            self._message = "读取账单"
        thread = threading.Thread(target=self._run, name=f"job-{self.id}", daemon=True)
        self._thread = thread
        thread.start()

    def wait(self, timeout: float | None = None) -> None:
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout)

    def pause(self) -> bool:
        with self._lock:
            if self._state not in (JOB_RUNNING, JOB_PENDING):
                return False
            self._state = JOB_PAUSED
            self._message = "已暂停，等待继续"
        # Only the worker thread releases the writer lease (at its next
        # checkpoint), which keeps "writes only happen while holding the
        # lease" true even across a pause request.
        self.gate.pause()
        return True

    def resume(self) -> bool:
        with self._lock:
            if self._state != JOB_PAUSED:
                return False
            self._state = JOB_RUNNING
            self._message = "已继续"
        self.gate.resume()
        return True

    def cancel(self) -> bool:
        if not self.active:
            return False
        self.gate.cancel()
        thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=20)
        return True

    # -- worker --------------------------------------------------------
    def _run(self) -> None:
        self._set(_started_at=time.time())
        failure: tuple[str, str, str] | None = None
        try:
            self._execute()
        except JobCancelled:
            failure = (JOB_CANCELLED, "已取消", "cancelled")
        except InsufficientSpaceError as exc:
            self._mark_remnant_unavailable(
                "空间不足，归并写盘未开始，没有残件可留存"
            )
            failure = (JOB_FAILED, exc.message, exc.error_type)
        except (SimulatedWriteError, WriteFailureError) as exc:
            self._retain_remnant(exc)
            failure = (JOB_FAILED, exc.message, exc.error_type)
        except SettlementError as exc:
            # Malformed rows and empty statements are reported as-is.
            self._mark_remnant_unavailable(
                "账单解析未通过，未进入归并写盘，没有残件可留存"
            )
            failure = (JOB_FAILED, exc.message, exc.error_type)
        except OSError as exc:
            self._retain_remnant(exc)
            failure = (JOB_FAILED, f"写盘失败：{exc}", "write_failed")
        except Exception as exc:  # pragma: no cover - defensive
            self._mark_remnant_unavailable(f"内部错误，未留存残件：{exc!r}")
            failure = (JOB_FAILED, f"内部错误：{exc!r}", "internal")
        finally:
            if failure is not None:
                # Remove temp files and give the space back *before* the
                # failure becomes visible, so a statement waiting on that
                # space can start the moment the page shows "failed".
                self._cleanup()
                self._fail(*failure)
            else:
                self._cleanup()
            self._set(_finished_at=time.time())

    def _mark_remnant_unavailable(self, reason: str) -> None:
        if self.remnants is None or self._remnant is not None:
            return
        self._remnant = Remnant.unavailable(self.id, self.config.original_name, reason)

    def _retain_remnant(self, exc: Exception) -> None:
        """Keep the partial result as the on-site remnant after a write fail."""
        if self.remnants is None or self._remnant is not None:
            return
        if not os.path.exists(self.part_path):
            self._remnant = Remnant.unavailable(
                self.id,
                self.config.original_name,
                f"失败发生在最终结果写出之前或没有写出字节，没有残件可留存（{exc}）",
            )
            return
        try:
            with self._lock:
                charged_part = self._on_disk
            record, released_part = self.remnants.retain(
                self.id,
                self.config.original_name,
                self.part_path,
                charged_part,
            )
            self._remnant = record
            # The partial bytes left this job's ledger (the remnant store
            # now charges them separately).  Subtract exactly what the store
            # returned so _cleanup later frees only the job's own files.
            with self._lock:
                self._on_disk = max(0, self._on_disk - released_part)
        except OSError as retain_exc:
            # The partial stays in the job directory and is charged as
            # normal; _cleanup deletes it and returns those bytes.  The page
            # explains why no remnant can be downloaded.
            self._remnant = Remnant.unavailable(
                self.id,
                self.config.original_name,
                f"残件无法留存：{retain_exc}",
            )

    def _fail(self, state: str, message: str, error_type: str) -> None:
        self._set(_state=state, _message=message, _error_type=error_type)
        self.gate.resume()

    def _cleanup(self) -> None:
        """Delete temp files first, then return every charged byte.

        A finished result survives: it is the deliverable, and it is not
        counted against the quota any more.  On failure the whole job
        directory goes away, which is what "clear the failed statement's temp
        files, then hand the space back" requires.  Bytes moved into the
        on-site remnant were already taken out of this job's ledger when
        :meth:`_retain_remnant` ran; they stay charged under the
        :class:`RemnantStore` and are returned only when the remnant itself
        is deleted.
        """
        if self._finalized:
            return
        self._finalized = True
        keep_result = self.state == JOB_DONE
        try:
            if os.path.isdir(self.dir):
                if keep_result:
                    for name in os.listdir(self.dir):
                        if name in ("result.sorted", "source.txt"):
                            continue
                        path = os.path.join(self.dir, name)
                        if os.path.isdir(path):
                            shutil.rmtree(path, ignore_errors=True)
                        else:
                            self._delete(path)
                else:
                    # Charge for the whole directory accurately even for
                    # files we do not track individually (there are none in
                    # practice, but do not rely on it).  The remnant lives
                    # outside this directory and keeps its own charge.
                    with self._lock:
                        other_bytes = self._on_disk
                        self._on_disk = 0
                    self._return_bytes(other_bytes)
                    shutil.rmtree(self.dir, ignore_errors=True)
        finally:
            with self._lock:
                remaining = self._on_disk
            self._return_bytes(remaining)
            self._drop_lease()

    def _checkpoint(self) -> None:
        """Block while paused/cancelled; return only holding the writer lease.

        A pause that lands between the lease check and the next write is
        harmless: the worker is single-threaded, so no write can happen
        without passing through this method, and this method must exit with
        ``_has_lease`` true and not paused.
        """
        while True:
            self.gate.checkpoint(on_pause=self._drop_lease)
            if self._has_lease:
                return
            paused, cancelled = self.gate.flags()
            if cancelled:
                raise JobCancelled()
            if paused:
                continue
            need = self._need()
            try:
                self.quota.acquire_lease(
                    self.id,
                    need,
                    is_cancelled=lambda: self.gate.flags()[1],
                    is_paused=lambda: self.gate.flags()[0],
                )
            except QuotaExceeded as exc:
                raise InsufficientSpaceError(exc.args[0]) from exc
            except LeaseCancelled as exc:
                raise JobCancelled() from exc
            except LeasePaused:
                continue
            self._has_lease = True

    def _progress_update(self, done: int, total: int, phase: str | None = None) -> None:
        with self._lock:
            self._progress = done
            self._total = total
            if phase:
                self._phase = phase

    def _execute(self) -> None:
        os.makedirs(self.dir, exist_ok=True)
        stats = self.plan()
        if stats.peak_bytes > self.quota.capacity:
            raise InsufficientSpaceError(
                f"空间不足：本单单独运行需要 {stats.peak_bytes} 字节，"
                f"额度只有 {self.quota.capacity} 字节"
            )
        self._checkpoint()
        runs = self._spill_runs(stats)
        if self.config.pause_before_merge:
            with self._lock:
                if self._state == JOB_RUNNING:
                    self._state = JOB_PAUSED
                    self._message = "归并前已暂停"
            self.gate.pause()
        self._checkpoint()
        self._merge(runs, stats)

    # -- spill ---------------------------------------------------------
    def _spill_runs(self, stats: ScanStats) -> list[str]:
        rows: list[ParsedRow] = []
        runs: list[str] = []
        consumed = 0
        self._progress_update(0, stats.rows, PHASE_SPILL)
        for row in iter_rows(self.config.source_path, stats.fmt):
            rows.append(row)
            consumed += 1
            if len(rows) >= self.config.buffer_rows:
                self._checkpoint()
                runs.append(self._write_run(rows, len(runs)))
                rows = []
                self._progress_update(consumed, stats.rows, PHASE_SPILL)
                if self.gate.flags()[0]:
                    # Give the writer lease back promptly on pause instead of
                    # holding it until the next checkpoint re-acquires it.
                    self._drop_lease()
        if rows:
            self._checkpoint()
            runs.append(self._write_run(rows, len(runs)))
            if self.gate.flags()[0]:
                self._drop_lease()
        self._progress_update(stats.rows, stats.rows, PHASE_SPILL)
        return runs

    def _write_run(self, rows: list[ParsedRow], index: int) -> str:
        rows.sort(key=lambda row: sort_key(row.account, row.seq))
        path = os.path.join(self.dir, f"run-{index:05d}.bin")
        size = 0
        try:
            with open(path, "wb") as handle:
                for row in rows:
                    size += write_run_record(handle, row.seq, row.account, row.raw)
        except OSError as exc:
            raise WriteFailureError(f"写排序段失败：{exc}") from exc
        self._charge(size)
        return path

    # -- merge ---------------------------------------------------------
    def _merge(self, runs: list[str], stats: ScanStats) -> None:
        fan_in = max(2, self.config.fan_in)
        fault = WriteFault(self.config.write_fault_after)
        merged = list(runs)
        level = 0
        while len(merged) > fan_in:
            merged = self._merge_pass(merged, fan_in, level)
            level += 1
            self._checkpoint()
        self._checkpoint()
        self._final_merge(merged, stats, fault)

    def _merge_pass(self, runs: list[str], fan_in: int, level: int) -> list[str]:
        # Intermediate merges are not part of the fault-injection contract:
        # the page asks the merge phase to fail, and that is simulated while
        # the final result is written.  Real I/O errors still surface.
        outputs: list[str] = []
        for start in range(0, len(runs), fan_in):
            group = runs[start : start + fan_in]
            out_path = os.path.join(self.dir, f"merge-l{level}-{start:05d}.bin")
            written = self._merge_into(group, out_path, None)
            self._charge(written)
            self._merge_spills += 1
            for path in group:
                self._delete(path)
            outputs.append(out_path)
            self._checkpoint()
        return outputs

    def _merge_streams(self, runs: list[str]):
        """Yield ``(account, raw)`` in (account, original sequence) order."""
        handles = []
        try:
            for path in runs:
                handles.append(open(path, "rb"))
            heap: list[tuple] = []
            for idx, handle in enumerate(handles):
                record = read_run_record(handle)
                if record is None:
                    continue
                seq, account, raw = record
                heapq.heappush(heap, (sort_key(account, seq), idx, account, raw))
            while heap:
                _key, idx, account, raw = heapq.heappop(heap)
                yield account, raw
                record = read_run_record(handles[idx])
                if record is not None:
                    seq, account2, raw2 = record
                    heapq.heappush(heap, (sort_key(account2, seq), idx, account2, raw2))
        finally:
            for handle in handles:
                handle.close()

    def _merge_into(self, runs: list[str], out_path: str, fault: WriteFault | None) -> int:
        written = 0
        try:
            with open(out_path, "wb") as out:
                for account, raw in self._merge_streams(runs):
                    payload = _encode_record(0, account, raw)
                    out.write(payload)
                    written += len(payload)
                    if fault is not None:
                        fault.note(len(payload))
        except SimulatedWriteError:
            # Not charged yet (charge happens on success), so remove it
            # without returning quota bytes.
            try:
                os.remove(out_path)
            except OSError:
                pass
            raise
        except OSError as exc:
            raise WriteFailureError(f"归并写盘失败：{exc}") from exc
        return written

    def _final_merge(self, runs: list[str], stats: ScanStats, fault: WriteFault) -> None:
        self._progress_update(0, stats.rows, PHASE_MERGE)
        rows_done = 0
        try:
            with open(self.part_path, "wb") as out:
                if stats.fmt.header_raw is not None:
                    payload = stats.fmt.header_raw + b"\n"
                    out.write(payload)
                    self._charge(len(payload))
                    fault.note(len(payload))
                for account, raw in self._merge_streams(runs):
                    self._checkpoint()
                    payload = raw + b"\n"
                    out.write(payload)
                    self._charge(len(payload))
                    fault.note(len(payload))
                    rows_done += 1
                    if rows_done % 8 == 0:
                        self._progress_update(rows_done, stats.rows, PHASE_MERGE)
                out.flush()
                os.fsync(out.fileno())
        except SimulatedWriteError:
            raise
        except OSError as exc:
            raise WriteFailureError(f"归并写盘失败：{exc}") from exc
        for path in runs:
            self._delete(path)
        self._set(_phase=PHASE_FINISH, _result_rows=rows_done)
        try:
            os.replace(self.part_path, self.result_path)
        except OSError as exc:
            raise WriteFailureError(f"结果落盘失败：{exc}") from exc
        # The finished result is the deliverable and stops being temp space.
        with self._lock:
            remaining = self._on_disk
        self._return_bytes(remaining)
        self._progress_update(rows_done, stats.rows, PHASE_FINISH)
        self._set(_state=JOB_DONE, _message="排序完成")
        self._drop_lease()
        self.gate.resume()


def _encode_record(seq: int, account: str, raw: bytes) -> bytes:
    account_bytes = account.encode("utf-8")
    payload = struct.pack(">QI", seq, len(account_bytes)) + account_bytes
    payload += struct.pack(">I", len(raw)) + raw
    return payload
