"""Tests for on-site merge-failure remnants and their auto-reclaim."""

from __future__ import annotations

import os
import shutil
import tempfile
import time
import unittest
from unittest import mock

from app.core.manager import Manager, RemnantDeleteError
from app.core.parser import scan_statement
from app.core.remnant import MAX_REMNANT_BYTES
from app.core.samples import sample_a, sample_b


def wait_for(predicate, timeout=15.0, interval=0.02):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def write(path, data: bytes) -> str:
    with open(path, "wb") as handle:
        handle.write(data)
    return path


class RemnantTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="remnant-test-")
        self.addCleanup(lambda: shutil.rmtree(self.tmp, ignore_errors=True))

    def manager(self, quota):
        return Manager(self.tmp, quota)

    def peak_b(self) -> int:
        path = os.path.join(self.tmp, "probe-b.txt")
        write(path, sample_b().encode())
        value = scan_statement(path).peak_bytes
        os.remove(path)
        return value


class RetentionTests(RemnantTestBase):
    def test_failed_merge_keeps_remnant_charged_against_quota(self):
        manager = self.manager(64 * 1024)
        job = manager.create_job("faulty.txt", sample_a().encode(),
                                 write_fault_after=200)
        job.start()
        self.assertTrue(wait_for(lambda: job.state == "failed"), job.snapshot())
        self.assertEqual(job.snapshot()["error_type"], "merge_write_failed")
        remnant = job.snapshot()["remnant"]
        self.assertEqual(remnant["state"], "retained")
        self.assertGreater(remnant["bytes_on_disk"], 0)
        # The partial no longer lives in the job directory but in the store.
        self.assertFalse(os.path.exists(job.part_path))
        stored = os.listdir(manager.remnants.dir)
        self.assertEqual(len(stored), 1)
        path = os.path.join(manager.remnants.dir, stored[0])
        self.assertEqual(os.path.getsize(path), remnant["bytes_on_disk"])
        # The remnant's on-disk bytes are exactly the quota's used bytes.
        self.assertEqual(manager.quota.used, remnant["bytes_on_disk"])
        # Download returns the exact on-disk bytes, including the unfinished
        # final line (no trailing newline is synthesised).
        data = manager.remnants.read_bytes(remnant["id"])
        with open(path, "rb") as handle:
            self.assertEqual(data, handle.read())

    def test_only_most_recent_remnant_is_kept(self):
        manager = self.manager(64 * 1024)
        first = manager.create_job("first.txt", sample_a().encode(),
                                   write_fault_after=200)
        first.start()
        self.assertTrue(wait_for(lambda: first.state == "failed"))
        first_id = first.snapshot()["remnant"]["id"]

        second = manager.create_job("second.txt", sample_a().encode(),
                                    write_fault_after=80)
        second.start()
        self.assertTrue(wait_for(lambda: second.state == "failed"))
        # Exactly one file on site; the older record explains why it is gone.
        self.assertEqual(len(os.listdir(manager.remnants.dir)), 1)
        old = first.snapshot()["remnant"]
        self.assertEqual(old["state"], "reclaimed")
        self.assertIn("替换", old["reason"])
        self.assertIsNone(manager.remnants.read_bytes(first_id))
        current = second.snapshot()["remnant"]
        self.assertEqual(current["state"], "retained")
        self.assertIsNotNone(manager.remnants.read_bytes(current["id"]))
        self.assertEqual(manager.quota.used, current["bytes_on_disk"])

    def test_remnant_is_capped_to_last_64kib_keeping_final_line(self):
        # Rows long enough that the partial result far exceeds the cap.
        rows = ["账号\t金额"] + [
            f"A{i % 9}\t" + ("X" * 200) + f"\t流水-{i}" for i in range(4000)
        ]
        payload = ("\n".join(rows) + "\n").encode()
        manager = self.manager(8 * 1024 * 1024)
        # Fail very late so the partial result is well over 64 KiB.
        job = manager.create_job("big.txt", payload,
                                 write_fault_after=400 * 1024)
        job.start()
        self.assertTrue(wait_for(lambda: job.state == "failed"), job.snapshot())
        remnant = job.snapshot()["remnant"]
        self.assertEqual(remnant["state"], "retained")
        self.assertGreater(remnant["original_bytes"], MAX_REMNANT_BYTES)
        self.assertEqual(remnant["bytes_on_disk"], MAX_REMNANT_BYTES)
        self.assertTrue(remnant["truncated"])
        data = manager.remnants.read_bytes(remnant["id"])
        self.assertEqual(len(data), MAX_REMNANT_BYTES)
        # The tail is kept, so the unfinished last written line is present
        # verbatim and the retained bytes are genuine original bytes.
        self.assertIn(b"X" * 200, data[-4096:])
        stored = os.path.join(manager.remnants.dir, os.listdir(manager.remnants.dir)[0])
        with open(stored, "rb") as handle:
            self.assertEqual(data, handle.read())
        self.assertEqual(manager.quota.used, MAX_REMNANT_BYTES)

    def test_remnant_under_cap_is_kept_whole(self):
        manager = self.manager(64 * 1024)
        job = manager.create_job("small.txt", sample_a().encode(),
                                 write_fault_after=60)
        job.start()
        self.assertTrue(wait_for(lambda: job.state == "failed"))
        remnant = job.snapshot()["remnant"]
        self.assertLessEqual(remnant["original_bytes"], MAX_REMNANT_BYTES)
        self.assertFalse(remnant["truncated"])
        self.assertEqual(remnant["bytes_on_disk"], remnant["original_bytes"])


class ReclaimTests(RemnantTestBase):
    def test_queued_job_triggers_auto_reclaim_and_then_runs(self):
        # Deterministic: healthy pauses before merge holding spill; faulty
        # then fails and retains a remnant.  Shrinking the quota makes the
        # resumed healthy job unable to fit next to the remnant, so its wait
        # loop auto-reclaims the remnant and the job starts.
        path = os.path.join(self.tmp, "hb.txt")
        write(path, sample_b().encode())
        stats_b = scan_statement(path)
        path_a = os.path.join(self.tmp, "fa.txt")
        write(path_a, sample_a().encode())
        stats_a = scan_statement(path_a)
        manager = self.manager(stats_a.peak_bytes + stats_b.peak_bytes)

        healthy = manager.create_job("healthy.txt", sample_b().encode())
        healthy.config.pause_before_merge = True
        faulty = manager.create_job("faulty.txt", sample_a().encode(),
                                    write_fault_after=200)
        healthy.start()
        self.assertTrue(wait_for(lambda: healthy.state == "paused"))
        faulty.start()
        self.assertTrue(wait_for(lambda: faulty.state == "failed"))
        remnant = faulty.snapshot()["remnant"]
        self.assertEqual(remnant["state"], "retained")
        self.assertGreater(manager.quota.used, 0)

        manager.quota.set_capacity(stats_b.peak_bytes)
        self.assertLess(manager.quota.free, healthy._need())
        healthy.resume()
        self.assertTrue(wait_for(lambda: healthy.state == "done", timeout=20),
                        healthy.snapshot())
        reclaimed = faulty.snapshot()["remnant"]
        self.assertEqual(reclaimed["state"], "reclaimed")
        self.assertIn("自动回收", reclaimed["reason"])
        self.assertIn("healthy", reclaimed["reason"])
        self.assertEqual(os.listdir(manager.remnants.dir), [])
        self.assertEqual(manager.quota.used, 0)
        # The old remnant can no longer be downloaded.
        self.assertIsNone(manager.remnants.read_bytes(remnant["id"]))

    def test_reclaim_does_not_fire_when_remnant_would_not_make_job_fit(self):
        # Even the full quota is smaller than B's peak, so no amount of
        # remnant reclamation can help; the evidence must stay in place.
        peak_b = self.peak_b()
        manager = self.manager(64 * 1024)
        faulty = manager.create_job("faulty.txt", sample_a().encode(),
                                    write_fault_after=200)
        faulty.start()
        self.assertTrue(wait_for(lambda: faulty.state == "failed"))
        remnant_id = faulty.snapshot()["remnant"]["id"]

        manager.quota.set_capacity(peak_b - 1)
        blocked = manager.create_job("blocked.txt", sample_b().encode())
        blocked.start()
        self.assertTrue(wait_for(lambda: blocked.state == "failed", timeout=20))
        self.assertEqual(blocked.snapshot()["error_type"], "insufficient_space")
        # The remnant survived because reclaiming it still would not fit.
        self.assertIsNotNone(manager.remnants.read_bytes(remnant_id))
        self.assertEqual(faulty.snapshot()["remnant"]["state"], "retained")

    def test_failed_remnant_deletion_keeps_quota_and_reports_reason(self):
        manager = self.manager(64 * 1024)
        faulty = manager.create_job("faulty.txt", sample_a().encode(),
                                    write_fault_after=200)
        faulty.start()
        self.assertTrue(wait_for(lambda: faulty.state == "failed"))
        remnant = faulty.snapshot()["remnant"]
        charged = manager.quota.used
        self.assertEqual(charged, remnant["bytes_on_disk"])

        # Make the remnant file undeletable (directory becomes read-only).
        os.chmod(manager.remnants.dir, 0o500)
        try:
            with self.assertRaises(RemnantDeleteError):
                manager.remove(faulty.id)
        finally:
            os.chmod(manager.remnants.dir, 0o700)
        record = faulty.snapshot()["remnant"]
        self.assertEqual(record["state"], "delete_failed")
        self.assertIn("删除失败", record["reason"])
        # Quota is not returned when the delete did not succeed.
        self.assertEqual(manager.quota.used, charged)
        self.assertTrue(os.path.exists(
            os.path.join(manager.remnants.dir, os.listdir(manager.remnants.dir)[0])))

    def test_successful_manual_delete_returns_quota(self):
        manager = self.manager(64 * 1024)
        faulty = manager.create_job("faulty.txt", sample_a().encode(),
                                    write_fault_after=200)
        faulty.start()
        self.assertTrue(wait_for(lambda: faulty.state == "failed"))
        self.assertGreater(manager.quota.used, 0)
        self.assertTrue(manager.remove(faulty.id))
        self.assertEqual(manager.quota.used, 0)
        self.assertEqual(os.listdir(manager.remnants.dir), [])
        record = faulty.snapshot()["remnant"]
        self.assertEqual(record["state"], "reclaimed")

    def test_accepted_download_keeps_bytes_after_later_reclaim(self):
        path = os.path.join(self.tmp, "hb.txt")
        write(path, sample_b().encode())
        stats_b = scan_statement(path)
        path_a = os.path.join(self.tmp, "fa.txt")
        write(path_a, sample_a().encode())
        stats_a = scan_statement(path_a)
        manager = self.manager(stats_a.peak_bytes + stats_b.peak_bytes)

        healthy = manager.create_job("healthy.txt", sample_b().encode())
        healthy.config.pause_before_merge = True
        faulty = manager.create_job("faulty.txt", sample_a().encode(),
                                    write_fault_after=200)
        healthy.start()
        self.assertTrue(wait_for(lambda: healthy.state == "paused"))
        faulty.start()
        self.assertTrue(wait_for(lambda: faulty.state == "failed"))
        remnant = faulty.snapshot()["remnant"]
        # Acceptance happens before the resume that forces the reclaim.
        accepted = manager.remnants.read_bytes(remnant["id"])
        self.assertIsNotNone(accepted)

        manager.quota.set_capacity(stats_b.peak_bytes)
        healthy.resume()
        self.assertTrue(wait_for(lambda: healthy.state == "done", timeout=20))
        # The file is gone and new reads fail, but the accepted bytes are
        # untouched and the queued job did not wait on any browser.
        self.assertEqual(os.listdir(manager.remnants.dir), [])
        self.assertIsNone(manager.remnants.read_bytes(remnant["id"]))
        self.assertGreater(len(accepted), 0)
        self.assertEqual(manager.quota.used, 0)

    def test_torn_final_line_is_kept_without_trailing_newline(self):
        # A real ENOSPC can land mid-write: the last record reaches disk
        # only partially.  The remnant must keep those exact bytes, torn
        # final line and all, with no synthesised newline or transcoding.
        manager = self.manager(64 * 1024)
        job = manager.create_job("a.txt", sample_a().encode())
        real_open = open
        calls = {"n": 0}

        def torn_open(path, mode="r", *args, **kwargs):
            handle = real_open(path, mode, *args, **kwargs)
            if (
                isinstance(mode, str)
                and "b" in mode
                and "w" in mode
                and job.id in str(path)
                and "result.part" in str(path)
            ):
                class TornWriter:
                    def __init__(self, inner):
                        self.inner = inner

                    def write(self, data):
                        calls["n"] += 1
                        if calls["n"] == 6:
                            half = len(data) // 2
                            self.inner.write(data[:half])
                            self.inner.flush()
                            raise OSError(28, "No space left on device")
                        return self.inner.write(data)

                    def flush(self):
                        return self.inner.flush()

                    def fileno(self):
                        return self.inner.fileno()

                    def close(self):
                        return self.inner.close()

                    def __enter__(self):
                        return self

                    def __exit__(self, *exc):
                        return self.inner.close()

                return TornWriter(handle)
            return handle

        with mock.patch("builtins.open", torn_open):
            job.start()
            job.wait(20)
        self.assertEqual(job.state, "failed")
        self.assertEqual(job.snapshot()["error_type"], "write_failed")
        remnant = job.snapshot()["remnant"]
        self.assertEqual(remnant["state"], "retained")
        data = manager.remnants.read_bytes(remnant["id"])
        # The unfinished final line has no terminating newline, and the
        # bytes are exactly what hit the disk.
        self.assertFalse(data.endswith(b"\n"))
        stored = os.path.join(
            manager.remnants.dir, os.listdir(manager.remnants.dir)[0]
        )
        with open(stored, "rb") as handle:
            self.assertEqual(data, handle.read())
        self.assertEqual(manager.quota.used, remnant["bytes_on_disk"])

    def test_store_survives_copy_failure_without_charging_phantom_bytes(self):
        manager = self.manager(64 * 1024)
        job = manager.create_job("faulty.txt", sample_a().encode(),
                                 write_fault_after=200)

        def broken_copy_tail(self_store, src, dst, size):
            raise OSError("simulated remnant disk error")

        with mock.patch.object(
            type(manager.remnants), "_copy_tail", broken_copy_tail
        ):
            job.start()
            job.wait(20)
        self.assertEqual(job.state, "failed")
        record = job.snapshot()["remnant"]
        self.assertEqual(record["state"], "unavailable")
        self.assertIn("无法留存", record["reason"])
        # No remnant file, no charge; normal failure cleanup freed everything.
        self.assertEqual(os.listdir(manager.remnants.dir), [])
        self.assertEqual(manager.quota.used, 0)
        # The store is still usable for the next failure.
        next_job = manager.create_job("next.txt", sample_a().encode(),
                                      write_fault_after=100)
        next_job.start()
        self.assertTrue(wait_for(lambda: next_job.state == "failed"))
        self.assertEqual(next_job.snapshot()["remnant"]["state"], "retained")


if __name__ == "__main__":
    unittest.main()
