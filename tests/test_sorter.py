"""Tests for the sorter: ordering, quota contention, pause/resume, failures."""

from __future__ import annotations

import os
import tempfile
import time
import unittest

from app.core.manager import Manager
from app.core.parser import read_format, scan_statement
from app.core.samples import sample_a, sample_b, samples


def wait_for(predicate, timeout=15.0, interval=0.02):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    return predicate()


def accounts_of(path):
    fmt = read_format(path)
    with open(path, "rb") as handle:
        lines = handle.read().decode("utf-8").splitlines()
    skip = 1 if fmt.has_header else 0
    return [line.split("\t")[0].split(",")[0] for line in lines[skip:]]


def expected_accounts(text):
    tmp = tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False, encoding="utf-8")
    tmp.write(text)
    tmp.close()
    try:
        fmt = read_format(tmp.name)
        lines = text.splitlines()
        skip = 1 if fmt.has_header else 0
        rows = [line.split("\t")[0] for line in lines[skip:]]
        return sorted(rows)
    finally:
        os.unlink(tmp.name)


class SorterTestBase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="sorter-test-")
        self.addCleanup(lambda: __import__("shutil").rmtree(self.tmp, ignore_errors=True))

    def manager(self, quota):
        return Manager(self.tmp, quota)

    def write(self, name, text):
        path = os.path.join(self.tmp, name)
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(text)
        return path

    def peak(self, text, name="probe.txt"):
        return scan_statement(self.write(name, text)).peak_bytes

    def run_pair(self, manager, texts):
        jobs = [manager.create_job(name, text.encode()) for name, text in texts]
        for job in jobs:
            job.start()
        for job in jobs:
            job.wait(30)
        return jobs


class OrderingTests(SorterTestBase):
    def test_samples_are_unordered_and_long_enough(self):
        for text in samples().values():
            self.assertGreater(len(text.strip().splitlines()), 32)
        a = sample_a().splitlines()[1:]
        self.assertNotEqual([line.split("\t")[0] for line in a],
                            sorted(line.split("\t")[0] for line in a))

    def test_sorted_output_groups_accounts_and_keeps_line_order(self):
        manager = self.manager(64 * 1024)
        text = sample_a()
        (job,) = self.run_pair(manager, [("a.txt", text)])
        self.assertEqual(job.state, "done", job.snapshot()["message"])
        with open(job.result_path, encoding="utf-8") as handle:
            out = handle.read().splitlines()
        self.assertEqual(out[0].split("\t")[0], "账号")
        rows = out[1:]
        accounts = [row.split("\t")[0] for row in rows]
        self.assertEqual(accounts, sorted(accounts))
        # Original relative order within one account is preserved.
        source = [line.split("\t") for line in text.splitlines()[1:]]
        for account in set(accounts):
            original = [f[3] for f in source if f[0] == account]
            produced = [row.split("\t")[3] for row in rows if row.split("\t")[0] == account]
            self.assertEqual(original, produced)

    def test_at_most_32_rows_per_run(self):
        manager = self.manager(256 * 1024)
        text = sample_b()
        (job,) = self.run_pair(manager, [("b.txt", text)])
        self.assertEqual(job.state, "done")
        self.assertEqual(job.snapshot()["stats"]["run_count"], 2)
        self.assertGreater(len(text.strip().splitlines()) - 1, 32)

    def test_headerless_and_numeric_accounts(self):
        rows = [f"{n}\tbill-{i}" for i, n in enumerate([10, 2, 33, 2, 100, 1])]
        manager = self.manager(64 * 1024)
        (job,) = self.run_pair(manager, [("n.txt", "\n".join(rows) + "\n")])
        self.assertEqual(job.state, "done")
        with open(job.result_path, encoding="utf-8") as handle:
            out = [line.split("\t")[0] for line in handle.read().splitlines()]
        self.assertEqual(out, sorted(out))
        self.assertEqual(out.count("2"), 2)

    def test_too_many_runs_uses_multipass_merge(self):
        rows = ["账号\t金额"] + [f"A{1000 - i}\t{i}" for i in range(40 * 32)]
        path = self.write("big.txt", "\n".join(rows) + "\n")
        stats = scan_statement(path)
        self.assertGreater(stats.run_count, 32)
        self.assertGreater(stats.merge_levels, 0)
        manager = self.manager(stats.peak_bytes + 1024)
        (job,) = self.run_pair(manager, [("big.txt", "\n".join(rows) + "\n")])
        self.assertEqual(job.state, "done", job.snapshot()["message"])
        self.assertGreater(job.snapshot()["merge_spills"], 0)


class QuotaTests(SorterTestBase):
    def test_two_samples_finish_with_quota_for_one_at_a_time(self):
        texts = list(samples().items())
        quota = max(self.peak(text, f"p{i}.txt") for i, (_, text) in enumerate(texts))
        manager = self.manager(quota)
        jobs = self.run_pair(manager, texts)
        for job in jobs:
            self.assertEqual(job.state, "done", job.snapshot()["message"])
            self.assertEqual(accounts_of(job.result_path),
                             expected_accounts(texts[jobs.index(job)][1]))
        self.assertEqual(manager.quota.used, 0)

    def test_single_statement_too_big_reports_insufficient_space(self):
        text = sample_a()
        peak = self.peak(text)
        manager = self.manager(peak - 1)
        (job,) = self.run_pair(manager, [("a.txt", text)])
        self.assertEqual(job.state, "failed")
        self.assertEqual(job.snapshot()["error_type"], "insufficient_space")
        self.assertFalse(os.path.exists(job.result_path))
        self.assertEqual(manager.quota.used, 0)
        # No leftovers in the job directory except the retained upload.
        self.assertFalse(os.path.exists(job.part_path))

    def test_paused_job_lets_other_statement_finish(self):
        texts = list(samples().items())
        stats_a = scan_statement(self.write("qa.txt", texts[0][1]))
        stats_b = scan_statement(self.write("qb.txt", texts[1][1]))
        # Enough for B's whole peak on top of A's retained spill bytes, so B
        # can finish while A sits paused before its merge.
        manager = self.manager(stats_a.spill_bytes + stats_b.peak_bytes)
        a = manager.create_job("A", texts[0][1].encode())
        b = manager.create_job("B", texts[1][1].encode())
        a.config.pause_before_merge = True
        a.start()
        b.start()
        self.assertTrue(wait_for(lambda: a.state == "paused"), "A should pause")
        # B must complete while A sits paused holding its spill bytes.
        self.assertTrue(wait_for(lambda: b.state == "done", timeout=15), b.snapshot())
        self.assertEqual(accounts_of(b.result_path), expected_accounts(texts[1][1]))
        self.assertEqual(a.state, "paused")
        a.resume()
        self.assertTrue(wait_for(lambda: a.state == "done", timeout=15), a.snapshot())
        self.assertEqual(accounts_of(a.result_path), expected_accounts(texts[0][1]))
        self.assertEqual(manager.quota.used, 0)

    def test_paused_job_that_does_not_fit_waits_until_resume(self):
        texts = list(samples().items())
        quota = max(self.peak(text, f"r{i}.txt") for i, (_, text) in enumerate(texts))
        manager = self.manager(quota)
        a = manager.create_job("A", texts[0][1].encode())
        a.config.pause_before_merge = True
        a.start()
        self.assertTrue(wait_for(lambda: a.state == "paused"))
        b = manager.create_job("B", texts[1][1].encode())
        b.start()
        # B cannot fit next to A's retained spill, so it keeps waiting; it is
        # not failed or wedged, and finishes as soon as A releases its bytes.
        time.sleep(0.4)
        self.assertIn(b.state, ("running", "pending"))
        self.assertNotEqual(b.state, "failed")
        a.resume()
        self.assertTrue(wait_for(lambda: a.state == "done", timeout=15))
        self.assertTrue(wait_for(lambda: b.state == "done", timeout=15), b.snapshot())
        self.assertEqual(manager.quota.used, 0)

    def test_cancel_returns_space_to_waiting_statement(self):
        texts = list(samples().items())
        quota = max(self.peak(text, f"s{i}.txt") for i, (_, text) in enumerate(texts))
        manager = self.manager(quota)
        a = manager.create_job("A", texts[0][1].encode())
        b = manager.create_job("B", texts[1][1].encode())
        a.config.pause_before_merge = True
        a.start()
        self.assertTrue(wait_for(lambda: a.state == "paused"))
        b.start()
        time.sleep(0.2)
        self.assertNotEqual(b.state, "done")  # cannot fit beside A's spill
        a.cancel()
        self.assertTrue(wait_for(lambda: b.state == "done", timeout=15), b.snapshot())
        self.assertEqual(b.snapshot()["result_rows"], 42)
        self.assertFalse(os.path.exists(a.dir))
        self.assertFalse(os.path.exists(a.result_path))
        self.assertEqual(manager.quota.used, 0)

    def test_explicit_pause_and_resume_endpoint_state(self):
        text = "\n".join(["账号\t金额"] + [f"A{i % 7}\t{i}" for i in range(200)]) + "\n"
        manager = self.manager(self.peak(text) * 4)
        a = manager.create_job("A", text.encode())
        b = manager.create_job("B", sample_b().encode())
        a.config.pause_before_merge = True
        a.start()
        b.start()
        self.assertTrue(wait_for(lambda: a.state == "paused"))
        self.assertTrue(wait_for(lambda: b.state == "done"))
        a.resume()
        self.assertTrue(wait_for(lambda: a.state == "done"))


class FailureTests(SorterTestBase):
    def test_merge_write_fault_releases_space_and_leaves_no_download(self):
        # Deterministic timeline: the healthy statement pauses before its
        # merge holding its spill bytes, so the faulty one can still run and
        # fail.  The quota is then shrunk so the paused statement cannot fit
        # beside the retained remnant; resuming it forces the wait loop to
        # auto-reclaim the remnant and start.
        stats_a = scan_statement(self.write("fa.txt", sample_a()))
        stats_b = scan_statement(self.write("hb.txt", sample_b()))
        manager = self.manager(stats_a.peak_bytes + stats_b.peak_bytes)
        healthy = manager.create_job("healthy", sample_b().encode())
        healthy.config.pause_before_merge = True
        faulty = manager.create_job("faulty", sample_a().encode(),
                                    write_fault_after=100)
        healthy.start()
        self.assertTrue(wait_for(lambda: healthy.state == "paused"))
        faulty.start()
        self.assertTrue(wait_for(lambda: faulty.state == "failed", timeout=15),
                        faulty.snapshot())
        self.assertEqual(faulty.snapshot()["error_type"], "merge_write_failed")
        self.assertFalse(os.path.exists(faulty.result_path))
        remnant = faulty.snapshot()["remnant"]
        self.assertEqual(remnant["state"], "retained")
        self.assertEqual(manager.quota.used,
                         healthy._on_disk + remnant["bytes_on_disk"])

        # Shrink to the healthy statement's own peak: alongside the remnant
        # it no longer fits, so resuming must trigger the auto-reclaim.
        manager.quota.set_capacity(stats_b.peak_bytes)
        self.assertLess(manager.quota.free, healthy._need())
        healthy.resume()
        self.assertTrue(wait_for(lambda: healthy.state == "done", timeout=20),
                        healthy.snapshot())
        self.assertEqual(
            faulty.snapshot()["remnant"]["state"], "reclaimed",
            faulty.snapshot()["remnant"],
        )
        self.assertIn("自动回收", faulty.snapshot()["remnant"]["reason"])
        self.assertEqual(accounts_of(healthy.result_path),
                         expected_accounts(sample_b()))
        self.assertEqual(manager.quota.used, 0)

    def test_remnant_is_kept_when_no_queued_job_needs_the_space(self):
        # With room for the healthy job to finish entirely on its own, it
        # completes without ever being blocked, so nothing is queued on the
        # remnant and it stays on site and charged until manually deleted.
        manager = self.manager(256 * 1024)
        faulty = manager.create_job("faulty", sample_a().encode(),
                                    write_fault_after=100)
        healthy = manager.create_job("healthy", sample_b().encode())
        faulty.start()
        healthy.start()
        self.assertTrue(wait_for(lambda: faulty.state == "failed"))
        self.assertTrue(wait_for(lambda: healthy.state == "done"))
        remnant = faulty.snapshot()["remnant"]
        self.assertEqual(remnant["state"], "retained")
        self.assertEqual(manager.quota.used, remnant["bytes_on_disk"])
        # Manual deletion returns the bytes.
        self.assertTrue(manager.remove(faulty.id))
        self.assertEqual(manager.quota.used, 0)

    def test_real_disk_write_failure_is_reported_and_cleaned(self):
        from unittest import mock
        from app.core import sorter as sorter_mod

        manager = self.manager(256 * 1024)
        job = manager.create_job("io", sample_a().encode())
        real_open = open
        calls = {"n": 0}

        def flaky_open(path, mode="r", *args, **kwargs):
            if "b" in mode and "w" in mode and job.id in str(path):
                calls["n"] += 1
                if calls["n"] >= 2:
                    raise OSError(28, "No space left on device")
            return real_open(path, mode, *args, **kwargs)

        with mock.patch.object(
            sorter_mod, "open", flaky_open, create=True
        ), mock.patch(
            "builtins.open", flaky_open
        ):
            job.start()
            job.wait(20)
        self.assertEqual(job.state, "failed", job.snapshot())
        self.assertEqual(job.snapshot()["error_type"], "write_failed")
        self.assertFalse(os.path.exists(job.result_path))
        self.assertEqual(manager.quota.used, 0)


if __name__ == "__main__":
    unittest.main()
