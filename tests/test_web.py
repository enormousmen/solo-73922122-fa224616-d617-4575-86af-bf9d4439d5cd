"""HTTP-level tests against the Flask app (in-process test client)."""

from __future__ import annotations

import io
import os
import shutil
import tempfile
import time
import unittest

from app.core.samples import sample_a


class WebTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="sorter-web-")
        os.environ["SORTER_WORKDIR"] = self.tmp
        self.addCleanup(lambda: shutil.rmtree(self.tmp, ignore_errors=True))
        # serve.manager is built at import time; rebuild for an isolated dir.
        import importlib
        import app.serve as serve

        importlib.reload(serve)
        self.serve = serve
        self.app = serve.create_app()
        self.client = self.app.test_client()

    def wait_state(self, ids, wanted=("done", "failed", "cancelled"), timeout=20):
        deadline = time.time() + timeout
        while time.time() < deadline:
            state = self.client.get("/api/state").json
            jobs = [j for j in state["jobs"] if j["id"] in ids]
            if jobs and all(j["state"] in wanted for j in jobs):
                return jobs, state
            time.sleep(0.03)
        return jobs, state

    def submit_samples(self, names, **extra):
        payload = {"samples": names}
        payload.update(extra)
        res = self.client.post("/api/jobs", json=payload)
        self.assertEqual(res.status_code, 201, res.json)
        return [job["id"] for job in res.json["jobs"]]

    def test_two_samples_complete_and_download(self):
        ids = self.submit_samples(["账单A.txt", "账单B.txt"])
        jobs, state = self.wait_state(ids)
        for job in jobs:
            self.assertEqual(job["state"], "done", job["message"])
            self.assertEqual(job["stats"]["run_count"], 2)
            dl = self.client.get(f"/api/jobs/{job['id']}/download")
            self.assertEqual(dl.status_code, 200)
            text = dl.data.decode("utf-8")
            dl.close()
            accounts = [line.split("\t")[0] for line in text.splitlines()[1:]]
            self.assertEqual(accounts, sorted(accounts))
        self.assertEqual(state["quota"]["used"], 0)

    def test_quota_for_one_at_a_time(self):
        # Discover the peaks through the API, then shrink the quota.
        state = self.client.get("/api/state").json
        peaks = []
        for name in ("账单A.txt", "账单B.txt"):
            ids = self.submit_samples([name])
            (job,) = self.wait_state(ids)[0]
            peaks.append(job["stats"]["peak_bytes"])
            self.client.delete(f"/api/jobs/{ids[0]}")
        quota = max(peaks)
        res = self.client.post("/api/quota", json={"quota": quota})
        self.assertEqual(res.status_code, 200)
        ids = self.submit_samples(["账单A.txt", "账单B.txt"])
        jobs, state = self.wait_state(ids)
        self.assertEqual([j["state"] for j in jobs], ["done", "done"])
        self.assertEqual(state["quota"]["used"], 0)

    def test_insufficient_space(self):
        ids = self.submit_samples(["账单A.txt"])
        (job,) = self.wait_state(ids)[0]
        peak = job["stats"]["peak_bytes"]
        self.client.delete(f"/api/jobs/{ids[0]}")
        self.client.post("/api/quota", json={"quota": peak - 1})
        ids = self.submit_samples(["账单A.txt"])
        (job,) = self.wait_state(ids)[0]
        self.assertEqual(job["state"], "failed")
        self.assertEqual(job["error_type"], "insufficient_space")
        self.assertEqual(self.client.get(f"/api/jobs/{ids[0]}/download").status_code, 409)

    def test_pause_blocks_merge_and_resume_completes(self):
        ids = self.submit_samples(["账单B.txt"])
        # Pause as soon as possible; the sample is tiny, so retry quickly.
        paused = False
        for _ in range(50):
            res = self.client.post(f"/api/jobs/{ids[0]}/pause")
            if res.json.get("paused"):
                paused = True
                break
            state = self.client.get("/api/state").json
            if state["jobs"][0]["state"] in ("done", "failed"):
                break
            time.sleep(0.01)
        if paused:
            self.assertEqual(self.client.get("/api/state").json["jobs"][0]["state"], "paused")
            res = self.client.post(f"/api/jobs/{ids[0]}/resume")
            self.assertTrue(res.json["resumed"])
        jobs, _ = self.wait_state(ids)
        self.assertEqual(jobs[0]["state"], "done")

    def test_merge_write_fault_via_api(self):
        ids = self.submit_samples(["账单A.txt"], fault_after=20)
        (job,) = self.wait_state(ids)[0]
        self.assertEqual(job["state"], "failed")
        self.assertEqual(job["error_type"], "merge_write_failed")
        # The finished-result download still refuses a failed job.
        self.assertEqual(self.client.get(f"/api/jobs/{ids[0]}/download").status_code, 409)
        # A remnant is retained on site and charged against the quota.
        remnant = job["remnant"]
        self.assertEqual(remnant["state"], "retained")
        self.assertGreater(remnant["bytes_on_disk"], 0)
        quota = self.client.get("/api/state").json["quota"]
        self.assertEqual(quota["used"], remnant["bytes_on_disk"])
        # Remnant download serves the exact on-disk bytes.
        dl = self.client.get(f"/api/jobs/{ids[0]}/remnant")
        self.assertEqual(dl.status_code, 200)
        self.assertEqual(len(dl.data), remnant["bytes_on_disk"])
        self.assertEqual(dl.headers["X-Remnant-Bytes"], str(remnant["bytes_on_disk"]))
        dl.close()
        # Deleting the job reclaims the remnant and returns the quota.
        self.assertEqual(
            self.client.delete(f"/api/jobs/{ids[0]}").status_code, 200
        )
        self.assertEqual(self.client.get("/api/state").json["quota"]["used"], 0)

    def test_two_submissions_after_failure_still_run(self):
        bad = self.submit_samples(["账单A.txt"], fault_after=10)
        (bad_job,) = self.wait_state(bad)[0]
        self.assertEqual(bad_job["state"], "failed")
        self.assertEqual(bad_job["remnant"]["state"], "retained")
        remnant_bytes = bad_job["remnant"]["bytes_on_disk"]
        self.assertGreater(remnant_bytes, 0)
        good = self.submit_samples(["账单A.txt", "账单B.txt"])
        jobs, state = self.wait_state(set(bad) | set(good))
        by_id = {job["id"]: job for job in jobs}
        self.assertEqual(by_id[bad[0]]["state"], "failed")
        for job_id in good:
            self.assertEqual(by_id[job_id]["state"], "done", by_id[job_id]["message"])
        # The healthy jobs always complete and free everything they used.
        # The failed job's remnant is either still retained (nothing queued
        # on it) or auto-reclaimed to make room; both are valid outcomes.
        remnant = by_id[bad[0]]["remnant"]
        self.assertIn(remnant["state"], ("retained", "reclaimed"))
        if remnant["state"] == "retained":
            self.assertEqual(state["quota"]["used"], remnant_bytes)
        else:
            self.assertEqual(state["quota"]["used"], 0)
        # Removing the failed job leaves the quota at zero in either case.
        self.assertEqual(self.client.delete(f"/api/jobs/{bad[0]}").status_code, 200)
        self.assertEqual(self.client.get("/api/state").json["quota"]["used"], 0)

    def test_upload_and_validation(self):
        data = sample_a().encode()
        res = self.client.post(
            "/api/jobs",
            data={"file": (io.BytesIO(data), "上传账单.txt")},
            content_type="multipart/form-data",
        )
        self.assertEqual(res.status_code, 201)
        job_id = res.json["jobs"][0]["id"]
        jobs, _ = self.wait_state([job_id])
        self.assertEqual(jobs[0]["state"], "done")
        bad = self.client.post("/api/jobs", json={"samples": ["不存在.txt"]})
        self.assertEqual(bad.status_code, 400)
        empty = self.client.post(
            "/api/jobs",
            data={"file": (io.BytesIO(b""), "empty.txt")},
            content_type="multipart/form-data",
        )
        self.assertEqual(empty.status_code, 400)

    def test_reconcile_two_finished_statements(self):
        ids = self.submit_samples(["账单A.txt", "账单B.txt"])
        self.wait_state(ids)
        res = self.client.get(f"/api/reconcile?left={ids[0]}&right={ids[1]}")
        self.assertEqual(res.status_code, 200)
        report = res.json
        self.assertEqual(report["left_rows"], 40)
        self.assertEqual(report["right_rows"], 42)
        self.assertGreater(report["matched"], 0)
        self.assertEqual(
            report["matched"] + report["left_only"] + report["right_only"],
            report["account_count"],
        )
        self.assertEqual(self.client.get("/api/reconcile").status_code, 400)

    def test_three_samples_rejected(self):
        res = self.client.post("/api/jobs", json={"samples": ["账单A.txt"] * 3})
        self.assertEqual(res.status_code, 400)

    def test_remnant_download_and_409_states(self):
        ids = self.submit_samples(["账单A.txt"], fault_after=200)
        (job,) = self.wait_state(ids)[0]
        self.assertEqual(job["state"], "failed")
        remnant = job["remnant"]
        self.assertEqual(remnant["state"], "retained")
        # Exact original bytes, served as an attachment, never transcoded.
        res = self.client.get(f"/api/jobs/{ids[0]}/remnant")
        self.assertEqual(res.status_code, 200)
        self.assertEqual(res.mimetype, "application/octet-stream")
        self.assertIn("attachment", res.headers.get("Content-Disposition", ""))
        self.assertEqual(len(res.data), remnant["bytes_on_disk"])
        res.close()

        # A finished job has no remnant endpoint payload.
        good = self.submit_samples(["账单B.txt"])
        (good_job,) = self.wait_state(good)[0]
        self.assertEqual(good_job["state"], "done")
        self.assertIsNone(good_job["remnant"])
        self.assertEqual(
            self.client.get(f"/api/jobs/{good[0]}/remnant").status_code, 409
        )
        # Unknown job -> 404.
        self.assertEqual(
            self.client.get("/api/jobs/doesnotexist/remnant").status_code, 404
        )

    def test_remnant_auto_reclaim_frees_queued_job_over_http(self):
        # Deterministic timeline over HTTP: pause B before its merge so it
        # holds spill bytes, then let A fail and retain a remnant.  Shrink
        # the quota to B's peak and resume B: it cannot fit beside the
        # remnant, so the wait loop auto-reclaims and B completes.
        probe = self.submit_samples(["账单B.txt"])
        (probe_job,) = self.wait_state(probe)[0]
        peak = probe_job["stats"]["peak_bytes"]
        self.client.delete(f"/api/jobs/{probe[0]}")

        healthy_id = self.submit_samples(["账单B.txt"])[0]
        paused = False
        for _ in range(50):
            res = self.client.post(f"/api/jobs/{healthy_id}/pause")
            if res.json.get("paused"):
                paused = True
                break
            state = self.client.get("/api/state").json
            if state["jobs"][0]["state"] in ("done", "failed"):
                break
            time.sleep(0.01)
        if not paused:  # pragma: no cover - timing safety net
            self.skipTest("could not pause the healthy job in time")
        self.assertEqual(
            self.client.get("/api/state").json["jobs"][0]["state"], "paused"
        )

        faulty_id = self.submit_samples(["账单A.txt"], fault_after=200)[0]
        jobs, _ = self.wait_state([faulty_id])
        faulty = next(j for j in jobs if j["id"] == faulty_id)
        self.assertEqual(faulty["state"], "failed")
        self.assertEqual(faulty["remnant"]["state"], "retained")

        self.client.post("/api/quota", json={"quota": peak})
        self.client.post(f"/api/jobs/{healthy_id}/resume")
        jobs, state = self.wait_state([faulty_id, healthy_id])
        by_id = {j["id"]: j for j in jobs}
        self.assertEqual(by_id[healthy_id]["state"], "done")
        # The remnant was auto-reclaimed to let the blocked job start.
        remnant = by_id[faulty_id]["remnant"]
        self.assertEqual(remnant["state"], "reclaimed")
        self.assertIn("自动回收", remnant["reason"])
        # Downloading a reclaimed remnant is a 409 with the reason.
        gone = self.client.get(f"/api/jobs/{faulty_id}/remnant")
        self.assertEqual(gone.status_code, 409)
        self.assertEqual(gone.json["error_type"], "remnant_reclaimed")
        self.assertEqual(state["quota"]["used"], 0)
        # Reconciliation and result downloads still only use successful jobs.
        dl = self.client.get(f"/api/jobs/{healthy_id}/download")
        self.assertEqual(dl.status_code, 200)
        dl.close()

    def test_remnant_delete_failure_returns_409_and_keeps_quota(self):
        import os as _os

        ids = self.submit_samples(["账单A.txt"], fault_after=200)
        (job,) = self.wait_state(ids)[0]
        remnant_dir = self.serve.manager.remnants.dir
        before = self.client.get("/api/state").json["quota"]["used"]
        self.assertGreater(before, 0)
        _os.chmod(remnant_dir, 0o500)
        try:
            res = self.client.delete(f"/api/jobs/{ids[0]}")
            self.assertEqual(res.status_code, 409)
            self.assertEqual(res.json["error_type"], "remnant_delete_failed")
        finally:
            _os.chmod(remnant_dir, 0o700)
        # Quota stays charged because the delete did not succeed.
        self.assertEqual(self.client.get("/api/state").json["quota"]["used"], before)
        # The page snapshot now carries the failure reason.
        refreshed = self.client.get(f"/api/jobs/{ids[0]}").json
        self.assertEqual(refreshed["remnant"]["state"], "delete_failed")
        # Once the file can be removed again, deletion succeeds and frees it.
        self.assertEqual(self.client.delete(f"/api/jobs/{ids[0]}").status_code, 200)
        self.assertEqual(self.client.get("/api/state").json["quota"]["used"], 0)


if __name__ == "__main__":
    unittest.main()
