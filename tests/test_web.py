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
        self.assertEqual(self.client.get(f"/api/jobs/{ids[0]}/download").status_code, 409)
        quota = self.client.get("/api/state").json["quota"]
        self.assertEqual(quota["used"], 0)

    def test_two_submissions_after_failure_still_run(self):
        bad = self.submit_samples(["账单A.txt"], fault_after=10)
        (bad_job,) = self.wait_state(bad)[0]
        self.assertEqual(bad_job["state"], "failed")
        good = self.submit_samples(["账单A.txt", "账单B.txt"])
        jobs, state = self.wait_state(set(bad) | set(good))
        by_id = {job["id"]: job for job in jobs}
        self.assertEqual(by_id[bad[0]]["state"], "failed")
        for job_id in good:
            self.assertEqual(by_id[job_id]["state"], "done", by_id[job_id]["message"])
        self.assertEqual(state["quota"]["used"], 0)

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


if __name__ == "__main__":
    unittest.main()
