"""Flask web application for external-sorting settlement statements."""

from __future__ import annotations

import io
import os
import re

from flask import (
    Flask,
    jsonify,
    render_template,
    request,
    send_file,
)
from werkzeug.exceptions import RequestEntityTooLarge

from .core.errors import SettlementError
from .core.manager import (
    JobLimitError,
    JobNotFoundError,
    Manager,
    RemnantDeleteError,
)
from .core.parser import read_format
from .core.quota import QuotaExceeded
from .core.reconcile import reconcile
from .core.samples import samples

DEFAULT_QUOTA_BYTES = 4 * 1024
MIN_QUOTA_BYTES = 2 * 1024
MAX_QUOTA_BYTES = 64 * 1024 * 1024
MAX_UPLOAD_BYTES = 8 * 1024 * 1024

WORKDIR = os.environ.get("SORTER_WORKDIR", "/tmp/settlement-sorter")
QUOTA_BYTES = int(os.environ.get("SORTER_QUOTA_BYTES", DEFAULT_QUOTA_BYTES))

manager = Manager(WORKDIR, QUOTA_BYTES)


class BadRequest(ValueError):
    pass


def parse_quota(value) -> int:
    """Quota may be given in bytes or with a KiB/MiB suffix."""
    if value is None:
        raise BadRequest("缺少额度参数")
    text = str(value).strip().lower().replace(" ", "")
    match = re.fullmatch(r"(\d+(?:\.\d+)?)(b|kb|kib|mb|mib)?", text)
    if not match:
        raise BadRequest("额度格式无法识别，可用例如 64KiB 或 65536")
    number = float(match.group(1))
    unit = match.group(2) or "b"
    factor = {
        "b": 1,
        "kb": 1000,
        "kib": 1024,
        "mb": 1000 * 1000,
        "mib": 1024 * 1024,
    }[unit]
    return int(number * factor)


def _get(job_id):
    try:
        return manager.get(job_id)
    except JobNotFoundError:
        return None


def _download_name(original: str) -> str:
    base = os.path.basename(original) or "账单"
    stem, ext = os.path.splitext(base)
    return f"{stem}.sorted{ext or '.txt'}"


def create_app() -> Flask:
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 4 * MAX_UPLOAD_BYTES + 1024

    @app.errorhandler(RequestEntityTooLarge)
    def too_large(_exc):
        return jsonify({"error": "上传内容过大", "error_type": "too_large"}), 413

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/api/state")
    def state():
        return jsonify(manager.status())

    @app.post("/api/quota")
    def set_quota():
        payload = request.get_json(silent=True) or {}
        try:
            capacity = parse_quota(payload.get("quota", request.args.get("quota")))
        except BadRequest as exc:
            return jsonify({"error": str(exc)}), 400
        if not (MIN_QUOTA_BYTES <= capacity <= MAX_QUOTA_BYTES):
            return (
                jsonify(
                    {
                        "error": (
                            f"额度需在 {MIN_QUOTA_BYTES} 到 "
                            f"{MAX_QUOTA_BYTES} 字节之间"
                        )
                    }
                ),
                400,
            )
        try:
            manager.set_quota(capacity)
        except QuotaExceeded as exc:
            return jsonify({"error": str(exc), "error_type": "quota_busy"}), 409
        return jsonify(manager.status())

    @app.post("/api/jobs")
    def create_jobs():
        """Start one or two statements in a single submission."""
        write_fault_after = None
        raw_fault = request.form.get("fault_after") if request.files else None
        if raw_fault not in (None, ""):
            try:
                write_fault_after = int(raw_fault)
            except ValueError:
                return jsonify({"error": "fault_after 必须是整数字节数"}), 400

        if request.files:
            uploads = [
                (f.filename or "账单.txt", f.read())
                for f in request.files.getlist("file")
                if f.filename
            ]
        else:
            payload = request.get_json(silent=True) or {}
            names = payload.get("samples") or []
            if isinstance(names, str):
                names = [names]
            if "fault_after" in payload:
                try:
                    write_fault_after = int(payload["fault_after"])
                except (TypeError, ValueError):
                    return jsonify({"error": "fault_after 必须是整数字节数"}), 400
            catalogue = samples()
            uploads = []
            for name in names:
                if name not in catalogue:
                    return jsonify({"error": f"未知样例：{name}"}), 400
                uploads.append((name, catalogue[name].encode("utf-8")))
        if not uploads:
            return jsonify({"error": "没有提交任何账单"}), 400
        if len(uploads) > 2:
            return jsonify({"error": "一次最多提交两单"}), 400
        for name, data in uploads:
            if not data.strip():
                return jsonify({"error": f"{name} 是空文件"}), 400
            if len(data) > MAX_UPLOAD_BYTES:
                return jsonify({"error": f"{name} 超过单文件大小限制"}), 413

        created = []
        try:
            for index, (name, data) in enumerate(uploads):
                # A fault only makes sense on the first statement of a pair:
                # the second one stays healthy and demonstrates that a queued
                # job starts automatically once the remnant is reclaimed.
                fault = write_fault_after if index == 0 else None
                created.append(
                    manager.create_job(name, data, write_fault_after=fault)
                )
        except JobLimitError as exc:
            return jsonify({"error": str(exc)}), 429
        except SettlementError as exc:
            for job in created:
                manager.remove(job.id)
            return jsonify({"error": exc.message, "error_type": exc.error_type}), 400
        except Exception:
            for job in created:
                manager.remove(job.id)
            raise

        for job in created:
            job.start()
        manager.prune_results()
        return jsonify({"jobs": [job.snapshot() for job in created]}), 201

    @app.get("/api/jobs/<job_id>")
    def job_detail(job_id):
        job = _get(job_id)
        if job is None:
            return jsonify({"error": "任务不存在"}), 404
        return jsonify(job.snapshot())

    @app.post("/api/jobs/<job_id>/pause")
    def pause(job_id):
        job = _get(job_id)
        if job is None:
            return jsonify({"error": "任务不存在"}), 404
        return jsonify({"paused": job.pause(), "job": job.snapshot()})

    @app.post("/api/jobs/<job_id>/resume")
    def resume(job_id):
        job = _get(job_id)
        if job is None:
            return jsonify({"error": "任务不存在"}), 404
        return jsonify({"resumed": job.resume(), "job": job.snapshot()})

    @app.post("/api/jobs/<job_id>/cancel")
    def cancel(job_id):
        job = _get(job_id)
        if job is None:
            return jsonify({"error": "任务不存在"}), 404
        job.cancel()
        return jsonify({"cancelled": True, "job": job.snapshot()})

    @app.delete("/api/jobs/<job_id>")
    def delete(job_id):
        try:
            removed = manager.remove(job_id)
        except JobLimitError as exc:
            return jsonify({"error": str(exc)}), 409
        except RemnantDeleteError as exc:
            return (
                jsonify(
                    {
                        "error": str(exc),
                        "error_type": "remnant_delete_failed",
                    }
                ),
                409,
            )
        except OSError as exc:
            # Raised when the retained remnant's own file cannot be removed.
            return (
                jsonify(
                    {
                        "error": f"残件删除失败，额度暂不归还：{exc}",
                        "error_type": "remnant_delete_failed",
                    }
                ),
                409,
            )
        if not removed:
            return jsonify({"error": "任务不存在"}), 404
        return jsonify({"removed": True})

    @app.get("/api/jobs/<job_id>/download")
    def download(job_id):
        job = _get(job_id)
        if job is None:
            return jsonify({"error": "任务不存在"}), 404
        if job.state != "done" or not os.path.exists(job.result_path):
            return jsonify({"error": "结果尚未完整生成，不能下载"}), 409
        return send_file(
            job.result_path,
            mimetype="text/plain; charset=utf-8",
            as_attachment=True,
            download_name=_download_name(job.config.original_name),
        )

    @app.get("/api/jobs/<job_id>/remnant")
    def remnant_download(job_id):
        """Download the on-site remnant of a failed merge write.

        The bytes are snapshotted into memory when the request is accepted,
        so a later auto-reclaim (or a newer failure replacing this remnant)
        neither changes the response nor blocks queued jobs.
        """
        job = _get(job_id)
        if job is None:
            return jsonify({"error": "任务不存在"}), 404
        remnant = job.snapshot().get("remnant")
        if not remnant:
            return (
                jsonify(
                    {
                        "error": "该任务没有残件记录",
                        "error_type": "remnant_unavailable",
                    }
                ),
                409,
            )
        if not remnant.get("downloadable"):
            return (
                jsonify(
                    {
                        "error": remnant.get("reason") or "残件不可下载",
                        "error_type": f"remnant_{remnant.get('state', 'unavailable')}",
                    }
                ),
                409,
            )
        record = manager.remnants.get(remnant["id"])
        if record is None or not record.downloadable:
            return (
                jsonify(
                    {
                        "error": "残件已被回收，无法下载",
                        "error_type": "remnant_reclaimed",
                    }
                ),
                409,
            )
        data = manager.remnants.read_bytes(record.id)
        if data is None:
            return (
                jsonify(
                    {
                        "error": "残件已被回收，无法下载",
                        "error_type": "remnant_reclaimed",
                    }
                ),
                409,
            )
        base = os.path.basename(job.config.original_name) or "账单"
        stem, ext = os.path.splitext(base)
        download_name = f"{stem}.partial{ext or '.bin'}"
        response = send_file(
            io.BytesIO(data),
            mimetype="application/octet-stream",
            as_attachment=True,
            download_name=download_name,
        )
        # Exact original bytes of the on-site remnant, including any
        # unfinished final line; never transcoded or normalised.
        response.headers["Content-Length"] = str(len(data))
        response.headers["X-Remnant-Bytes"] = str(len(data))
        return response

    @app.get("/api/jobs/<job_id>/result")
    def result_preview(job_id):
        """The full sorted result, for verification in tests."""
        job = _get(job_id)
        if job is None:
            return jsonify({"error": "任务不存在"}), 404
        if job.state != "done" or not os.path.exists(job.result_path):
            return jsonify({"error": "结果尚未完整生成"}), 409
        with open(job.result_path, "rb") as handle:
            text = handle.read().decode("utf-8")
        return jsonify({"text": text, "lines": text.count("\n")})

    @app.get("/api/reconcile")
    def reconcile_jobs():
        """Group-by-group account reconciliation of two finished statements."""
        left_id = request.args.get("left")
        right_id = request.args.get("right")
        if not left_id or not right_id:
            return jsonify({"error": "需要 left 与 right 两个任务 id"}), 400
        left = _get(left_id)
        right = _get(right_id)
        if left is None or right is None:
            return jsonify({"error": "任务不存在"}), 404
        for job in (left, right):
            if job.state != "done" or not os.path.exists(job.result_path):
                return jsonify({"error": f"{job.config.original_name} 尚未完成"}), 409
        report = reconcile(
            left.result_path,
            read_format(left.result_path),
            right.result_path,
            read_format(right.result_path),
        )
        report["left"] = {"id": left.id, "name": left.config.original_name}
        report["right"] = {"id": right.id, "name": right.config.original_name}
        return jsonify(report)

    @app.get("/healthz")
    def health():
        return jsonify({"ok": True})

    return app
