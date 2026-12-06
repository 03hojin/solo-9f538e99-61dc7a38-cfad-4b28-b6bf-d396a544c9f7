"""Flask 取回页：表单、任务 API、状态轮询、结果下载。

任务保存在进程内 JobStore（单 gunicorn worker + 多线程模型）。
"""
from __future__ import annotations

import os
import threading
from datetime import datetime
from pathlib import Path
from typing import Any

from flask import Flask, Response, jsonify, render_template, request, redirect, url_for

from .archive_builder import ensure_archive
from .engine import JobStore, RetrievalParams, run_job
from .patches import PatchStore
from .repair import list_stripes, patch_stripe
from .storage import ROLE_CN, Archive, ShardRef

BASE_DIR = Path(__file__).resolve().parent.parent
DEFAULT_ARCHIVE_DIR = Path(os.environ.get("ARCHIVE_DIR", str(BASE_DIR / "archive")))
DEFAULT_PATCH_DIR = Path(os.environ.get("PATCH_DIR", str(BASE_DIR / "patch")))


def create_app(
    archive_dir: str | Path | None = None,
    patch_dir: str | Path | None = None,
) -> Flask:
    app = Flask(__name__)
    app.json.ensure_ascii = False

    @app.template_filter("timestamp")
    def _timestamp(ts: float | None) -> str:
        if not ts:
            return "—"
        return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")

    root = Path(archive_dir) if archive_dir is not None else DEFAULT_ARCHIVE_DIR
    ensure_archive(root)
    archive = Archive(root)
    patches = PatchStore(Path(patch_dir) if patch_dir is not None else DEFAULT_PATCH_DIR)
    jobs = JobStore()

    app.extensions["cold_archive"] = archive
    app.extensions["cold_patches"] = patches
    app.extensions["cold_jobs"] = jobs

    def stripe_rows() -> list[dict[str, Any]]:
        rows = []
        for i in range(archive.stripe_count):
            rows.append(
                {
                    "index": i,
                    "start_offset": i * archive.stripe_size,
                    "end_offset": min((i + 1) * archive.stripe_size, archive.video_size),
                    "shards": [
                        {
                            "ref": ShardRef(i, role),
                            "meta": archive.shards[f"{i}:{role}"],
                            "role_cn": ROLE_CN[role],
                        }
                        for role in ("data0", "data1", "parity")
                    ],
                }
            )
        return rows

    def shard_options() -> list[tuple[str, str]]:
        options = []
        for ref in archive.all_refs():
            options.append((ref.key, f"条带 {ref.stripe:02d} · {ROLE_CN[ref.role]}（{ref.role}）"))
        return options

    # ---------- 健康与归档信息 ----------
    @app.get("/api/health")
    def api_health() -> Any:
        return jsonify(
            ok=True,
            archive_root=str(archive.root),
            video_size=archive.video_size,
            stripe_count=archive.stripe_count,
            shard_count=len(archive.shards),
            patch_root=str(patches.root),
            patch_count=len(patches.listing()),
        )

    @app.get("/api/archive")
    def api_archive() -> Any:
        return jsonify(
            format=archive.manifest.get("format"),
            video_file=archive.video_path.name,
            video_size=archive.video_size,
            video_sha256=archive.manifest.get("video_sha256"),
            shard_size=archive.shard_size,
            stripe_size=archive.stripe_size,
            stripe_count=archive.stripe_count,
            data_shards_per_stripe=2,
            parity_rule=archive.manifest.get("parity_rule"),
            shards=sorted(archive.shards.values(), key=lambda m: m["key"]),
        )

    # ---------- 页面 ----------
    @app.get("/")
    def index() -> Any:
        return render_template(
            "index.html",
            archive=archive,
            stripe_rows=stripe_rows(),
            shard_options=shard_options(),
            recent=[j.to_dict() for j in jobs.recent(10)],
            values=None,
            error=None,
        )

    @app.get("/archive")
    def archive_page() -> Any:
        return render_template(
            "archive.html",
            archive=archive,
            stripe_rows=stripe_rows(),
            stripe_states=list_stripes(archive, patches),
            patches_listing=patches.listing(),
            patch_root=str(patches.root),
            patch_writable=patches.ready,
            patch_message=request.args.get("patch_message"),
            patch_status=request.args.get("patch_status"),
        )

    # ---------- 补片（归档页入口 / API） ----------
    def _patch_result(stripe: int) -> dict[str, Any]:
        try:
            return patch_stripe(archive, patches, stripe)
        except ValueError as exc:
            return {"stripe": stripe, "status": "invalid_stripe", "reason": str(exc)}

    def _patch_http_status(result: dict[str, Any]) -> int:
        return {
            "patched": 200,
            "already_ok": 200,
            "invalid_stripe": 404,
            "unrepairable": 409,
            "publish_failed": 507,
            "verify_failed": 500,
        }.get(str(result.get("status")), 500)

    @app.post("/stripes/<int:stripe>/patch")
    def stripe_patch_form(stripe: int) -> Any:
        result = _patch_result(stripe)
        return redirect(
            url_for(
                "archive_page",
                patch_status=result.get("status"),
                patch_message=result.get("reason"),
            ),
            code=303,
        )

    @app.post("/api/stripes/<int:stripe>/patch")
    def stripe_patch_api(stripe: int) -> Any:
        result = _patch_result(stripe)
        return jsonify(result), _patch_http_status(result)

    @app.get("/api/patches")
    def api_patches() -> Any:
        return jsonify(
            ok=True,
            patch_root=str(patches.root),
            writable=patches.ready,
            count=len(patches.listing()),
            patches=patches.listing(),
            stripes=list_stripes(archive, patches),
        )

    # ---------- 创建任务 ----------
    def _spawn(params: RetrievalParams) -> Any:
        job = jobs.create(params, patches)
        thread = threading.Thread(
            target=run_job,
            args=(job, archive),
            name=f"retrieval-job-{job.id}",
            daemon=True,
        )
        thread.start()
        return job

    @app.post("/api/jobs")
    def api_create_job() -> Any:
        payload = request.get_json(silent=True)
        if payload is None:
            payload = request.form.to_dict()
        try:
            params = RetrievalParams.from_mapping(payload, archive, patches)
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400
        job = _spawn(params)
        return (
            jsonify(
                {
                    "job_id": job.id,
                    "url": url_for("job_page", job_id=job.id),
                    "api_url": url_for("api_job", job_id=job.id),
                }
            ),
            201,
        )

    @app.post("/submit")
    def submit_form() -> Any:
        try:
            params = RetrievalParams.from_mapping(request.form, archive, patches)
        except ValueError as exc:
            return (
                render_template(
                    "index.html",
                    archive=archive,
                    stripe_rows=stripe_rows(),
                    shard_options=shard_options(),
                    recent=[j.to_dict() for j in jobs.recent(10)],
                    values=request.form,
                    error=str(exc),
                ),
                400,
            )
        job = _spawn(params)
        return redirect(url_for("job_page", job_id=job.id), code=303)

    @app.get("/jobs/<job_id>")
    def job_page(job_id: str) -> Any:
        job = jobs.get(job_id)
        if job is None:
            return render_template("error.html", code=404, message="任务不存在或已随进程重启丢失。"), 404
        return render_template("job.html", job=job, job_dict=job.to_dict(), archive=archive)

    @app.get("/api/jobs/<job_id>")
    def api_job(job_id: str) -> Any:
        job = jobs.get(job_id)
        if job is None:
            return jsonify({"error": "job not found"}), 404
        return jsonify(job.to_dict())

    # ---------- 下载 ----------
    @app.get("/jobs/<job_id>/download")
    def download(job_id: str) -> Any:
        job = jobs.get(job_id)
        if job is None:
            return jsonify({"error": "job not found"}), 404
        # 关键闸门：只有 ready 且持有结果字节才可下载；
        # failed/timeout/quota 的任务永远返回 409，迟到片无法翻案。
        if job.status != "ready" or job.result_bytes is None or not job.result:
            return (
                jsonify(
                    {
                        "error": "请求未在时限内取齐并通过校验，不可下载",
                        "status": job.status,
                        "reason": job.reason,
                        "reason_label": (job.to_dict().get("reason_label")),
                    }
                ),
                409,
            )
        p = job.params
        filename = f"cold_video_bytes_{p.start}_{p.end}.bin"
        response = Response(job.result_bytes, mimetype="application/octet-stream")
        response.headers["Content-Disposition"] = f'attachment; filename="{filename}"'
        response.headers["X-Job-Id"] = job.id
        response.headers["X-Result-Sha256"] = job.result["sha256"]
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.errorhandler(404)
    def handle_404(_err: Any) -> Any:
        if request.path.startswith("/api/"):
            return jsonify({"error": "not found"}), 404
        return render_template("error.html", code=404, message="页面不存在。"), 404

    return app


# gunicorn 目标：app.main:app
app = create_app()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))
    app.run(host="0.0.0.0", port=port, threaded=True)
