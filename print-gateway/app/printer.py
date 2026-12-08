"""样例打印端（HTTP）。

* POST /print 先入队立刻返回 job_id（模拟打印端先入队再延迟回执）；
* 打印结果由后台线程在 delay_seconds 后落定（成功/失败）；
* GET  /jobs/<job_id> 查询最终回执；
* GET  /jobs            查看实际入队的全部标签（给恢复页核对用）；
* 支持测试钩子：
    - 请求体带 "delay_seconds" 可临时指定该笔延迟；
    - "force_fail": true 让该笔最终打印失败；
    - "force_enqueue_fail": true 让入队直接失败（503）；
    - 环境变量 PRINTER_HANG 让 /print 挂起不响应，用于制造超时。
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from datetime import datetime, timezone

from flask import Flask, jsonify, request


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def create_app() -> Flask:
    app = Flask(__name__)
    app.config["PRINTER_DEFAULT_DELAY"] = float(os.environ.get("PRINTER_DELAY", "2"))
    app.config["PRINTER_HANG"] = os.environ.get("PRINTER_HANG", "") == "1"

    jobs: dict[str, dict] = {}
    lock = threading.Lock()

    def _settle(job_id: str, delay: float, force_fail: bool) -> None:
        time.sleep(max(0.0, delay))
        with lock:
            job = jobs.get(job_id)
            if job is None or job["state"] != "PENDING":
                return
            if force_fail:
                job["state"] = "FAILED"
                job["receipt"] = {
                    "status": "failed",
                    "job_id": job_id,
                    "at": _now(),
                    "detail": "样例打印端模拟的打印失败",
                }
            else:
                job["state"] = "DONE"
                job["receipt"] = {
                    "status": "ok",
                    "job_id": job_id,
                    "at": _now(),
                }

    @app.get("/health")
    def health():
        return jsonify(status="ok", queued_jobs=len(jobs))

    @app.post("/print")
    def print_label():
        # 测试钩子：挂起直到服务端读超时，制造「结果未知」场景
        if app.config["PRINTER_HANG"]:
            time.sleep(3600)

        body = request.get_json(silent=True) or {}
        if body.get("force_enqueue_fail"):
            return jsonify(error="enqueue rejected (test hook)"), 503
        if "label" not in body or "stream_id" not in body:
            return jsonify(error="label 和 stream_id 必填"), 400

        delay = body.get("delay_seconds")
        delay = float(delay) if isinstance(delay, (int, float)) else app.config[
            "PRINTER_DEFAULT_DELAY"
        ]
        force_fail = bool(body.get("force_fail", False))

        job_id = f"J-{uuid.uuid4().hex[:10]}"
        job = {
            "job_id": job_id,
            "state": "PENDING",
            "enqueued_at": _now(),
            "delay_seconds": delay,
            "connection_id": body.get("connection_id"),
            "stream_id": body["stream_id"],
            "label": body["label"],
            "receipt": None,
        }
        with lock:
            jobs[job_id] = job
        threading.Thread(
            target=_settle, args=(job_id, delay, force_fail), daemon=True
        ).start()
        # 先入队再回执：立即返回，不等打印完成
        return jsonify(job_id=job_id, state="PENDING", enqueued_at=job["enqueued_at"])

    @app.get("/jobs/<job_id>")
    def get_job(job_id: str):
        with lock:
            job = jobs.get(job_id)
            if job is None:
                return jsonify(error="job not found"), 404
            return jsonify(job)

    @app.get("/jobs")
    def list_jobs():
        with lock:
            return jsonify(list(jobs.values()))

    return app


app = create_app()
