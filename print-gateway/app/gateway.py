"""打印网关恢复页（Flask）。

职责：
1. 导入单条 HTTP/2 连接的已解码记录（流号/标签内容/完成回执/GOAWAY 末流号）；
2. 按「最小末流号」水位把无回执标签分为 可补发 / 留待查单；
3. 勾选标签经 HTTP 补发至本地样例打印端；
4. 同一 (connection_id, stream_id) 幂等：两个页面同时点也只发一次，
   超时后重按也不再发，只做结果刷新。
"""

from __future__ import annotations

import os
import threading
import time
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify, render_template, request

from .common import RecordError, classify, parse_record, stream_key

# 补发状态机：PENDING -> SENDING -> {ENQUEUED, SUCCESS, FAILED, UNKNOWN, ERROR}
# 只有 PENDING 允许真正发出 HTTP 请求；其余状态重按只触发回执刷新。
SENDABLE_STATES = {"PENDING"}
TERMINAL_STATES = {"SUCCESS", "FAILED", "UNKNOWN", "ERROR"}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class ReprintStore:
    """内存态补发台账。每个流一把锁，保证同流只发一次。"""

    def __init__(self) -> None:
        self._entries: dict[str, dict] = {}
        self._meta: dict[str, dict] = {}
        self._locks: dict[str, threading.Lock] = {}
        self._global = threading.Lock()

    def _lock_for(self, key: str) -> threading.Lock:
        with self._global:
            lk = self._locks.get(key)
            if lk is None:
                lk = threading.Lock()
                self._locks[key] = lk
            return lk

    def import_record(self, parsed) -> dict:
        meta = {
            "connection_id": parsed.connection_id,
            "goaways": parsed.goaways,
            "min_last_stream_id": parsed.min_last_stream_id,
            "imported_at": _now_iso(),
        }
        self._meta[parsed.connection_id] = meta

        added = held = done = 0
        for lab in parsed.labels:
            key = stream_key(parsed.connection_id, lab["stream_id"])
            classification, reason = classify(lab, parsed.min_last_stream_id)
            with self._global:
                existing = self._entries.get(key)
            if existing is None:
                self._entries[key] = {
                    "key": key,
                    "connection_id": parsed.connection_id,
                    "stream_id": lab["stream_id"],
                    "label": lab["label"],
                    "had_receipt": lab["completed"],
                    "classification": classification,
                    "reason": reason,
                    # 补发台账字段
                    "state": "PENDING",
                    "job_id": None,
                    "enqueued_at": None,
                    "receipt": None,
                    "last_error": None,
                    "wait_seconds": 0.0,
                    "send_attempts": 0,
                    "updated_at": None,
                }
            else:
                # 重复导入：分类口径可能因 GOAWAY 下调而变化，
                # 但已进入补发流程的状态保持不动（幂等）。
                existing["classification"] = classification
                existing["reason"] = reason
                existing["label"] = lab["label"]
            if classification == "reprintable":
                added += 1
            elif classification == "held":
                held += 1
            else:
                done += 1
        return {
            "connection_id": parsed.connection_id,
            "min_last_stream_id": parsed.min_last_stream_id,
            "reprintable": added,
            "held": held,
            "done": done,
            "total": len(parsed.labels),
        }

    def list_entries(self, connection_id: str | None = None) -> list[dict]:
        with self._global:
            items = list(self._entries.values())
        if connection_id:
            items = [e for e in items if e["connection_id"] == connection_id]
        return sorted(items, key=lambda e: (e["connection_id"], e["stream_id"]))

    def get_meta(self, connection_id: str) -> dict | None:
        return self._meta.get(connection_id)

    def all_meta(self) -> list[dict]:
        return sorted(self._meta.values(), key=lambda m: m["imported_at"])

    def reprint(self, key: str, printer_url: str, timeout: float) -> dict:
        """对单个流执行补发；同流并发/重按只会真正发送一次。"""
        with self._global:
            entry = self._entries.get(key)
        if entry is None:
            return {"ok": False, "error": "unknown key", "status": 404}

        lock = self._lock_for(key)
        # 双页面同时点击：第二个人在锁上等待，拿到锁后状态已不是 PENDING
        with lock:
            if entry["state"] not in SENDABLE_STATES:
                return {
                    "ok": True,
                    "deduped": True,
                    "state": entry["state"],
                    "key": key,
                    "message": "该流已处理，重按不重复发送，仅返回当前状态",
                }
            if entry["classification"] != "reprintable":
                return {
                    "ok": False,
                    "state": entry["state"],
                    "error": f"当前分类为 {entry['classification']}，不在补发范围",
                    "status": 409,
                }

            entry["state"] = "SENDING"
            entry["updated_at"] = _now_iso()
            started = time.monotonic()
            payload = {
                "connection_id": entry["connection_id"],
                "stream_id": entry["stream_id"],
                "label": entry["label"],
            }
            try:
                entry["send_attempts"] += 1
                resp = requests.post(
                    printer_url, json=payload, timeout=timeout
                )
            except requests.exceptions.Timeout:
                # 打印端可能已入队也可能没有 -> 结果未知，绝不重发
                entry["state"] = "UNKNOWN"
                entry["wait_seconds"] = round(time.monotonic() - started, 2)
                entry["last_error"] = (
                    f"等待打印端回执超时（>{timeout}s），结果未知，禁止重发"
                )
                entry["updated_at"] = _now_iso()
                return {"ok": False, "state": "UNKNOWN", "key": key}
            except requests.RequestException as exc:
                entry["state"] = "ERROR"
                entry["wait_seconds"] = round(time.monotonic() - started, 2)
                entry["last_error"] = f"连接打印端失败：{exc.__class__.__name__}"
                entry["updated_at"] = _now_iso()
                return {"ok": False, "state": "ERROR", "key": key}

            entry["wait_seconds"] = round(time.monotonic() - started, 2)
            if resp.status_code != 200:
                entry["state"] = "ERROR"
                entry["last_error"] = f"打印端入队失败 HTTP {resp.status_code}: {resp.text[:200]}"
                entry["updated_at"] = _now_iso()
                return {"ok": False, "state": "ERROR", "key": key}

            data = resp.json()
            entry["state"] = "ENQUEUED"
            entry["job_id"] = data.get("job_id")
            entry["enqueued_at"] = data.get("enqueued_at") or _now_iso()
            entry["last_error"] = None
            entry["updated_at"] = _now_iso()
            return {"ok": True, "state": "ENQUEUED", "key": key, "job_id": entry["job_id"]}

    def refresh(self, key: str, job_url_tpl: str, timeout: float) -> dict:
        """查询打印端 job 状态；不会再发送任何打印请求。"""
        with self._global:
            entry = self._entries.get(key)
        if entry is None:
            return {"ok": False, "error": "unknown key", "status": 404}
        lock = self._lock_for(key)
        with lock:
            if not entry["job_id"]:
                return {
                    "ok": True,
                    "state": entry["state"],
                    "key": key,
                    "message": "尚无 job_id，无可刷新的回执",
                }
            try:
                resp = requests.get(
                    job_url_tpl.format(job_id=entry["job_id"]), timeout=timeout
                )
            except requests.RequestException as exc:
                entry["last_error"] = f"刷新回执失败：{exc.__class__.__name__}"
                entry["updated_at"] = _now_iso()
                return {"ok": False, "state": entry["state"], "key": key}

            if resp.status_code != 200:
                entry["last_error"] = f"回执查询 HTTP {resp.status_code}"
                entry["updated_at"] = _now_iso()
                return {"ok": False, "state": entry["state"], "key": key}

            job = resp.json()
            entry["receipt"] = job.get("receipt")
            entry["updated_at"] = _now_iso()
            if job.get("state") == "DONE":
                entry["state"] = "SUCCESS"
            elif job.get("state") == "FAILED":
                entry["state"] = "FAILED"
            # PENDING：保持 ENQUEUED，继续等
            return {"ok": True, "state": entry["state"], "key": key}


def create_app() -> Flask:
    app = Flask(__name__)
    app.config["PRINTER_URL"] = os.environ.get(
        "PRINTER_URL", "http://printer:8081/print"
    )
    app.config["JOB_URL_TPL"] = os.environ.get(
        "JOB_URL_TPL", "http://printer:8081/jobs/{job_id}"
    )
    app.config["HTTP_TIMEOUT"] = float(os.environ.get("HTTP_TIMEOUT", "3"))
    app.config["TEST_HOOKS"] = os.environ.get("ENABLE_TEST_HOOKS", "0") == "1"
    store = ReprintStore()
    app.config["STORE"] = store

    @app.get("/")
    def index():
        return render_template("index.html")

    @app.get("/health")
    def health():
        return jsonify(status="ok")

    @app.get("/sample-record.json")
    def sample_record():
        from flask import send_from_directory

        return send_from_directory(
            os.path.join(os.path.dirname(__file__), "..", "sample-data"),
            "sample-record.json",
            mimetype="application/json",
        )

    @app.post("/api/import")
    def import_record_api():
        payload = request.get_json(silent=True)
        if payload is None:
            return jsonify(error="请求体必须是 JSON"), 400
        try:
            parsed = parse_record(payload)
        except RecordError as exc:
            return jsonify(error=str(exc)), 400
        summary = store.import_record(parsed)
        return jsonify(summary)

    @app.get("/api/entries")
    def entries_api():
        conn = request.args.get("connection_id")
        return jsonify(
            meta=store.all_meta(),
            entries=store.list_entries(conn),
        )

    @app.post("/api/reprint")
    def reprint_api():
        body = request.get_json(silent=True) or {}
        keys = body.get("keys")
        if not isinstance(keys, list) or not keys:
            return jsonify(error="keys 必须是非空数组"), 400
        results = []
        for key in keys:
            if not isinstance(key, str) or "#" not in key:
                results.append({"key": str(key), "ok": False, "error": "非法 key"})
                continue
            results.append(
                store.reprint(key, app.config["PRINTER_URL"], app.config["HTTP_TIMEOUT"])
            )
        return jsonify(results=results)

    @app.post("/api/refresh")
    def refresh_api():
        body = request.get_json(silent=True) or {}
        key = body.get("key")
        if not isinstance(key, str):
            return jsonify(error="key 必填"), 400
        result = store.refresh(
            key, app.config["JOB_URL_TPL"], app.config["HTTP_TIMEOUT"]
        )
        code = result.pop("status", 200)
        return jsonify(result), code

    @app.post("/api/_test/printer-url")
    def test_printer_url():
        """测试钩子：仅在 ENABLE_TEST_HOOKS=1 时可用，用于制造超时场景。"""
        if not app.config["TEST_HOOKS"]:
            return jsonify(error="test hooks disabled"), 404
        body = request.get_json(silent=True) or {}
        if body.get("reset"):
            app.config["PRINTER_URL"] = os.environ.get(
                "PRINTER_URL", "http://printer:8081/print"
            )
            app.config["JOB_URL_TPL"] = os.environ.get(
                "JOB_URL_TPL", "http://printer:8081/jobs/{job_id}"
            )
        else:
            if body.get("url"):
                app.config["PRINTER_URL"] = body["url"]
            if body.get("job_url_tpl"):
                app.config["JOB_URL_TPL"] = body["job_url_tpl"]
        return jsonify(printer_url=app.config["PRINTER_URL"])

    return app


app = create_app()
