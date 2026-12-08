#!/usr/bin/env python3
"""端到端实测脚本（只用标准库）。

前置：gateway 与 printer 已启动（docker compose up，或本地 run_local.sh）。
覆盖：
  1. 导入 + 补发条件分类（可补发 / 留待查单 / 已有回执）；
  2. 补发成功全链路（入队 -> 延迟回执 -> SUCCESS），并核对打印端实际入队标签；
  3. 同流并发两页同时点击，只真正发送一次；
  4. 超时后状态为 UNKNOWN，重按不再发送（send_attempts 保持 1）；
  5. 缺 GOAWAY 的无回执标签全部留待查单；
  6. 末流号下调：先用高水位导入（held），再用含更小 GOAWAY 的记录导入，
     分类随之放开为可补发。
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import sys
import time
import urllib.error
import urllib.request
import uuid

GATEWAY = os.environ.get("GATEWAY_URL", "http://127.0.0.1:8080").rstrip("/")
PRINTER = os.environ.get("PRINTER_URL_HTTP", "http://127.0.0.1:8081").rstrip("/")

PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✅ {name}")
    else:
        FAIL += 1
        print(f"  ❌ {name}  {detail}")


def call(method: str, url: str, body=None, timeout: float = 10.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def wait_state(key: str, want: set[str], seconds: float = 15.0) -> dict:
    deadline = time.monotonic() + seconds
    entry = {}
    while time.monotonic() < deadline:
        # 模拟页面自动刷新：先向打印端查一次回执（不会重新发送）
        call("POST", f"{GATEWAY}/api/refresh", {"key": key})
        _, data = call("GET", f"{GATEWAY}/api/entries")
        entry = next(e for e in data["entries"] if e["key"] == key)
        if entry["state"] in want:
            return entry
        time.sleep(0.5)
    return entry


def entry_map(data) -> dict:
    return {e["stream_id"]: e for e in data["entries"] if e["connection_id"].startswith(TEST_PREFIX)}


TEST_PREFIX = "e2e-" + uuid.uuid4().hex[:8]


def main() -> int:
    print(f"目标 gateway={GATEWAY} printer={PRINTER} 测试前缀={TEST_PREFIX}\n")

    # 健康检查
    s, g = call("GET", f"{GATEWAY}/health")
    s2, p = call("GET", f"{PRINTER}/health")
    check("两端服务健康", s == 200 and s2 == 200, f"{s}/{s2}")

    # ---------- 1. 基础分类 ----------
    print("\n[1] 导入记录并核对补发条件分类")
    conn = f"{TEST_PREFIX}-base"
    record = {
        "connection_id": conn,
        "goaways": [{"last_stream_id": 17}],
        "labels": [
            {"stream_id": 3, "label": "L-done-3", "completed": True,
             "receipt": {"job_id": "J-old-3", "status": "ok"}},
            {"stream_id": 9, "label": "L-held-9", "completed": False, "receipt": None},
            {"stream_id": 19, "label": "L-reprint-19", "completed": False, "receipt": None},
            {"stream_id": 21, "label": "L-reprint-21", "completed": False, "receipt": None},
        ],
    }
    s, resp = call("POST", f"{GATEWAY}/api/import", record)
    check("导入返回 200", s == 200, str(resp))
    check("最小末流号=17", resp.get("min_last_stream_id") == 17)
    check("可补发 2 笔", resp.get("reprintable") == 2, str(resp))
    check("留待查单 1 笔", resp.get("held") == 1)
    check("已有回执 1 笔", resp.get("done") == 1)

    _, data = call("GET", f"{GATEWAY}/api/entries")
    em = entry_map(data)
    check("流3 已有回执", em[3]["classification"] == "done")
    check("流9 留待查单（≤17）", em[9]["classification"] == "held")
    check("流19 可补发（>17）", em[19]["classification"] == "reprintable")
    check("流21 可补发（>17）", em[21]["classification"] == "reprintable")
    check("留待查单项不可勾选（state 仍 PENDING 但分类 held）",
          em[9]["classification"] == "held" and em[9]["state"] == "PENDING")

    # ---------- 2. 补发成功链路 + 打印端实际入队核对 ----------
    print("\n[2] 补发流19：入队 -> 延迟回执 -> 成功，并核对打印端实际入队")
    key19 = f"{conn}#19"
    s, resp = call("POST", f"{GATEWAY}/api/reprint", {"keys": [key19]})
    check("补发接口 200", s == 200, str(resp))
    check("立即返回 ENQUEUED（先入队再回执）", resp["results"][0].get("state") == "ENQUEUED")
    entry = wait_state(key19, {"SUCCESS"})
    check("延迟回执后状态 SUCCESS", entry["state"] == "SUCCESS", entry["state"])
    check("记录了等待时长字段（本机回环入队可能接近 0）",
          isinstance(entry["wait_seconds"], (int, float)) and entry["wait_seconds"] >= 0,
          str(entry["wait_seconds"]))
    check("回执已回写", entry["receipt"] is not None and entry["receipt"].get("status") == "ok")

    s, jobs = call("GET", f"{PRINTER}/jobs")
    mine = [j for j in jobs if j.get("connection_id") == conn and j["stream_id"] == 19]
    check("打印端实际入队且仅 1 笔流19", len(mine) == 1 and mine[0]["label"] == "L-reprint-19",
          f"实际入队 {len(mine)} 笔")
    check("打印端 job 已 DONE", mine[0]["state"] == "DONE")

    # ---------- 3. 同流并发：两页同时点击只发一次 ----------
    print("\n[3] 同流两页面同时点击补发（并发幂等）")
    key21 = f"{conn}#21"
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(call, "POST", f"{GATEWAY}/api/reprint", {"keys": [key21]})
                for _ in range(2)]
        outs = [f.result() for f in futs]
    codes = [o[0] for o in outs]
    deduped = sum(1 for o in outs if o[1]["results"][0].get("deduped"))
    check("两个请求都成功", codes == [200, 200], str(codes))
    check("其中 1 笔被幂等拦截", deduped == 1, str(outs))
    _, data = call("GET", f"{GATEWAY}/api/entries")
    e21 = next(e for e in data["entries"] if e["key"] == key21)
    check("实际发送次数 send_attempts=1", e21["send_attempts"] == 1, str(e21["send_attempts"]))
    s, jobs = call("GET", f"{PRINTER}/jobs")
    j21 = [j for j in jobs if j.get("connection_id") == conn and j["stream_id"] == 21]
    check("打印端只入队 1 笔流21", len(j21) == 1, f"实际 {len(j21)} 笔")
    wait_state(key21, {"SUCCESS"})

    # 已成功的流再按一次：仍然不重发
    s, resp = call("POST", f"{GATEWAY}/api/reprint", {"keys": [key21]})
    check("成功后重按被幂等拦截", resp["results"][0].get("deduped") is True)
    _, data = call("GET", f"{GATEWAY}/api/entries")
    e21 = next(e for e in data["entries"] if e["key"] == key21)
    check("重按后 send_attempts 仍为 1", e21["send_attempts"] == 1)

    # ---------- 4. 超时：UNKNOWN 且重按不重发 ----------
    print("\n[4] 打印端挂起制造超时：结果未知，重按不再发送")
    # 直接向打印端注册一个永远 PENDING 的 job 来模拟挂起场景：
    # 通过 printer 的测试钩子无法直接 hang（PRINTER_HANG 是全局开关），
    # 因此这里用一个不可路由端口模拟网关侧请求超时。
    conn_to = f"{TEST_PREFIX}-timeout"
    rec_to = {
        "connection_id": conn_to,
        "goaways": [{"last_stream_id": 1}],
        "labels": [
            {"stream_id": 3, "label": "L-timeout-3", "completed": False, "receipt": None}
        ],
    }
    call("POST", f"{GATEWAY}/api/import", rec_to)
    key_to = f"{conn_to}#3"

    # 让网关把打印端地址临时指到一个会丢包的地址（10.255.255.1 是不可路由保留地址）
    # 通过测试专用接口切换；若网关未启用该接口，本用例改用 PRINTER_HANG 方式（见 README）。
    s, sw = call("POST", f"{GATEWAY}/api/_test/printer-url",
                 {"url": "http://10.255.255.1:9/print",
                  "job_url_tpl": "http://10.255.255.1:9/jobs/{job_id}"})
    if s != 200:
        print(f"  ⚠ 网关未启用测试切换接口(HTTP {s})，超时用例跳过；可按 README 用 PRINTER_HANG=1 手动实测")
    else:
        t0 = time.monotonic()
        s, resp = call("POST", f"{GATEWAY}/api/reprint", {"keys": [key_to]}, timeout=15)
        elapsed = time.monotonic() - t0
        check("超时请求在 HTTP_TIMEOUT 附近返回", elapsed < 12, f"耗时 {elapsed:.1f}s")
        check("状态置为 UNKNOWN", resp["results"][0].get("state") == "UNKNOWN", str(resp))
        _, data = call("GET", f"{GATEWAY}/api/entries")
        eto = next(e for e in data["entries"] if e["key"] == key_to)
        check("UNKNOWN 附带原因说明", "结果未知" in (eto["last_error"] or ""))
        check("send_attempts=1", eto["send_attempts"] == 1)

        # 重按：不允许再发
        s, resp = call("POST", f"{GATEWAY}/api/reprint", {"keys": [key_to]})
        check("UNKNOWN 后重按被幂等拦截", resp["results"][0].get("deduped") is True, str(resp))
        _, data = call("GET", f"{GATEWAY}/api/entries")
        eto = next(e for e in data["entries"] if e["key"] == key_to)
        check("重按不增加发送次数", eto["send_attempts"] == 1)
        check("状态保持 UNKNOWN", eto["state"] == "UNKNOWN")

        # 恢复打印端地址
        call("POST", f"{GATEWAY}/api/_test/printer-url", {"reset": True})

    # ---------- 5. 缺 GOAWAY：全部无回执标签留待查单 ----------
    print("\n[5] 缺 GOAWAY 的记录：无回执标签留待查单，补发接口拒绝")
    conn_ng = f"{TEST_PREFIX}-nogoaway"
    rec_ng = {
        "connection_id": conn_ng,
        "goaways": [],
        "labels": [
            {"stream_id": 3, "label": "L-ng-3", "completed": False, "receipt": None},
            {"stream_id": 5, "label": "L-ng-5", "completed": True,
             "receipt": {"job_id": "J-old", "status": "ok"}},
        ],
    }
    s, resp = call("POST", f"{GATEWAY}/api/import", rec_ng)
    check("缺 GOAWAY 也可导入", s == 200)
    check("min_last_stream_id 为 null", resp["min_last_stream_id"] is None)
    check("无回执 1 笔全部 held", resp["held"] == 1 and resp["reprintable"] == 0)
    s, resp = call("POST", f"{GATEWAY}/api/reprint", {"keys": [f"{conn_ng}#3"]})
    check("对 held 标签补发被 409 拒绝", s == 200 and resp["results"][0].get("status") == 409,
          str(resp))

    # ---------- 6. 末流号下调 ----------
    print("\n[6] GOAWAY 末流号下调：held -> reprintable 自动放开")
    conn_lo = f"{TEST_PREFIX}-lower"
    first = {
        "connection_id": conn_lo,
        "goaways": [{"last_stream_id": 21}],
        "labels": [
            {"stream_id": 17, "label": "L-lo-17", "completed": False, "receipt": None},
            {"stream_id": 23, "label": "L-lo-23", "completed": False, "receipt": None},
        ],
    }
    call("POST", f"{GATEWAY}/api/import", first)
    _, data = call("GET", f"{GATEWAY}/api/entries")
    em = {e["stream_id"]: e for e in data["entries"] if e["connection_id"] == conn_lo}
    check("高水位(21)下流17 留待查单", em[17]["classification"] == "held")
    check("高水位(21)下流23 可补发", em[23]["classification"] == "reprintable")

    lowered = dict(first)
    lowered["goaways"] = [
        {"last_stream_id": 21},
        {"last_stream_id": 15},
    ]
    s, resp = call("POST", f"{GATEWAY}/api/import", lowered)
    check("下调后最小末流号=15", resp["min_last_stream_id"] == 15, str(resp))
    check("下调后可补发变为 2 笔", resp["reprintable"] == 2, str(resp))
    _, data = call("GET", f"{GATEWAY}/api/entries")
    em = {e["stream_id"]: e for e in data["entries"] if e["connection_id"] == conn_lo}
    check("流17 放开为可补发", em[17]["classification"] == "reprintable")
    check("流23 仍可补发", em[23]["classification"] == "reprintable")

    # 下调后真的能补发成功
    s, resp = call("POST", f"{GATEWAY}/api/reprint", {"keys": [f"{conn_lo}#17"]})
    check("下调放开的流17 补发入队成功", resp["results"][0].get("state") == "ENQUEUED", str(resp))
    entry = wait_state(f"{conn_lo}#17", {"SUCCESS"})
    check("流17 最终 SUCCESS", entry["state"] == "SUCCESS")

    print(f"\n==== 结果：通过 {PASS}，失败 {FAIL} ====")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
