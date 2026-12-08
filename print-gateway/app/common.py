"""共享逻辑：解码记录解析、补发条件判定、幂等键。

记录格式（单条 HTTP/2 连接的已解码记录，JSON）::

    {
      "connection_id": "conn-20261208-001",
      "goaways": [{"last_stream_id": 17, "reason": "graceful", "at": "..."}],
      "labels": [
        {
          "stream_id": 3,
          "label": "<pdf/指令内容>",
          "completed": true,
          "receipt": {"job_id": "J-3", "enqueued_at": "...", "status": "ok"}
        }
      ]
    }

判定规则（需求口径）：
* 连接可能收到多个 GOAWAY，以「最小末流号」为安全水位；
* 只有 stream_id > min_last_stream_id 且 completed=false（无完成回执）
  的标签才允许补发；
* 没有任何 GOAWAY，或不满足补发条件的无回执标签 -> 留待查单。
"""

from __future__ import annotations

from dataclasses import dataclass

# 记录模式版本，便于以后演进
RECORD_SCHEMA_VERSION = 1


class RecordError(ValueError):
    """记录格式非法。"""


@dataclass(frozen=True)
class ParsedRecord:
    connection_id: str
    goaways: list[dict]
    min_last_stream_id: int | None  # None 表示缺 GOAWAY
    labels: list[dict]


def parse_record(payload: dict) -> ParsedRecord:
    """校验并解析一份已解码记录。"""
    if not isinstance(payload, dict):
        raise RecordError("记录必须是 JSON 对象")

    conn = payload.get("connection_id")
    if not isinstance(conn, str) or not conn:
        raise RecordError("缺少 connection_id")

    raw_goaways = payload.get("goaways")
    if raw_goaways is None:
        # 兼容：完全不带 goaways 字段视为缺 GOAWAY
        raw_goaways = []
    if not isinstance(raw_goaways, list):
        raise RecordError("goaways 必须是数组")

    goaways: list[dict] = []
    last_ids: list[int] = []
    for i, g in enumerate(raw_goaways):
        if not isinstance(g, dict) or not isinstance(g.get("last_stream_id"), int):
            raise RecordError(f"goaways[{i}] 缺少整数 last_stream_id")
        if g["last_stream_id"] < 0:
            raise RecordError(f"goaways[{i}].last_stream_id 不能为负")
        goaways.append(dict(g))
        last_ids.append(g["last_stream_id"])
    min_last = min(last_ids) if last_ids else None

    raw_labels = payload.get("labels")
    if not isinstance(raw_labels, list) or not raw_labels:
        raise RecordError("labels 必须是非空数组")

    labels: list[dict] = []
    seen_streams: set[int] = set()
    for i, lab in enumerate(raw_labels):
        if not isinstance(lab, dict):
            raise RecordError(f"labels[{i}] 必须是对象")
        sid = lab.get("stream_id")
        if not isinstance(sid, int) or sid <= 0:
            raise RecordError(f"labels[{i}].stream_id 必须是正整数")
        if sid in seen_streams:
            raise RecordError(f"labels[{i}] 流号 {sid} 在同一条连接记录里重复")
        seen_streams.add(sid)
        if "label" not in lab:
            raise RecordError(f"labels[{i}] 缺少 label 内容")
        labels.append(
            {
                "stream_id": sid,
                "label": lab["label"],
                "completed": bool(lab.get("completed", False)),
                "receipt": lab.get("receipt"),
            }
        )

    return ParsedRecord(
        connection_id=conn,
        goaways=goaways,
        min_last_stream_id=min_last,
        labels=labels,
    )


def classify(label: dict, min_last_stream_id: int | None) -> tuple[str, str]:
    """返回 (分类, 原因)。

    分类取值：
      reprintable  -- 可补发（高于最小末流号且无完成回执）
      done         -- 已有完成回执，无需处理
      held         -- 留待查单（缺 GOAWAY，或不满足补发条件）
    """
    if label["completed"]:
        receipt = label.get("receipt")
        job = receipt.get("job_id") if isinstance(receipt, dict) else None
        return "done", f"已有完成回执（{job or '原网关回执'}）"

    if min_last_stream_id is None:
        return "held", "无 GOAWAY：无法确认流是否被对端处理，留待查单"

    if label["stream_id"] <= min_last_stream_id:
        return (
            "held",
            f"流号 {label['stream_id']} ≤ 最小末流号 {min_last_stream_id}，"
            "可能已被打印端处理，留待查单",
        )

    return (
        "reprintable",
        f"流号 {label['stream_id']} > 最小末流号 {min_last_stream_id} 且无回执",
    )


def stream_key(connection_id: str, stream_id: int) -> str:
    """同一份记录里同一流的全局幂等键。"""
    return f"{connection_id}#{stream_id}"
