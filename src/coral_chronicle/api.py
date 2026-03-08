"""
api.py — FastAPI ルーター

エンドポイント:
  POST /events  — Event Envelope を1件 append（補助入口: デバッグ/リプレイ/import）
  GET  /timeline — stream_idx ASC でイベント一覧を返す

【設計契約メモ】(system.md §2.2)
  POST /events は補助入口。
  通常の永続化経路は「L2/V2 → Event Bus → C2 consumer → append_event()」。
  Step 3 の Bus consumer も同じ append_event() を呼ぶため二重計上は発生しない。
"""

from typing import Any

import jsonschema
from fastapi import APIRouter, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .db import append_event, get_timeline

router = APIRouter()


# ─── POST /events ────────────────────────────────────────────────

class EventEnvelopeRequest(BaseModel):
    """
    Event Envelope v0.1 をそのまま受け取る。
    追加/不足フィールドの厳密検証は append_event() 内の jsonschema で行う。
    Pydantic はここでは受け取りの型安定のみを担う。
    """
    model_config = {"extra": "allow"}

    ver: str
    event_id: str
    ts: str
    stream_id: str
    session_id: str
    trace_id: str
    type: str
    source: str
    payload: dict[str, Any]
    seq: int | None = None
    links: list[str] | None = None


@router.post("/events", status_code=201)
async def post_event(body: EventEnvelopeRequest) -> JSONResponse:
    """
    RAW イベントを1件 append する。

    - 201: insert 成功
    - 409: 重複 event_id（冪等セーフ）
    - 400: Event Envelope スキーマ検証失敗
    """
    event_dict = body.model_dump(exclude_none=False)
    # None の links は除外して schema validation に渡す
    if event_dict.get("links") is None:
        event_dict.pop("links", None)
    if event_dict.get("seq") is None:
        event_dict.pop("seq", None)

    try:
        result = await append_event(event_dict)
    except jsonschema.ValidationError as exc:
        return JSONResponse(
            status_code=400,
            content={"error": "schema_validation_failed", "detail": exc.message},
        )

    if not result["inserted"]:
        return JSONResponse(
            status_code=409,
            content={"error": "duplicate_event_id", "event_id": result["event_id"]},
        )

    return JSONResponse(
        status_code=201,
        content={
            "inserted": True,
            "event_id": result["event_id"],
            "stream_id": result["stream_id"],
            "stream_idx": result["stream_idx"],
        },
    )


# ─── GET /timeline ───────────────────────────────────────────────

@router.get("/timeline")
async def get_timeline_endpoint(
    stream_id: str = Query(..., description="取得対象の stream_id（必須）"),
    t0: str | None = Query(None, description="開始時刻 ISO 8601（省略可）"),
    t1: str | None = Query(None, description="終了時刻 ISO 8601（省略可）"),
    types: str | None = Query(None, description="絞り込む type のカンマ区切りリスト（省略可）"),
) -> JSONResponse:
    """
    stream_id のイベントを stream_idx ASC で返す。

    ソートは seq ではなく stream_idx を使う（system.md §5.4 / Guardrail G-3）。
    """
    type_list = [t.strip() for t in types.split(",")] if types else None
    events = await get_timeline(
        stream_id=stream_id,
        t0=t0,
        t1=t1,
        types=type_list,
    )
    return JSONResponse(
        status_code=200,
        content={"events": events, "total": len(events)},
    )
