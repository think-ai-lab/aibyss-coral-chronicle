"""
api.py — FastAPI ルーター

エンドポイント:
  POST /events          — Event Envelope を1件 append（補助入口: デバッグ/リプレイ/import）
  GET  /timeline        — stream_idx ASC でイベント一覧を返す
  GET  /retrieve        — RAG 用の意味検索（v0.1: LIKE ベース / v0.2: sqlite-vec 予定）
  GET  /retrieve/recent — 会話履歴の時系列取得（stream_id 単位の直近 N 件）
  GET  /health          — consumer が記録を続けているか（起動確認・点検用）

【設計契約メモ】(system.md §2.2)
  POST /events は補助入口。
  通常の永続化経路は「L2/V2 → Event Bus → C2 consumer → append_event()」。
  Step 3 の Bus consumer も同じ append_event() を呼ぶため二重計上は発生しない。
"""

import logging
import time
from typing import Any

import jsonschema
from fastapi import APIRouter, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from .bus import (
    CONSUMER_STALE_AFTER_SEC,
    _stream_key,
    append_failing,
    consumer_enabled,
    consumer_progress_age_sec,
)
from .db import (
    VecExtensionNotAvailable,
    append_event,
    get_recent_events,
    get_timeline,
    search_events_like,
    search_events_semantic,
)
from .embedder_client import VoyageAuthError, VoyageEmbeddingError, embed_batch_voyage

logger = logging.getLogger("coral_chronicle.api")

router = APIRouter()


def _parse_exclude_event_ids(raw: str | None) -> list[str]:
    """カンマ区切り文字列を event_id のリストに変換する。空白のみ/空文字は無視。"""
    if not raw:
        return []
    return [eid.strip() for eid in raw.split(",") if eid.strip()]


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


# ─── GET /retrieve ───────────────────────────────────────────────
#
# Sprint Axis C (v0.2): sqlite-vec + voyage-4-large による意味検索。
# 失敗時 (Voyage API 不通 / sqlite-vec 未対応 / 0 件) は v0.1 LIKE 検索に
# フォールバックする (fail-open 原則: L2 応答を 500 で止めない)。
# 詳細: docs/design/coral-chronicle.md §4.3 / §9.4

_RETRIEVE_K_DEFAULT = 5
_RETRIEVE_K_MAX = 20


def _build_like_results(rows: list[dict]) -> list[dict]:
    """LIKE 検索の rows を /retrieve 用のレスポンス形式に変換する。"""
    return [
        {
            "event_id": row["event_id"],
            "type": row["type"],
            "ts": row["ts"],
            "stream_id": row["stream_id"],
            "score": 1.0,  # LIKE は 0/1 判定のため一律 1.0
            "excerpt": row["excerpt"] or "",
        }
        for row in rows
    ]


def _build_semantic_results(rows: list[dict]) -> list[dict]:
    """semantic 検索の rows を /retrieve 用のレスポンス形式に変換する。"""
    return [
        {
            "event_id": row["event_id"],
            "type": row["type"],
            "ts": row["ts"],
            "stream_id": row["stream_id"],
            "score": float(row["score"]),  # 0.0-1.0 (1.0 が最も近い)
            "excerpt": row["excerpt"] or "",
        }
        for row in rows
    ]


async def _fallback_to_like_search(
    q: str,
    k: int,
    stream_id: str | None,
    exclude_list: list[str],
    t0: float,
    reason: str,
) -> JSONResponse:
    """semantic 検索不能時の LIKE fallback。理由をログに残してから実行する。"""
    logger.info("LIKE fallback: reason=%s q=%r k=%d stream_id=%s", reason, q, k, stream_id)
    rows = await search_events_like(
        q=q, k=k, stream_id=stream_id, exclude_event_ids=exclude_list
    )
    results = _build_like_results(rows)
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    return JSONResponse(
        status_code=200,
        content={
            "results": results,
            "timed_out": False,
            "elapsed_ms": elapsed_ms,
            "search_mode": "like",
        },
    )


@router.get("/retrieve")
async def get_retrieve(
    q: str = Query(..., min_length=1, description="検索クエリ（1文字以上）"),
    k: int = Query(_RETRIEVE_K_DEFAULT, ge=1, le=_RETRIEVE_K_MAX, description=f"上位K件（1〜{_RETRIEVE_K_MAX}）"),
    stream_id: str | None = Query(None, description="特定ストリームに絞る場合に指定"),
    exclude_event_ids: str | None = Query(None, description="除外する event_id のカンマ区切りリスト (ナルシシスティック RAG 防止)"),
    budget_ms: int = Query(600, ge=1, description="タイムアウト ms（現状はロギング用、厳密な timeout は未実装）"),
) -> JSONResponse:
    """
    RAG 用の意味検索エンドポイント (Lab Lounge から呼ばれる)。

    v0.2 実装:
      1. クエリ q を Voyage AI で embed
      2. sqlite-vec (raw_events_vec 仮想テーブル) で K-NN 検索
      3. 失敗・0 件なら LIKE 検索にフォールバック (fail-open)

    exclude_event_ids: L2 は現ターンの utterance.final.event_id を渡して
    自己参照 (ナルシシスティック RAG) を防止する。カンマ区切り。

    Response:
      200 {
        "results": [
          {"event_id", "type", "ts", "stream_id", "score", "excerpt"},
          ...
        ],
        "timed_out": false,
        "elapsed_ms": N,
        "search_mode": "semantic" | "like"
      }
    """
    t0 = time.monotonic()
    exclude_list = _parse_exclude_event_ids(exclude_event_ids)

    # 1. クエリを Voyage で embed
    try:
        query_vectors = await embed_batch_voyage([q], input_type="query")
    except VoyageAuthError as exc:
        return await _fallback_to_like_search(
            q, k, stream_id, exclude_list, t0, f"voyage_auth_error: {exc}"
        )
    except VoyageEmbeddingError as exc:
        return await _fallback_to_like_search(
            q, k, stream_id, exclude_list, t0, f"voyage_embedding_error: {exc}"
        )
    except Exception as exc:
        logger.exception("unexpected error during query embedding: %s", exc)
        return await _fallback_to_like_search(
            q, k, stream_id, exclude_list, t0, f"unexpected: {exc}"
        )

    if not query_vectors:
        return await _fallback_to_like_search(
            q, k, stream_id, exclude_list, t0, "empty_query_vector"
        )
    query_embedding = query_vectors[0]

    # 2. sqlite-vec で K-NN 検索
    try:
        rows = await search_events_semantic(
            query_embedding=query_embedding,
            k=k,
            stream_id=stream_id,
            exclude_event_ids=exclude_list,
        )
    except VecExtensionNotAvailable as exc:
        return await _fallback_to_like_search(
            q, k, stream_id, exclude_list, t0, f"vec_extension_unavailable: {exc}"
        )
    except Exception as exc:
        logger.exception("unexpected error during semantic search: %s", exc)
        return await _fallback_to_like_search(
            q, k, stream_id, exclude_list, t0, f"search_error: {exc}"
        )

    # 3. 0 件なら LIKE fallback (バックフィル未完了 / embeddings 未生成の場合)
    if not rows:
        return await _fallback_to_like_search(
            q, k, stream_id, exclude_list, t0, "semantic_zero_results"
        )

    # 4. semantic 成功
    results = _build_semantic_results(rows)
    elapsed_ms = int((time.monotonic() - t0) * 1000)
    return JSONResponse(
        status_code=200,
        content={
            "results": results,
            "timed_out": False,
            "elapsed_ms": elapsed_ms,
            "search_mode": "semantic",
        },
    )


# ─── GET /retrieve/recent ────────────────────────────────────────
#
# Sprint Axis B Block 5 (Phase 1.5 conversation memory recall)。
# 直近 N 件の utterance.final / llm.final を返す。
# LIKE 検索では実現できない recency-based recall を補完する目的。
#
# stream_id:
#   - 指定時: そのストリーム内の直近 N 件 (stream_idx DESC)
#   - 未指定時: 全ストリーム横断で直近 N 件 (ts DESC) ← セッションまたぎメモリ用
#
# v0.2 (sqlite-vec) が入っても役割は共存: 時系列 + 意味、両方の
# 検索を L2 の CompositeRetriever で並行呼び出しする。
# 詳細: docs/design/coral-chronicle.md §4.3.1 / §9

_RECENT_K_DEFAULT = 5
_RECENT_K_MAX = 50


@router.get("/retrieve/recent")
async def get_retrieve_recent(
    stream_id: str | None = Query(None, description="任意: 指定時はこのストリーム内に絞る。未指定なら全ストリーム横断"),
    k: int = Query(_RECENT_K_DEFAULT, ge=1, le=_RECENT_K_MAX, description=f"上位K件（1〜{_RECENT_K_MAX}）"),
    exclude_event_ids: str | None = Query(None, description="除外する event_id のカンマ区切りリスト"),
) -> JSONResponse:
    """
    会話履歴の時系列取得エンドポイント (Lab Lounge から呼ばれる)。

    stream_id 指定時: そのストリーム内の utterance.final / llm.final を
    stream_idx DESC で上位 k 件返す (セッション内メモリ)。

    stream_id 未指定時: 全ストリーム横断で ts DESC で上位 k 件返す
    (セッションまたぎメモリ、新 run_loop でも過去セッションを参照可能)。

    query は不要 (時系列ベース)。

    exclude_event_ids: L2 は現ターンの utterance.final.event_id を渡して
    自己参照を除外する。カンマ区切り。

    Response:
      200 {
        "results": [
          {"event_id", "type", "ts", "stream_id", "score", "excerpt"},
          ...
        ],
        "timed_out": false,
        "elapsed_ms": N
      }
    """
    t0 = time.monotonic()

    exclude_list = _parse_exclude_event_ids(exclude_event_ids)
    rows = await get_recent_events(
        k=k, stream_id=stream_id, exclude_event_ids=exclude_list
    )

    results = [
        {
            "event_id": row["event_id"],
            "type": row["type"],
            "ts": row["ts"],
            "stream_id": row["stream_id"],
            "score": 1.0,  # 時系列取得なので一律 1.0 (新しさは順序で反映済み)
            "excerpt": row["excerpt"] or "",
        }
        for row in rows
    ]

    elapsed_ms = int((time.monotonic() - t0) * 1000)

    return JSONResponse(
        status_code=200,
        content={
            "results": results,
            "timed_out": False,
            "elapsed_ms": elapsed_ms,
            "search_mode": "recent",
        },
    )


# ─── GET /health ─────────────────────────────────────────────────
#
# listen しているかだけでは判定にならない。consumer のタスクが例外で終わっても API は
# 応答を続けるので、「歴史書が記録を続けているか」はタスクの生死と consumer の鮮度で見る。
# 読めていても正史へ書けていなければ記録は止まっているので、append_event の連続失敗も見る。
#
# どの状態でもストリーム名を返す。WHY: 別のモードで動いている C2 を 200 だけでは見分けられない
# ので、確認する側が「期待したストリームを読んでいるか」まで比べられるようにする。
#
# last_read_age_sec は consumer が最後に進んでからの秒数（読み取りの成功か、1 件の処理の完了）。
# キーの名前は aibyss status や起動確認が読む約束なので変えない。

@router.get("/health")
async def get_health(request: Request) -> JSONResponse:
    """
    Bus consumer が記録を続けているかを返す。

    Response:
      200 {"status": "disabled", "stream": "aibyss:events"}
          REDIS_URL が空で、consumer を動かさない構成
      200 {"status": "ok", "stream": "aibyss:events", "last_read_age_sec": 0.8}
          タスクが生きていて、consumer が最後に進んでから（XREADGROUP の成功か 1 件の処理の完了。空応答を含む）
          10 秒以内で、append_event が失敗し続けていない
      503 {"status": "degraded", "stream": "aibyss:events", "reason": "consumer_stopped",
           "last_read_age_sec": 12.3 | null}
          タスクが終了している、または起動していない
      503 {"status": "degraded", "stream": "aibyss:events", "reason": "consumer_stale",
           "last_read_age_sec": 15.1 | null}
          タスクは生きているが、consumer が 10 秒より長く進んでいない、またはまだ一度も読めていない
          （Redis 不通やグループの消失など。起動直後の最初の読み取りが返るまでもここに入る）
      503 {"status": "degraded", "stream": "aibyss:events", "reason": "append_failing",
           "last_read_age_sec": 0.8}
          読めているが、append_event が失敗し続けている（DB に書けないなど）。
          consumer が次に処理したイベントの append_event が返るまで残る（POST /events は数えない）

    reason が複数当てはまるときは consumer_stopped > consumer_stale > append_failing の順で返す。
    """
    stream = _stream_key()

    if not consumer_enabled():
        return JSONResponse(status_code=200, content={"status": "disabled", "stream": stream})

    # lifespan が置くタスク。lifespan を通らない起動では属性自体がない
    consumer_task = getattr(request.app.state, "consumer_task", None)
    age = consumer_progress_age_sec()

    if consumer_task is None or consumer_task.done():
        reason = "consumer_stopped"
    elif age is None or age > CONSUMER_STALE_AFTER_SEC:
        reason = "consumer_stale"
    elif append_failing():
        reason = "append_failing"
    else:
        return JSONResponse(
            status_code=200,
            content={"status": "ok", "stream": stream, "last_read_age_sec": age},
        )

    return JSONResponse(
        status_code=503,
        content={"status": "degraded", "stream": stream, "reason": reason, "last_read_age_sec": age},
    )
