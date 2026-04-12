"""
embedder.py — Embedding Deriver (非同期バックグラウンドタスク)

Sprint Axis C (v0.2) の中核。Redis consumer が append_event で raw_events に
1 件書いた直後に、この Deriver が非同期でバッチ embedding を生成する。

【データフロー】
  1. bus.py._process_message が append 成功 → enqueue_for_embedding(event_id, type)
  2. モジュール内 asyncio.Queue に event_id が積まれる
  3. deriver_loop がバッチで払い出し
     - BATCH_SIZE 件貯まるか BATCH_WAIT_MS 経過するまで待機
  4. raw_events から text を取得
  5. embedder_client.embed_batch_voyage でベクトル化
  6. db.insert_embedding で embeddings + raw_events_vec に保存
  7. エラー時はログに残して次のバッチへ (reindex.py で後から再生成可能)

【再生成可能性の保証】
  Deriver は raw_events を読み取り専用で参照。embeddings / raw_events_vec
  が壊れても raw_events が無事なら scripts/reindex.py で完全復元できる。

【環境変数】
  C2_EMBED_ENABLED       (default true):  Deriver を有効化するか (false で Deriver 自体が起動しない)
  C2_EMBED_BATCH_SIZE    (default 8):     1 バッチの最大件数
  C2_EMBED_BATCH_WAIT_MS (default 500):   バッチが満たない場合の待機時間
  C2_EMBED_QUEUE_MAX     (default 1000):  Queue のバックプレッシャー上限
  C2_EMBEDDING_MODEL     (default "voyage-4-large"): embedder_client へ渡すモデル
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from typing import Iterable

import aiosqlite

from .db import (
    SEARCHABLE_EVENT_TYPES,
    _db_path,
    extract_response_text,
    get_embedding_model,
    insert_embedding,
)
from .embedder_client import VoyageAuthError, VoyageEmbeddingError, embed_batch_voyage

logger = logging.getLogger("coral_chronicle.embedder")


DEFAULT_BATCH_SIZE = 8
DEFAULT_BATCH_WAIT_MS = 500
DEFAULT_QUEUE_MAX = 1000


# ─── モジュールレベルのキュー (lifespan で初期化、bus から enqueue される) ─────
_embedding_queue: asyncio.Queue[str] | None = None


def get_queue() -> asyncio.Queue[str]:
    """
    embedding 対象の event_id を溜めるキュー。

    遅延初期化: 初回呼び出し時にキューを作る。現在のイベントループに紐づくので
    lifespan 外から呼ぶと別ループに属する可能性がある点に注意。
    テストでは各テストの setup で reset_queue() を呼んでリセットする。
    """
    global _embedding_queue
    if _embedding_queue is None:
        max_size = int(os.environ.get("C2_EMBED_QUEUE_MAX", DEFAULT_QUEUE_MAX))
        _embedding_queue = asyncio.Queue(maxsize=max_size)
    return _embedding_queue


def reset_queue() -> None:
    """テスト用: キューをリセットする。本番コードでは呼ばない。"""
    global _embedding_queue
    _embedding_queue = None


def enqueue_for_embedding(event_id: str, event_type: str) -> None:
    """
    Consumer の _process_message から append_event 成功後に呼ばれる。

    - utterance.final / llm.final 以外は無視する (検索対象外の type)
    - キューが満杯の場合は警告ログを出して握り潰す (XACK を止めない)
    - C2_EMBED_ENABLED=false のときは何もしない (Deriver 自体が動いていない)
    """
    if os.environ.get("C2_EMBED_ENABLED", "true").lower() != "true":
        return

    if event_type not in SEARCHABLE_EVENT_TYPES:
        return

    q = get_queue()
    try:
        q.put_nowait(event_id)
    except asyncio.QueueFull:
        logger.warning(
            "embedding queue full (maxsize=%d) → dropping event_id=%s",
            q.maxsize, event_id,
        )


# ─── バッチ払い出し ─────────────────────────────────────────────


async def _drain_batch(
    queue: asyncio.Queue[str],
    batch_size: int,
    wait_ms: int,
) -> list[str]:
    """
    キューから最大 batch_size 件の event_id を取り出す。

    動作:
      1. 1 件目は queue.get() で無限ブロッキング待機 (キューが空なら待つ)
      2. 2 件目以降は wait_ms の予算内で asyncio.wait_for で取得
      3. タイムアウトしたらそこまでで払い出し

    これにより「バッチが満たないまま長時間待たせる」ことを防ぎつつ、
    バースト的に投入される場合は効率的にまとめられる。
    """
    first = await queue.get()
    batch = [first]

    deadline = asyncio.get_running_loop().time() + (wait_ms / 1000.0)
    while len(batch) < batch_size:
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            break
        try:
            event_id = await asyncio.wait_for(queue.get(), timeout=remaining)
            batch.append(event_id)
        except asyncio.TimeoutError:
            break

    return batch


async def _fetch_texts_for_batch(event_ids: list[str]) -> list[tuple[str, str]]:
    """
    raw_events から指定 event_id 群の payload.text を取得する。

    Returns:
        [(event_id, text), ...] のリスト。text が空文字/None の event は除外する。
        event_id の順序は入力と必ずしも一致しない。
    """
    if not event_ids:
        return []

    placeholders = ",".join("?" * len(event_ids))
    async with aiosqlite.connect(_db_path()) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            f"""
            SELECT event_id, json_extract(payload, '$.text') AS text
            FROM raw_events
            WHERE event_id IN ({placeholders})
            """,
            event_ids,
        )
        rows = await cursor.fetchall()

    result: list[tuple[str, str]] = []
    for row in rows:
        text = row["text"]
        if not text or not isinstance(text, str):
            continue
        # TD-5: llm.final の JSON payload から response フィールドを抽出
        text = extract_response_text(text)
        result.append((row["event_id"], text))
    return result


async def _process_batch(event_ids: list[str]) -> None:
    """
    1 バッチの embedding 生成と保存。失敗時は例外をログに残して次のバッチへ。
    """
    if not event_ids:
        return

    try:
        pairs = await _fetch_texts_for_batch(event_ids)
    except Exception as exc:
        logger.error(
            "batch fetch failed (ids=%s): %s",
            event_ids, exc,
        )
        return

    if not pairs:
        logger.info("batch has no embeddable text (all events skipped)")
        return

    texts = [p[1] for p in pairs]
    ids = [p[0] for p in pairs]
    # モデル名は db.get_embedding_model() で統一的に解決する (.env の変更が即反映される)
    model = get_embedding_model()

    try:
        embeddings = await embed_batch_voyage(
            texts, model=model, input_type="document"
        )
    except VoyageAuthError as exc:
        # 設定ミスは全体停止案件。ログだけ残して Deriver は続行
        # (reindex で後から再試行可能)
        logger.error("Voyage auth error (batch dropped): %s", exc)
        return
    except VoyageEmbeddingError as exc:
        logger.error(
            "Voyage embedding failed for batch of %d events: %s",
            len(texts), exc,
        )
        return
    except Exception as exc:
        logger.exception("unexpected error during Voyage embedding: %s", exc)
        return

    # 1 件ずつ insert_embedding (トランザクションは各 insert 内で閉じる)
    success = 0
    for event_id, vector in zip(ids, embeddings):
        try:
            await insert_embedding(event_id, vector, model=model)
            success += 1
        except Exception as exc:
            logger.error(
                "insert_embedding failed event_id=%s: %s",
                event_id, exc,
            )

    logger.info(
        "batch processed: %d/%d embeddings stored (model=%s)",
        success, len(texts), model,
    )


# ─── メインループ (lifespan から起動) ──────────────────────────


async def deriver_loop() -> None:
    """
    Embedding Deriver のメインループ。C2 lifespan から asyncio.create_task で起動される。

    シャットダウン時は CancelledError を受け取って正常終了する。
    バッチ処理中にキャンセルが来た場合は、そのバッチは完了させてから終了する
    (in-flight のデータを失わないため)。
    """
    batch_size = int(os.environ.get("C2_EMBED_BATCH_SIZE", DEFAULT_BATCH_SIZE))
    wait_ms = int(os.environ.get("C2_EMBED_BATCH_WAIT_MS", DEFAULT_BATCH_WAIT_MS))
    queue = get_queue()

    logger.info(
        "Embedding Deriver loop 開始 (batch_size=%d wait_ms=%d queue_max=%d)",
        batch_size, wait_ms, queue.maxsize,
    )

    try:
        while True:
            batch = await _drain_batch(queue, batch_size, wait_ms)
            try:
                await _process_batch(batch)
            except Exception as exc:
                logger.exception(
                    "batch processing crashed, continuing: %s", exc,
                )
    except asyncio.CancelledError:
        logger.info("Embedding Deriver loop 停止 (cancelled)")
        raise
