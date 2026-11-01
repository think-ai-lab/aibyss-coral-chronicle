"""
main.py — Coral Chronicle エントリポイント

起動:
  uv run uvicorn coral_chronicle.main:app --host 127.0.0.1 --port 8100
  または
  uv run python -m coral_chronicle.main

Bus consumer は lifespan のバックグラウンドタスクとして起動する。
REDIS_URL が設定されていれば自動的に consumer が始動する。

【ロギング】
- コンソール出力: uvicorn が stdout に出力 + log_setup.py で formatter を統一
- アクセスログ: log_requests_middleware が URL デコード済みで記録
  (uvicorn.access は WARNING 以上に抑制して日本語が読める状態で出力する)
- ファイルログ: C2_LOG_TO_FILE=true (default) で logs/c2_{profile}_{timestamp}.log へ出力
"""

import asyncio
import logging
import os
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI

from .api import router
from .bus import consume_loop
from .db import _get_validator, init_db
from .log_setup import log_requests_middleware, setup_logging

logger = logging.getLogger(__name__)


def _require_readable_schema() -> None:
    """
    Event Envelope スキーマを読めることを確かめ、読めなければ起動を止める。

    WHY: スキーマは append_event のたびに使う。読めないまま起動すると全イベントの記録に
    失敗し続けるので、動き出す前に止めて、直し方が分かるエラーを出す。

    Raises:
        RuntimeError: スキーマが見つからない、読めない、またはスキーマとして不正。
    """
    try:
        _get_validator()
    except Exception as exc:
        # どの理由でも直し方の案内は同じなので、例外の種類を分けない
        raise RuntimeError(
            "Event Envelope スキーマを読めないので C2 を起動しません。"
            " 環境変数 AIBYSS_SCHEMA_PATH にスキーマファイルの絶対パスを設定するか、"
            "aibyss-workspace をこのリポジトリの兄弟ディレクトリに clone してください。"
            f" 原因: {exc}"
        ) from exc


@asynccontextmanager
async def lifespan(app: FastAPI):
    # ── ロギング初期化 (最優先、他のログを拾うため) ──────────────────
    setup_logging()

    # ── 起動時 ────────────────────────────────────────────────────
    _require_readable_schema()
    await init_db()

    # Redis Streams Consumer をバックグラウンドで起動する
    consumer_task = asyncio.create_task(consume_loop(), name="bus-consumer")
    # GET /health がタスクの生死を読めるように置く
    app.state.consumer_task = consumer_task
    logger.info("Bus consumer タスク起動")

    # Sprint Axis C: Embedding Deriver をバックグラウンドで起動する
    # (C2_EMBED_ENABLED=true 時のみ、default true)
    deriver_task: asyncio.Task | None = None
    embed_enabled = os.environ.get("C2_EMBED_ENABLED", "true").lower() == "true"
    if embed_enabled:
        from .embedder import deriver_loop
        deriver_task = asyncio.create_task(deriver_loop(), name="embedder-deriver")
        logger.info("Embedding Deriver タスク起動")
    else:
        logger.info("Embedding Deriver は C2_EMBED_ENABLED=false で無効化")

    yield

    # ── 終了時 ────────────────────────────────────────────────────
    # 全バックグラウンドタスクを cancel して wait (CancelledError は正常終了)
    for task in (consumer_task, deriver_task):
        if task is None:
            continue
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
    logger.info("全バックグラウンドタスク停止")


app = FastAPI(
    title="Coral Chronicle",
    description="A.I.byss — append-only RAW event store",
    version="0.1.0",
    lifespan=lifespan,
)

# アクセスログミドルウェア: URL デコード済みでリクエストを記録する
app.middleware("http")(log_requests_middleware)

app.include_router(router)


if __name__ == "__main__":
    port = int(os.environ.get("C2_API_PORT", 8100))
    # WHY: API は認証なしで発話の読み取りと正史への書き込みを公開している。呼び出し元は
    #      同じ機械の L2 だけなので、LAN へ出さない。
    uvicorn.run("coral_chronicle.main:app", host="127.0.0.1", port=port, reload=False)
