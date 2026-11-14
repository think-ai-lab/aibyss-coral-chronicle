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
from .db import _db_path, _get_validator, init_db, probe_db_writable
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


async def _require_writable_db() -> None:
    """
    DB に書けることを確かめ、読み取り専用などで書けなければ起動を止める。

    WHY: init_db は既存のテーブルに書かないので、読み取り専用の DB でも通る。動き出すと 200 ok を返したまま、
    次の 3 件を ack で失うまで誰も気づかない。連続失敗の数はプロセスの中にしかないので、再起動すると
    原因が残ったまま 200 へ戻ってしまう。

    確かめ方は db.probe_db_writable（0 行の更新。ファイルは変えない）で、consumer が毒の 1 件を見分けるときと同じ。

    ロックでは止めない。別プロセスの保守などで一時的なことがあり、続けば GET /health の append_failing が知らせる。

    Raises:
        RuntimeError: DB に書けない（読み取り専用の属性や権限など、ロック以外の理由）。
    """
    path = _db_path()
    probe = await probe_db_writable(path)
    if probe.status == "locked":
        logger.warning("DB がロックされているので、書けるかを確かめられませんでした: %s", path)
        return
    if probe.status != "ok":
        raise RuntimeError(
            f"DB に書けないので C2 を起動しません: {path}"
            " ファイルの読み取り専用の属性と権限を確かめるか、C2_DB_PATH を直してください。"
            f" 原因: {probe.error}"
        ) from probe.error


def _report_consumer_exit(task: asyncio.Task) -> None:
    """
    consumer のタスクが例外で終わったら、その時点で critical のログに残す。

    WHY: consumer は Redis の切断やタイムアウトでは終わらず、待ってからやり直す。それでも終わったなら想定外の
    故障で、自動では戻らない（GET /health は consumer_stopped を返す）。終了処理まで待つと、原因の時刻が分からない。

    Args:
        task: 終わった consumer のタスク。cancel で終わったときは何もしない。
    """
    if task.cancelled():
        return
    exc = task.exception()
    if exc is not None:
        logger.critical(
            "Bus consumer が例外で止まりました。記録は再開しないので、原因を確かめて C2 を再起動してください: %r",
            exc,
            exc_info=exc,
        )


@asynccontextmanager
async def lifespan(app: FastAPI):
    # ── ロギング初期化 (最優先、他のログを拾うため) ──────────────────
    setup_logging()

    # ── 起動時 ────────────────────────────────────────────────────
    _require_readable_schema()
    await init_db()
    await _require_writable_db()

    # Redis Streams Consumer をバックグラウンドで起動する
    consumer_task = asyncio.create_task(consume_loop(), name="bus-consumer")
    consumer_task.add_done_callback(_report_consumer_exit)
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
    # 全バックグラウンドタスクを cancel してから、まとめて待つ。
    # WHY: 1 つずつ await すると、先に例外で終わっていた consumer の例外がそこで上がり、後ろの deriver の
    #      cancel が飛ばされる（uvicorn に Application shutdown failed が出る）。例外は done callback と
    #      下の警告で記録済みなので、終了処理そのものは失敗させない。
    tasks = [task for task in (consumer_task, deriver_task) if task is not None]
    for task in tasks:
        task.cancel()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    for task, result in zip(tasks, results):
        if isinstance(result, Exception):
            logger.warning("終了時に %s は例外で終わっていました: %r", task.get_name(), result)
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
