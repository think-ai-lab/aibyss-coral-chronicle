"""
main.py — Coral Chronicle エントリポイント

起動:
  uv run uvicorn coral_chronicle.main:app --host 0.0.0.0 --port 8100
  または
  uv run python -m coral_chronicle.main

Bus consumer は lifespan のバックグラウンドタスクとして起動する。
REDIS_URL が設定されていれば自動的に consumer が始動する。
"""

import asyncio
import logging
import os
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI

from .api import router
from .bus import consume_loop
from .db import init_db

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # ── 起動時 ────────────────────────────────────────────────────
    await init_db()

    # Redis Streams Consumer をバックグラウンドで起動する
    consumer_task = asyncio.create_task(consume_loop(), name="bus-consumer")
    logger.info("Bus consumer タスク起動")

    yield

    # ── 終了時 ────────────────────────────────────────────────────
    consumer_task.cancel()
    try:
        await consumer_task
    except asyncio.CancelledError:
        pass
    logger.info("Bus consumer タスク停止")


app = FastAPI(
    title="Coral Chronicle",
    description="A.I.byss — append-only RAW event store",
    version="0.1.0",
    lifespan=lifespan,
)

app.include_router(router)


if __name__ == "__main__":
    port = int(os.environ.get("C2_API_PORT", 8100))
    uvicorn.run("coral_chronicle.main:app", host="0.0.0.0", port=port, reload=False)
