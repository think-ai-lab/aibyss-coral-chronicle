"""
main.py — Coral Chronicle エントリポイント

起動:
  uv run uvicorn coral_chronicle.main:app --host 0.0.0.0 --port 8100
  または
  C2_API_PORT=8100 uv run python -m coral_chronicle.main

【Step 3 向け拡張ポイント】
  lifespan に Redis Streams consumer タスクを追加する。
  consumer も同じ append_event() を呼ぶため、
  Bus 経由と POST /events 経由で二重計上は発生しない。
"""

import asyncio
import os
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI

from .api import router
from .db import init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    # ── 起動時 ────────────────────────────────────────────────────
    await init_db()

    # TODO(Step 3): Redis Streams consumer タスクをここで起動する
    # task = asyncio.create_task(bus.consume_loop())

    yield

    # ── 終了時 ────────────────────────────────────────────────────
    # TODO(Step 3): consumer タスクをキャンセルしてクリーンアップする
    # task.cancel()
    # try:
    #     await task
    # except asyncio.CancelledError:
    #     pass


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
