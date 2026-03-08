"""
db.py — SQLite append-only RAW store

責務:
  - raw_events テーブルの初期化
  - append_event(): Event Envelope を受け取り、スキーマ検証後に insert
  - stream_idx 採番（stream_id ごとに 0 始まりの連番）

stream_idx はリプレイ・タイムライン・監査における正史順序を担う
Coral Chronicle 専権フィールド。L2/V2 は Event Envelope に含めない。

【将来注意】
  v0.1 は単一プロセス前提なので asyncio.Lock で一貫性を保証できる。
  マルチプロセス / マルチワーカー構成に移行する場合は
  Optimistic Locking (SELECT MAX + retry) か DB レベルの
  SEQUENCE / シリアライズ可能トランザクションが必要。
"""

import asyncio
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import TypedDict

import aiosqlite
import jsonschema
from jsonschema.protocols import Validator as JsonschemaValidator

# ─── スキーマロード ────────────────────────────────────────────────

def _load_schema() -> dict:
    """
    Event Envelope JSON Schema を返す。

    探索順:
      1. 環境変数 AIBYSS_SCHEMA_PATH が指定されていればそのパスを使う
      2. 本リポジトリの兄弟ディレクトリ
         ../aibyss-workspace/specs/event-envelope-0.1.schema.json を探す
    """
    env_path = os.environ.get("AIBYSS_SCHEMA_PATH")
    if env_path:
        p = Path(env_path)
        if not p.is_file():
            raise FileNotFoundError(
                f"AIBYSS_SCHEMA_PATH が指定されていますが見つかりません: {p}"
            )
        return json.loads(p.read_text(encoding="utf-8"))

    # 兄弟 workspace から探索（開発環境の典型的なレイアウト用）
    here = Path(__file__).resolve()
    candidate = here.parents[3] / "aibyss-workspace" / "specs" / "event-envelope-0.1.schema.json"
    if candidate.is_file():
        return json.loads(candidate.read_text(encoding="utf-8"))

    raise FileNotFoundError(
        "Event Envelope スキーマが見つかりません。"
        " 環境変数 AIBYSS_SCHEMA_PATH にスキーマファイルの絶対パスを設定してください。"
        f" (探索パス: {candidate})"
    )

_SCHEMA: dict | None = None
_VALIDATOR: JsonschemaValidator | None = None

def _get_validator() -> JsonschemaValidator:
    global _SCHEMA, _VALIDATOR
    if _VALIDATOR is None:
        _SCHEMA = _load_schema()
        cls = jsonschema.validators.validator_for(_SCHEMA)
        cls.check_schema(_SCHEMA)
        _VALIDATOR = cls(_SCHEMA)  # type: ignore[assignment]
    return _VALIDATOR


# ─── DB 初期化 ────────────────────────────────────────────────────

DB_PATH: str = os.environ.get("C2_DB_PATH", "./data/c2.db")

def _db_path() -> str:
    return os.environ.get("C2_DB_PATH", DB_PATH)

async def init_db(db_path: str | None = None) -> None:
    """raw_events テーブルとインデックスを冪等に作成する。"""
    path = db_path or _db_path()
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    async with aiosqlite.connect(path) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS raw_events (
                event_id    TEXT PRIMARY KEY,
                ver         TEXT NOT NULL,
                ts          TEXT NOT NULL,
                stream_id   TEXT NOT NULL,
                session_id  TEXT NOT NULL,
                trace_id    TEXT NOT NULL,
                type        TEXT NOT NULL,
                source      TEXT NOT NULL,
                payload     TEXT NOT NULL,
                seq         INTEGER,
                links       TEXT,
                ingested_at TEXT NOT NULL,
                stream_idx  INTEGER NOT NULL
            )
        """)
        # タイムライン取得の主クエリ用（stream_id ごとの stream_idx 昇順）
        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_timeline
                ON raw_events (stream_id, stream_idx)
        """)
        # type 絞り込み用
        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_type
                ON raw_events (type)
        """)
        await db.commit()


# ─── stream_idx 採番ロック ─────────────────────────────────────────
#
# v0.1: 単一プロセス内の asyncio タスクが並行 append しても
#       stream_id ごとの連番が壊れないよう Lock で保護する。
#
# 将来: マルチプロセス / マルチワーカー移行時はこの Lock だけでは
#       不十分。DB レベルのシリアライズ可能トランザクションか
#       Redis 等の分散ロックへの置き換えが必要。

_idx_lock: asyncio.Lock | None = None

def _get_idx_lock() -> asyncio.Lock:
    global _idx_lock
    if _idx_lock is None:
        _idx_lock = asyncio.Lock()
    return _idx_lock


# ─── append_event 戻り値 ─────────────────────────────────────────

class AppendResult(TypedDict):
    inserted: bool
    event_id: str
    stream_id: str
    stream_idx: int | None  # inserted=False の場合は None


# ─── append_event ─────────────────────────────────────────────────

async def append_event(event: dict, db_path: str | None = None) -> AppendResult:
    """
    Event Envelope をスキーマ検証して raw_events に追記する。

    - 重複 event_id は insert せず inserted=False を返す（冪等）。
    - stream_idx は stream_id ごと 0 始まりで C2 が採番する（正史順序）。
    - Event Envelope に stream_idx を含めてはならない（schema additionalProperties=false）。

    Raises:
        jsonschema.ValidationError: スキーマ検証失敗
    """
    # ── スキーマ検証 ───────────────────────────────────────────────
    _get_validator().validate(event)

    path = db_path or _db_path()
    event_id = event["event_id"]
    stream_id = event["stream_id"]

    async with _get_idx_lock():
        async with aiosqlite.connect(path) as db:
            # 重複チェック
            cursor = await db.execute(
                "SELECT 1 FROM raw_events WHERE event_id = ?", (event_id,)
            )
            if await cursor.fetchone() is not None:
                return AppendResult(inserted=False, event_id=event_id, stream_id=stream_id, stream_idx=None)

            # stream_id 内の次の stream_idx を決定
            cursor = await db.execute(
                "SELECT MAX(stream_idx) FROM raw_events WHERE stream_id = ?",
                (stream_id,),
            )
            row = await cursor.fetchone()
            next_idx = 0 if row[0] is None else row[0] + 1

            ingested_at = datetime.now(timezone.utc).isoformat()

            await db.execute(
                """
                INSERT INTO raw_events
                    (event_id, ver, ts, stream_id, session_id, trace_id,
                     type, source, payload, seq, links, ingested_at, stream_idx)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    event_id,
                    event["ver"],
                    event["ts"],
                    stream_id,
                    event["session_id"],
                    event["trace_id"],
                    event["type"],
                    event["source"],
                    json.dumps(event["payload"], ensure_ascii=False),
                    event.get("seq"),
                    json.dumps(event.get("links"), ensure_ascii=False) if event.get("links") is not None else None,
                    ingested_at,
                    next_idx,
                ),
            )
            await db.commit()

    return AppendResult(inserted=True, event_id=event_id, stream_id=stream_id, stream_idx=next_idx)


# ─── get_timeline ────────────────────────────────────────────────

async def get_timeline(
    stream_id: str,
    t0: str | None = None,
    t1: str | None = None,
    types: list[str] | None = None,
    db_path: str | None = None,
) -> list[dict]:
    """
    stream_id に属するイベントを stream_idx ASC で返す。

    t0 / t1 は ts フィールド（ISO 8601）による絞り込み。
    types は type フィールドによる絞り込み（複数指定可）。
    """
    path = db_path or _db_path()

    conditions = ["stream_id = ?"]
    params: list = [stream_id]

    if t0:
        conditions.append("ts >= ?")
        params.append(t0)
    if t1:
        conditions.append("ts <= ?")
        params.append(t1)
    if types:
        placeholders = ",".join("?" * len(types))
        conditions.append(f"type IN ({placeholders})")
        params.extend(types)

    where = " AND ".join(conditions)

    async with aiosqlite.connect(path) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            f"SELECT * FROM raw_events WHERE {where} ORDER BY stream_idx ASC",
            params,
        )
        rows = await cursor.fetchall()

    result = []
    for row in rows:
        d = dict(row)
        d["payload"] = json.loads(d["payload"])
        if d["links"] is not None:
            d["links"] = json.loads(d["links"])
        result.append(d)
    return result
