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
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple, TypedDict

import aiosqlite
import jsonschema
from jsonschema.protocols import Validator as JsonschemaValidator

logger = logging.getLogger("coral_chronicle.db")

# ─── Embedding モデル / 次元の動的解決 ────────────────────────────────
#
# Sprint Axis C (v0.2) では voyage-4-large (1024 次元) を default にしているが、
# 他の Voyage モデルに .env 編集だけで切り替えられるようにしている。
#
# 解決順序 (get_embedding_dim):
#   1. env C2_EMBEDDING_DIM が明示されていればそれ (Matryoshka 等の手動上書き)
#   2. そうでなければ env C2_EMBEDDING_MODEL から KNOWN_MODEL_DIMS で引く
#   3. 未知モデル + dim 未指定 → WARNING ログ + DEFAULT_EMBEDDING_DIM (1024)
#
# モデル変更の実運用フロー:
#   1) .env で C2_EMBEDDING_MODEL を書き換え (例: voyage-3-lite)
#   2) C2 を再起動 → init_db が raw_events_vec の既存 dim を検出し、
#      不一致なら DROP + 新 dim で CREATE (WARNING ログ付き)
#   3) `uv run python -m scripts.reindex` で新モデル用の embeddings を生成
#
# raw_events は一切変更されない (再生成可能性の不変条件、§9.1)。

DEFAULT_EMBEDDING_MODEL = "voyage-4-large"
DEFAULT_EMBEDDING_DIM = 1024

# 既知の Voyage モデル → 自然次元のマッピング。
# 未知モデルを指定された場合は default 1024 + warning になる。
# 新モデル追加時はここに追記するだけで .env 切替に対応できる。
KNOWN_MODEL_DIMS: dict[str, int] = {
    "voyage-4-large":        1024,  # Sprint Axis C default
    "voyage-3-large":        1024,  # Matryoshka: 256/512/1024/2048 (output_dimension 未対応)
    "voyage-3":              1024,
    "voyage-3-lite":         512,
    "voyage-2":              1024,
    "voyage-large-2":        1536,
    "voyage-code-2":         1536,
    "voyage-multilingual-2": 1024,
}


def get_embedding_model() -> str:
    """環境変数 C2_EMBEDDING_MODEL を返す。未設定なら DEFAULT_EMBEDDING_MODEL。"""
    return os.environ.get("C2_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL).strip() or DEFAULT_EMBEDDING_MODEL


def get_embedding_dim() -> int:
    """
    現在の設定から embedding 次元を決定する。

    優先順位:
      1. env C2_EMBEDDING_DIM (明示上書き、int にパースできれば採用)
      2. env C2_EMBEDDING_MODEL が KNOWN_MODEL_DIMS にある → 対応次元
      3. それ以外 → WARNING ログ + DEFAULT_EMBEDDING_DIM (1024)
    """
    explicit = os.environ.get("C2_EMBEDDING_DIM", "").strip()
    if explicit:
        try:
            dim = int(explicit)
            if dim > 0:
                return dim
            logger.warning(
                "C2_EMBEDDING_DIM=%r は正の整数ではありません、model マッピングにフォールバックします",
                explicit,
            )
        except ValueError:
            logger.warning(
                "C2_EMBEDDING_DIM=%r は int にパースできません、model マッピングにフォールバックします",
                explicit,
            )

    model = get_embedding_model()
    if model in KNOWN_MODEL_DIMS:
        return KNOWN_MODEL_DIMS[model]

    logger.warning(
        "未知の embedding モデル %r、default %d を使用します。"
        "明示したい場合は .env に C2_EMBEDDING_DIM=<int> を追加してください。",
        model,
        DEFAULT_EMBEDDING_DIM,
    )
    return DEFAULT_EMBEDDING_DIM


class VecExtensionNotAvailable(RuntimeError):
    """sqlite-vec 拡張がロードできない環境 (Windows Python 3.12 以外の env 等)。
    呼び出し元は LIKE fallback に降格すること。"""


async def _detect_existing_vec_dim(db: aiosqlite.Connection) -> int | None:
    """
    sqlite_master から既存 raw_events_vec の CREATE VIRTUAL TABLE SQL を読み、
    FLOAT[N] の N を抽出する。テーブルが存在しない、または SQL が parse できない
    場合は None を返す。
    """
    cursor = await db.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='raw_events_vec'"
    )
    row = await cursor.fetchone()
    if row is None or row[0] is None:
        return None

    import re
    match = re.search(r"FLOAT\s*\[\s*(\d+)\s*\]", row[0], re.IGNORECASE)
    if match:
        return int(match.group(1))

    logger.warning(
        "raw_events_vec は存在するが SQL から次元を取得できませんでした: %s",
        row[0],
    )
    return None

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


class WriteProbe(NamedTuple):
    """
    DB に書けるかを確かめた結果。

    status:
      "ok"         … 書ける
      "locked"     … 別の接続がロックを持っていて、確かめられなかった
      "unwritable" … 書けない（読み取り専用の属性や権限、テーブルがない、ディスクの不調など、ロック以外の理由）
    error: 確かめるときに出た例外（ok なら None）
    """

    status: str
    error: Exception | None = None


async def probe_db_writable(db_path: str | None = None) -> WriteProbe:
    """
    DB に書けるかを、ファイルを変えずに確かめる。

    0 行の UPDATE で書き込みの経路を通す。BEGIN IMMEDIATE は読み取り専用の DB でも成功するので使えない。
    確かめるだけなので、ロックは既定の 5 秒も待たない。

    WHY: 起動時の確認（main.py）と、保存に失敗し続ける 1 件が「その 1 件の問題」か「DB 全体の故障」かの
    見分け（bus.py）で、同じ判定を使う。

    Args:
        db_path: 確かめる DB。省略時は C2_DB_PATH。

    Returns:
        WriteProbe
    """
    path = db_path or _db_path()
    try:
        async with aiosqlite.connect(path, timeout=1) as db:
            try:
                await db.execute("UPDATE raw_events SET ver = ver WHERE 0")
            except aiosqlite.OperationalError as exc:
                if "locked" in str(exc):
                    return WriteProbe("locked", exc)
                return WriteProbe("unwritable", exc)
            await db.rollback()
    except (aiosqlite.Error, OSError) as exc:
        return WriteProbe("unwritable", exc)
    return WriteProbe("ok")

async def _ensure_vec_extension(db: aiosqlite.Connection) -> None:
    """
    aiosqlite の接続に sqlite-vec 拡張をロードする。

    Sprint Axis C の核心: init_db および semantic 検索関連の
    ヘルパーが使う接続に対して、この関数を呼んで拡張を有効化する必要がある。

    Raises:
        VecExtensionNotAvailable: この環境の Python sqlite3 が拡張ロードをサポートしない場合。
            呼び出し元は LIKE 検索にフォールバックすること。
    """
    try:
        import sqlite_vec
    except ImportError as exc:
        raise VecExtensionNotAvailable(
            f"sqlite-vec パッケージが未インストール: {exc}"
        ) from exc

    try:
        await db.enable_load_extension(True)
    except AttributeError as exc:
        raise VecExtensionNotAvailable(
            "Python の sqlite3 が拡張ロードをサポートしていません "
            "(enable_load_extension 不在)"
        ) from exc

    try:
        await db.load_extension(sqlite_vec.loadable_path())
    except Exception as exc:
        raise VecExtensionNotAvailable(
            f"sqlite-vec の load_extension 失敗: {exc}"
        ) from exc

    # セキュリティのため拡張ロードは使い終わったら無効化しておく
    await db.enable_load_extension(False)


async def init_db(db_path: str | None = None) -> None:
    """raw_events テーブルとインデックス、および (可能なら) embeddings
    関連の派生テーブルを冪等に作成する。

    sqlite-vec 拡張がロードできない環境では embeddings テーブルのみ作成して
    raw_events_vec 仮想テーブルの作成はスキップ (LIKE fallback で動作継続)。
    """
    path = db_path or _db_path()
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    async with aiosqlite.connect(path) as db:
        # ── raw_events (既存) ────────────────────────────────────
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

        # ── embeddings (v0.2 派生テーブル) ────────────────────────
        # 拡張ロード前でも普通の SQL なので作成できる
        await db.execute("""
            CREATE TABLE IF NOT EXISTS embeddings (
                event_id    TEXT NOT NULL,
                model       TEXT NOT NULL,
                dim         INTEGER NOT NULL,
                vector      BLOB NOT NULL,
                embedded_at TEXT NOT NULL,
                PRIMARY KEY (event_id, model),
                FOREIGN KEY (event_id) REFERENCES raw_events(event_id)
            )
        """)
        await db.execute("""
            CREATE INDEX IF NOT EXISTS idx_embeddings_model
                ON embeddings (model)
        """)
        await db.commit()

        # ── raw_events_vec (sqlite-vec 仮想テーブル) ──────────────
        # 拡張ロードを試行して、可能なら仮想テーブルを作成
        try:
            await _ensure_vec_extension(db)

            # 起動時ログ: 現在の model / dim を明示 (運用ミス防止)
            current_model = get_embedding_model()
            current_dim = get_embedding_dim()
            logger.info(
                "Embedding 設定: model=%s dim=%d",
                current_model,
                current_dim,
            )

            # 既存 raw_events_vec の次元を検出し、現在の設定と不一致なら rebuild
            existing_dim = await _detect_existing_vec_dim(db)
            if existing_dim is not None and existing_dim != current_dim:
                logger.warning(
                    "raw_events_vec dim 不一致: existing=%d configured=%d → "
                    "DROP + CREATE で再構築します。過去の embeddings は "
                    "scripts/reindex.py で新モデル用に再生成してください。",
                    existing_dim,
                    current_dim,
                )
                await db.execute("DROP TABLE raw_events_vec")
                await db.commit()

            await db.execute(f"""
                CREATE VIRTUAL TABLE IF NOT EXISTS raw_events_vec USING vec0(
                    event_id TEXT PRIMARY KEY,
                    embedding FLOAT[{current_dim}]
                )
            """)
            await db.commit()
            logger.info(
                "sqlite-vec 拡張ロード完了、raw_events_vec テーブル作成済 (dim=%d)",
                current_dim,
            )
        except VecExtensionNotAvailable as exc:
            logger.warning(
                "sqlite-vec 拡張が利用不可、semantic 検索は無効化されます: %s",
                exc,
            )
            # embeddings テーブルだけあっても semantic 検索は動かないが、
            # LIKE fallback が効くので応答は継続可能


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


# ─── search_events_like (Block 4 / RAG v0.1) ─────────────────────
#
# /retrieve エンドポイント用の最小検索実装。
#
# - 対象 type: utterance.final / llm.final のみ (意味的な会話内容を持つ)
# - 検索方式: payload.text への SQL LIKE (部分一致)
# - スコア: 一致したら 1.0 固定 (LIKE は 0/1 判定)
# - 並び: stream_idx DESC (新しい順)
#
# v0.2 で sqlite-vec + voyage-4-large に置き換える予定 (派生テーブル
# `embeddings` と `raw_events_vec` を追加)。raw_events のスキーマは
# 変更せず、派生データはいつでも RAW から再生成可能とする
# (docs/design/coral-chronicle.md §9 参照)。

SEARCHABLE_EVENT_TYPES = ("utterance.final", "llm.final")


def extract_response_text(raw_text: str) -> str:
    """
    llm.final の payload.text が JSON 構造 (例: {"emotion":{...},"response":"..."})
    の場合、内部の response フィールドだけを返す。
    utterance.final 等のプレーンテキストはそのまま通す。

    L2 TTS 側の _parse_voicepeak_json() (tts.py) と同じ判定だが、
    C2 側では全角→半角変換やマークダウン除去は不要 (raw_events に格納された
    元の LLM 出力をそのまま受け取るため)。

    用途:
      - embedder._fetch_texts_for_batch(): Voyage に送る text をクリーンに
      - scripts/reindex._fetch_candidate_batch(): 同上
      - search_events_like / get_recent_events / search_events_semantic: L2 に返す excerpt をクリーンに

    例外を絶対に投げない設計。hot path (embedding + 検索) の全経路で使う。
    """
    if not isinstance(raw_text, str) or not raw_text.strip():
        return raw_text or ""
    try:
        obj = json.loads(raw_text)
    except (ValueError, TypeError):
        return raw_text  # プレーンテキスト (utterance.final 等)
    if isinstance(obj, dict) and "response" in obj:
        return str(obj["response"])
    return raw_text  # JSON だが response フィールドが無い → データ損失防止でそのまま


async def search_events_like(
    q: str,
    k: int = 5,
    stream_id: str | None = None,
    exclude_event_ids: list[str] | None = None,
    db_path: str | None = None,
) -> list[dict]:
    """
    payload.text に q を含むイベントを LIKE 検索する。

    Args:
        q: 検索クエリ (空文字列は呼び出し元で弾くこと)
        k: 上位件数 (1 以上)
        stream_id: 特定ストリームに絞る場合に指定
        exclude_event_ids: 除外する event_id のリスト (None/空ならスキップ)。
            L2 は現ターンの utterance.final.event_id を渡してナルシシスティック RAG を防ぐ。
        db_path: テスト用 DB パス上書き

    Returns:
        [
            {
                "event_id": "...",
                "type": "utterance.final",
                "ts": "...",
                "stream_id": "...",
                "stream_idx": 3,
                "excerpt": "payload.text の中身",
            },
            ...
        ]
        スコアは呼び出し側で付与する (本関数は DB 行の整形のみ)。
    """
    path = db_path or _db_path()

    conditions = [
        f"type IN ({','.join('?' * len(SEARCHABLE_EVENT_TYPES))})",
        "json_extract(payload, '$.text') LIKE ?",
    ]
    params: list = [*SEARCHABLE_EVENT_TYPES, f"%{q}%"]

    if stream_id:
        conditions.append("stream_id = ?")
        params.append(stream_id)

    if exclude_event_ids:
        placeholders = ",".join("?" * len(exclude_event_ids))
        conditions.append(f"event_id NOT IN ({placeholders})")
        params.extend(exclude_event_ids)

    where = " AND ".join(conditions)
    params.append(int(k))

    async with aiosqlite.connect(path) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            f"""
            SELECT event_id, type, ts, stream_id, stream_idx,
                   json_extract(payload, '$.text') AS excerpt
            FROM raw_events
            WHERE {where}
            ORDER BY stream_idx DESC
            LIMIT ?
            """,
            params,
        )
        rows = await cursor.fetchall()

    # TD-5: llm.final の JSON payload から response フィールドを抽出 (excerpt クリーニング)
    results = []
    for row in rows:
        d = dict(row)
        if d.get("excerpt"):
            d["excerpt"] = extract_response_text(d["excerpt"])
        results.append(d)
    return results


# ─── get_recent_events (Block 5 / RAG v0.1 Phase 1.5) ────────────
#
# /retrieve/recent エンドポイント用の時系列取得実装。
#
# - utterance.final / llm.final を時系列 DESC で上位 k 件返す
# - stream_id 指定時: そのストリーム内の直近 N 件 (セッション内メモリ)
# - stream_id 未指定時: 全ストリーム横断で直近 N 件 (セッションまたぎメモリ)
# - query 不要 (時系列ベース、ユーザーの発話内容に依存しない)
# - 「さっき何の話してた?」「前回は何話してた?」系の会話メモリリコールを可能にする
#
# LIKE 検索 (search_events_like) では実現できない recency-based recall
# を補完する目的で v0.1 Phase 1.5 で追加。v0.2 の sqlite-vec + voyage
# が入っても役割は共存する (時系列 + 意味、両方の検索を並行呼び出し)。
#
# セッション跨ぎ (global scope):
#   L2 は `L2_C2_RECENT_SCOPE=global` (default) で stream_id を渡さずに呼び出し、
#   C2 は全ストリームの最新イベントを返す。前回の run_loop セッションで話した
#   内容を、新しいセッションの冒頭でも参照できる。


async def get_recent_events(
    k: int = 5,
    stream_id: str | None = None,
    exclude_event_ids: list[str] | None = None,
    db_path: str | None = None,
) -> list[dict]:
    """
    最新 utterance.final / llm.final を時系列 DESC で返す。

    Args:
        k: 上位件数 (1 以上)
        stream_id: 特定ストリームに絞る場合に指定。None の場合は全ストリーム横断。
        exclude_event_ids: 除外する event_id のリスト (None/空ならスキップ)。
            L2 は現ターンの utterance.final.event_id を渡してナルシシスティック RAG を防ぐ。
        db_path: テスト用 DB パス上書き

    Returns:
        [
            {
                "event_id": "...",
                "type": "utterance.final",
                "ts": "...",
                "stream_id": "...",
                "stream_idx": 3,
                "excerpt": "payload.text の中身",
            },
            ...
        ]
        スコアは呼び出し側で付与する (本関数は DB 行の整形のみ)。

    ソート順:
        - stream_id 指定時: stream_idx DESC (ストリーム内の順序)
        - stream_id 未指定時: ts DESC (時刻順、複数ストリームのイベントを統合するため)
    """
    path = db_path or _db_path()

    conditions = [
        f"type IN ({','.join('?' * len(SEARCHABLE_EVENT_TYPES))})",
    ]
    params: list = [*SEARCHABLE_EVENT_TYPES]

    if stream_id:
        conditions.append("stream_id = ?")
        params.append(stream_id)
        # 単一ストリーム内なら stream_idx が正しい順序
        order_clause = "ORDER BY stream_idx DESC"
    else:
        # 複数ストリーム横断なら ts で時系列ソート
        order_clause = "ORDER BY ts DESC"

    if exclude_event_ids:
        placeholders = ",".join("?" * len(exclude_event_ids))
        conditions.append(f"event_id NOT IN ({placeholders})")
        params.extend(exclude_event_ids)

    where = " AND ".join(conditions)
    params.append(int(k))

    async with aiosqlite.connect(path) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(
            f"""
            SELECT event_id, type, ts, stream_id, stream_idx,
                   json_extract(payload, '$.text') AS excerpt
            FROM raw_events
            WHERE {where}
            {order_clause}
            LIMIT ?
            """,
            params,
        )
        rows = await cursor.fetchall()

    # TD-5: llm.final の JSON payload から response フィールドを抽出 (excerpt クリーニング)
    results = []
    for row in rows:
        d = dict(row)
        if d.get("excerpt"):
            d["excerpt"] = extract_response_text(d["excerpt"])
        results.append(d)
    return results


# 後方互換のエイリアス (初版 Block 5 で使用していた名前)
get_recent_events_by_stream = get_recent_events


# ═══════════════════════════════════════════════════════════════════
# Sprint Axis C (v0.2): embeddings + sqlite-vec 意味検索
# ═══════════════════════════════════════════════════════════════════


async def insert_embedding(
    event_id: str,
    vector: list[float],
    model: str | None = None,
    db_path: str | None = None,
) -> None:
    """
    embeddings テーブルと raw_events_vec 仮想テーブルに 1 件の embedding を保存する。

    Args:
        event_id: 対象イベントの event_id (raw_events に存在するはず)
        vector:   embedding (float のリスト、長さは get_embedding_dim() と一致)
        model:    使用したモデル名。None のとき env C2_EMBEDDING_MODEL を使用。
        db_path:  テスト用 DB パス上書き

    Raises:
        ValueError: vector の次元が現在の get_embedding_dim() と一致しない場合
        VecExtensionNotAvailable: sqlite-vec が読めない環境 (呼び出し元で握り潰し)
    """
    resolved_model = model if model is not None else get_embedding_model()
    expected_dim = get_embedding_dim()
    if len(vector) != expected_dim:
        raise ValueError(
            f"insert_embedding: vector dim={len(vector)} but expected {expected_dim} "
            f"(model={resolved_model}). "
            f"モデルと C2_EMBEDDING_DIM の設定を確認してください。"
        )

    # numpy で float32 BLOB に変換 (sqlite-vec の vec0 が期待する形式)
    try:
        import numpy as np
    except ImportError as exc:
        raise RuntimeError(
            "numpy required for embedding BLOB conversion"
        ) from exc

    vec_blob = np.array(vector, dtype=np.float32).tobytes()
    embedded_at = datetime.now(timezone.utc).isoformat()

    path = db_path or _db_path()
    async with aiosqlite.connect(path) as db:
        # embeddings テーブルへの INSERT は拡張不要
        await db.execute(
            """
            INSERT OR REPLACE INTO embeddings
                (event_id, model, dim, vector, embedded_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (event_id, resolved_model, expected_dim, vec_blob, embedded_at),
        )

        # raw_events_vec (仮想テーブル) への INSERT は拡張が必要
        # NOTE: sqlite-vec の vec0 は INSERT OR REPLACE をサポートしないため、
        # 既存行を DELETE してから INSERT する (--force reindex 対応)
        await _ensure_vec_extension(db)
        await db.execute(
            "DELETE FROM raw_events_vec WHERE event_id = ?",
            (event_id,),
        )
        await db.execute(
            """
            INSERT INTO raw_events_vec (event_id, embedding)
            VALUES (?, ?)
            """,
            (event_id, vec_blob),
        )

        await db.commit()


async def search_events_semantic(
    query_embedding: list[float],
    k: int = 5,
    stream_id: str | None = None,
    exclude_event_ids: list[str] | None = None,
    db_path: str | None = None,
) -> list[dict]:
    """
    sqlite-vec の K-NN 検索で意味的に近い utterance.final / llm.final を返す。

    Args:
        query_embedding: クエリのベクトル (get_embedding_dim() 次元)
        k:               上位件数
        stream_id:       特定ストリームに絞る場合 (None なら全ストリーム横断)
        exclude_event_ids: 除外する event_id のリスト (ナルシシスティック RAG 防止)
        db_path:         テスト用 DB パス上書き

    Returns:
        [
            {
                "event_id": str,
                "type": "utterance.final" | "llm.final",
                "ts": str,
                "stream_id": str,
                "stream_idx": int,
                "excerpt": str,
                "score": float,  # 0.0 (遠い) 〜 1.0 (近い) に正規化済み
            },
            ...
        ]

    Raises:
        VecExtensionNotAvailable: sqlite-vec 拡張が使えない環境
            (呼び出し元は search_events_like にフォールバック)
        ValueError: query_embedding の次元が get_embedding_dim() と一致しない
    """
    expected_dim = get_embedding_dim()
    if len(query_embedding) != expected_dim:
        raise ValueError(
            f"search_events_semantic: query_embedding dim={len(query_embedding)} "
            f"but expected {expected_dim}"
        )

    try:
        import numpy as np
    except ImportError as exc:
        raise VecExtensionNotAvailable(
            f"numpy required for semantic search: {exc}"
        ) from exc

    query_blob = np.array(query_embedding, dtype=np.float32).tobytes()

    # WHERE 句を構築 (vec 仮想テーブルと raw_events の JOIN)
    conditions = [
        f"r.type IN ({','.join('?' * len(SEARCHABLE_EVENT_TYPES))})",
    ]
    params: list = [*SEARCHABLE_EVENT_TYPES]

    if stream_id:
        conditions.append("r.stream_id = ?")
        params.append(stream_id)

    if exclude_event_ids:
        placeholders = ",".join("?" * len(exclude_event_ids))
        conditions.append(f"r.event_id NOT IN ({placeholders})")
        params.extend(exclude_event_ids)

    where_extra = " AND ".join(conditions)

    # sqlite-vec の KNN は MATCH でクエリベクトルを渡す
    # vec0 テーブルは MATCH 条件で k を指定する必要がある (LIMIT は別で絞る)
    sql = f"""
        SELECT
            r.event_id, r.type, r.ts, r.stream_id, r.stream_idx,
            json_extract(r.payload, '$.text') AS excerpt,
            v.distance AS raw_distance
        FROM raw_events_vec v
        JOIN raw_events r ON r.event_id = v.event_id
        WHERE v.embedding MATCH ?
          AND k = ?
          AND {where_extra}
        ORDER BY v.distance ASC
    """

    # sqlite-vec の KNN は内部的に k を受け取るため、最大十分量取得してから
    # 条件フィルタ (type / stream_id / exclude) を適用する。
    # k を多めに (例えば k * 10) して取得し、その中から条件マッチするものだけ返す。
    internal_k = max(k * 10, 50)
    params_full: list = [query_blob, internal_k] + params

    path = db_path or _db_path()
    async with aiosqlite.connect(path) as db:
        await _ensure_vec_extension(db)
        db.row_factory = aiosqlite.Row
        try:
            cursor = await db.execute(sql, params_full)
        except Exception as exc:
            raise VecExtensionNotAvailable(
                f"semantic search SQL failed (raw_events_vec may not exist): {exc}"
            ) from exc
        rows = await cursor.fetchall()

    # 条件フィルタ通過分を top k 件で打ち切る
    results = []
    for row in rows:
        if len(results) >= k:
            break
        # score: 距離を 0.0-1.0 の類似度に変換 (距離 0 = 同一 = 1.0、距離 1.0+ = 0.0)
        distance = float(row["raw_distance"])
        score = max(0.0, 1.0 - min(distance, 1.0))
        # TD-5: llm.final の JSON payload から response フィールドを抽出
        excerpt = row["excerpt"]
        if excerpt:
            excerpt = extract_response_text(excerpt)
        results.append({
            "event_id": row["event_id"],
            "type": row["type"],
            "ts": row["ts"],
            "stream_id": row["stream_id"],
            "stream_idx": row["stream_idx"],
            "excerpt": excerpt or "",
            "score": score,
        })

    return results
