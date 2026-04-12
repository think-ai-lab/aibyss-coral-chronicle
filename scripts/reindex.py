"""
reindex.py — raw_events から embeddings を再生成する CLI

Sprint Axis C (v0.2) のバックフィル/メンテナンス用 CLI。

使い方:
    # 既存の全 utterance.final / llm.final を埋め込み直す (未処理のみ)
    uv run python -m scripts.reindex

    # 既存 embedding があっても強制的に再生成
    uv run python -m scripts.reindex --force

    # 指定日時以降のイベントのみ
    uv run python -m scripts.reindex --since 2026-04-01

    # バッチサイズとモデルを変更
    uv run python -m scripts.reindex --model voyage-4-large --batch-size 16

動作:
    1. raw_events から utterance.final / llm.final を SELECT
    2. --since で時刻フィルタ (任意)
    3. --force でなければ、embeddings テーブルに既に model の行がある event は skip
    4. バッチ (default 16 件) で Voyage API 呼び出し
    5. embeddings + raw_events_vec に INSERT OR REPLACE
    6. 進捗を逐次 print

前提:
    - C2 の .env で VOYAGE_API_KEY が設定されていること
    - C2_DB_PATH が本番/開発 DB を指していること (default: data/c2.db)
    - sqlite-vec 拡張がロード可能であること

プロファイル切替:
    デフォルトで .env (本番プロファイル) を読む。dev プロファイルで reindex するなら:
        uv run python -m scripts.reindex --env .env.dev
    あるいは環境変数を直接指定:
        $env:C2_DB_PATH = 'data/c2-dev.db'
        uv run python -m scripts.reindex
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
import time
from pathlib import Path

import aiosqlite

# NOTE: .env の読み込みは main() 内の _bootstrap_env() で行う。
# ここで load_dotenv すると argparse default に反映されないタイミングになるため
# 「env ロード → argparse → DB パス解決 → DB 操作」の順を厳守する。

from coral_chronicle.db import (
    SEARCHABLE_EVENT_TYPES,
    VecExtensionNotAvailable,
    _db_path,
    _ensure_vec_extension,
    extract_response_text,
    get_embedding_dim,
    get_embedding_model,
    init_db,
    insert_embedding,
)
from coral_chronicle.embedder_client import (
    VoyageAuthError,
    VoyageEmbeddingError,
    embed_batch_voyage,
)

logger = logging.getLogger("coral_chronicle.reindex")


DEFAULT_BATCH_SIZE = 16
DEFAULT_MODEL = "voyage-4-large"


async def _count_total_candidates(
    db_path: str,
    since: str | None,
) -> int:
    """reindex 対象となる raw_events の件数を返す (since フィルタのみ適用)。"""
    type_placeholders = ",".join("?" * len(SEARCHABLE_EVENT_TYPES))
    sql = f"""
        SELECT COUNT(*)
        FROM raw_events
        WHERE type IN ({type_placeholders})
    """
    params: list = list(SEARCHABLE_EVENT_TYPES)
    if since:
        sql += " AND ts >= ?"
        params.append(since)

    async with aiosqlite.connect(db_path) as db:
        cursor = await db.execute(sql, params)
        row = await cursor.fetchone()
        return int(row[0]) if row else 0


async def _fetch_candidate_batch(
    db_path: str,
    model: str,
    force: bool,
    since: str | None,
    batch_size: int,
    last_ts: str | None,
) -> list[tuple[str, str, str]]:
    """
    バックフィル対象のバッチを取得する。

    戻り値: [(event_id, text, ts), ...] のリスト。

    ページング方針:
        ts ASC + event_id ASC で keyset pagination。last_ts (前バッチの最後の ts)
        を渡すことで、大規模データでも OFFSET を使わず前進できる。
        同一 ts 内は event_id の辞書順で決定論的に処理する。

    force=False のとき:
        embeddings に既に (event_id, model) の行があれば SELECT 結果から除外する。
    """
    type_placeholders = ",".join("?" * len(SEARCHABLE_EVENT_TYPES))

    # text が空/NULL のイベントは対象外 (bubble.update も除外されるが念のため)
    where_clauses = [
        f"r.type IN ({type_placeholders})",
        "json_extract(r.payload, '$.text') IS NOT NULL",
        "json_extract(r.payload, '$.text') != ''",
    ]
    params: list = list(SEARCHABLE_EVENT_TYPES)

    if since:
        where_clauses.append("r.ts >= ?")
        params.append(since)

    if last_ts is not None:
        where_clauses.append("r.ts > ?")
        params.append(last_ts)

    if not force:
        where_clauses.append(
            "NOT EXISTS (SELECT 1 FROM embeddings e "
            "WHERE e.event_id = r.event_id AND e.model = ?)"
        )
        params.append(model)

    where_sql = " AND ".join(where_clauses)
    sql = f"""
        SELECT r.event_id, json_extract(r.payload, '$.text') AS text, r.ts
        FROM raw_events r
        WHERE {where_sql}
        ORDER BY r.ts ASC, r.event_id ASC
        LIMIT ?
    """
    params.append(batch_size)

    async with aiosqlite.connect(db_path) as db:
        db.row_factory = aiosqlite.Row
        cursor = await db.execute(sql, params)
        rows = await cursor.fetchall()

    # TD-5: llm.final の JSON payload から response フィールドを抽出
    return [(r["event_id"], extract_response_text(r["text"]), r["ts"]) for r in rows]


async def _process_batch(
    batch: list[tuple[str, str, str]],
    model: str,
) -> tuple[int, int]:
    """
    バッチを Voyage API で埋め込んで保存する。

    Returns:
        (stored_count, failed_count)
    """
    if not batch:
        return (0, 0)

    texts = [b[1] for b in batch]
    event_ids = [b[0] for b in batch]

    try:
        embeddings = await embed_batch_voyage(
            texts, model=model, input_type="document"
        )
    except VoyageAuthError as exc:
        # 認証エラーは致命的: CLI 全体を落とす
        print(f"[reindex] FATAL: Voyage auth error: {exc}", file=sys.stderr)
        raise
    except VoyageEmbeddingError as exc:
        print(
            f"[reindex] batch skipped ({len(texts)} events): {exc}",
            file=sys.stderr,
        )
        return (0, len(texts))

    stored = 0
    failed = 0
    for event_id, vector in zip(event_ids, embeddings):
        try:
            await insert_embedding(event_id, vector, model=model)
            stored += 1
        except Exception as exc:
            print(
                f"[reindex] insert failed event_id={event_id}: {exc}",
                file=sys.stderr,
            )
            failed += 1

    return (stored, failed)


async def reindex(
    model: str,
    batch_size: int,
    force: bool,
    since: str | None,
) -> int:
    """
    reindex のメイン処理。戻り値はシェル終了コード (0=成功)。
    """
    db_path = _db_path()
    print(f"[reindex] db_path={db_path}")
    print(f"[reindex] model={model} batch_size={batch_size} force={force} since={since}")

    # DB 初期化 (embeddings / raw_events_vec テーブル作成を保証)
    try:
        await init_db()
    except VecExtensionNotAvailable as exc:
        print(
            f"[reindex] FATAL: sqlite-vec 拡張がロードできません: {exc}",
            file=sys.stderr,
        )
        return 2

    # 事前検証: sqlite-vec が確実に使える環境か
    try:
        async with aiosqlite.connect(db_path) as db:
            await _ensure_vec_extension(db)
    except VecExtensionNotAvailable as exc:
        print(
            f"[reindex] FATAL: sqlite-vec ロード失敗: {exc}",
            file=sys.stderr,
        )
        return 2

    total = await _count_total_candidates(db_path, since)
    print(f"[reindex] raw_events candidates (since filter only): {total}")

    if total == 0:
        print("[reindex] 対象 event がありません。終了。")
        return 0

    start = time.monotonic()
    processed = 0
    stored_total = 0
    failed_total = 0
    batch_num = 0
    last_ts: str | None = None

    while True:
        batch = await _fetch_candidate_batch(
            db_path=db_path,
            model=model,
            force=force,
            since=since,
            batch_size=batch_size,
            last_ts=last_ts,
        )
        if not batch:
            break

        batch_num += 1
        batch_start = time.monotonic()
        stored, failed = await _process_batch(batch, model=model)
        batch_elapsed = time.monotonic() - batch_start

        processed += len(batch)
        stored_total += stored
        failed_total += failed

        # 次バッチ用に最終 ts を記録 (keyset pagination)
        last_ts = batch[-1][2]

        print(
            f"[reindex] batch {batch_num}: {stored}/{len(batch)} stored, "
            f"failed={failed}, elapsed={batch_elapsed:.2f}s, last_ts={last_ts}"
        )

    total_elapsed = time.monotonic() - start
    print(
        f"[reindex] 完了: processed={processed} stored={stored_total} "
        f"failed={failed_total} total={total_elapsed:.2f}s"
    )

    return 0 if failed_total == 0 else 1


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="reindex",
        description="Re-embed raw_events utterance.final / llm.final via Voyage",
    )
    parser.add_argument(
        "--model",
        default=os.environ.get("C2_EMBEDDING_MODEL", DEFAULT_MODEL),
        help=f"Voyage モデル名 (default: env C2_EMBEDDING_MODEL または {DEFAULT_MODEL})",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"バッチサイズ (default: {DEFAULT_BATCH_SIZE})",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="embeddings に既存の行がある event も再生成する",
    )
    parser.add_argument(
        "--since",
        default=None,
        help="ISO 8601 の時刻以降に作られた event のみ対象 (例: 2026-04-01)",
    )
    parser.add_argument(
        "--env",
        default=".env",
        help="読み込む env ファイル (default: .env、dev なら --env .env.dev)",
    )
    return parser.parse_args(argv)


def _bootstrap_env(env_file: str) -> None:
    """
    .env (base) → 必要なら追加 env ファイル の順で os.environ に反映する。

    run_dev.ps1 の挙動と合わせて:
      - まず .env (本番プロファイル) を base として読み込む
      - --env で指定されたファイルが .env と異なる場合、追加で override 読み込み
        (dev プロファイル等の差分で base の値を上書き)

    既に環境変数として設定されている値は上書きしない (shell 直指定を尊重)。
    """
    try:
        from dotenv import load_dotenv
    except ImportError:
        print(
            "[reindex] warning: python-dotenv が未インストールのため env 自動読み込み失敗。"
            "$env:VOYAGE_API_KEY を PowerShell で直接指定するか uv sync を実行してください。",
            file=sys.stderr,
        )
        return

    # 1. base .env を先に読む (常に)
    base_path = Path(".env").resolve()
    if base_path.is_file():
        load_dotenv(base_path, override=False)
        print(f"[reindex] env loaded (base): {base_path}")
    else:
        print(
            f"[reindex] warning: base .env が見つかりません: {base_path}",
            file=sys.stderr,
        )

    # 2. --env で指定されたファイルを追加読み込み (override=True で差分を反映)
    target_path = Path(env_file).resolve()
    if target_path != base_path:
        if target_path.is_file():
            load_dotenv(target_path, override=True)
            print(f"[reindex] env loaded (profile overlay): {target_path}")
        else:
            print(
                f"[reindex] warning: profile env が見つかりません: {target_path}",
                file=sys.stderr,
            )


def main(argv: list[str] | None = None) -> int:
    # 1. argparse 前に一度 pre-parse して --env だけ取る。
    #    これで argparse の default 解決時 (os.environ.get 参照) には既に .env が反映済み。
    pre_parser = argparse.ArgumentParser(add_help=False)
    pre_parser.add_argument("--env", default=".env")
    pre_args, _ = pre_parser.parse_known_args(argv)
    _bootstrap_env(pre_args.env)

    # 2. 本番の引数パース
    args = _parse_args(argv)

    # 3. 軽量なログ設定 (full setup_logging はテーブル作成中には重いので別経路)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    return asyncio.run(
        reindex(
            model=args.model,
            batch_size=args.batch_size,
            force=args.force,
            since=args.since,
        )
    )


if __name__ == "__main__":
    sys.exit(main())
