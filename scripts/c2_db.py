"""
c2_db.py — C2 SQLite DB のバックアップ・リストア・削除 CLI

A.I.byss Coral Chronicle の DB（c2.db / c2-dev.db）に対するメンテナンス操作を
提供する CLI。reindex.py と同じ env ロード順序（.env → .env.dev overlay）で
動き、本番/開発プロファイルを切り替えられる。

使い方（--env はサブコマンドの前に書く。後ろに書くと argparse が拒否する）:
    # バックアップ（オンライン可、C2 起動中でも安全）
    uv run python -m scripts.c2_db backup
    uv run python -m scripts.c2_db --env .env.dev backup
    uv run python -m scripts.c2_db backup --no-embeddings   # 派生データ除外
    uv run python -m scripts.c2_db backup --output ./my-backups/

    # リストア（要 C2 停止、上書き前に自動退避）
    uv run python -m scripts.c2_db restore --from ./data/backups/c2_20260506_143000.db
    uv run python -m scripts.c2_db --env .env.dev restore --from ./data/backups/c2-dev_20260506_143000.db

    # 削除（archive + 再初期化、append-only 思想に忠実なデフォルト）
    uv run python -m scripts.c2_db delete                       # 確認後にアーカイブ
    uv run python -m scripts.c2_db --env .env.dev delete --yes  # 自動承認

    # 削除（真の DELETE 文発行、append-only 違反のため明示 opt-in）
    uv run python -m scripts.c2_db delete --hard-delete --before 2026-04-01 --dry-run
    uv run python -m scripts.c2_db delete --hard-delete --stream-id session-x
    uv run python -m scripts.c2_db delete --hard-delete --type tts.done

設計判断:
    1. 「アーカイブ + 再初期化」を delete のデフォルトに据えることで、append-only
       思想（raw_events は INSERT のみ、UPDATE/DELETE 禁止）を可能な限り尊重する。
       元 DB は data/backups/ 下にアーカイブされ、いつでも参照できる。

    2. --hard-delete モードは append-only 違反だが、運用上必要な場面（個人情報除去、
       ストレージ縮小、テストデータ整理）のために提供する。明示的な opt-in が必要で、
       確認プロンプトを必須にする（--dry-run は任意）。--yes で飛ばせるのはフィルタつきの
       確認だけで、フィルタなしの全削除は --yes でも DELETE ALL の入力を求める。

    3. embeddings / raw_events_vec は派生データなので、--no-embeddings で
       バックアップから除外できる。リストア後は scripts/reindex.py --force で
       再生成すれば元の状態に戻せる（ただし Voyage API 呼び出しが発生する）。

    4. バックアップは sqlite3.Connection.backup() を使用。WAL モード未使用の現状
       でも安全に一貫スナップショットが取れ、将来 WAL に移行しても無修正で動く。

前提:
    - restore / delete は C2 サービスが停止していること（ポート listening でチェック）
    - restore / delete は --env の env ファイル（既定 .env、開発は .env.dev）が存在すること。
      なければ exit 1 で止まる。backup は読むだけなので警告のみで進む
    - --env が .env 以外の restore / delete は、そのファイルの C2_DB_PATH が本番と別の DB を
      指して効いていること。次のどれかなら exit 1 で止まり、エラーに実際の宛先を出す:
        - C2_DB_PATH が空か無い（空ファイル、キーなし、コメントアウト、1 行目の BOM。
          BOM は python-dotenv 1.2.3 以前だけ。1.2.4 以降は BOM を外して読むのでキーが効く）
        - 読み込んだ後の宛先がその値と違う（PYTHON_DOTENV_DISABLED など）
        - .env の値か既定の ./data/c2.db と同じパスを指す（.env の写しなど）
    - --env が .env のときは backup も含めて、宛先とポートが .env のとおりであること（行がなければ
      既定の ./data/c2.db と 8100）。シェルに残った値が .env に勝つので（run_dev.ps1 のあとなど）、
      違えば何も触らず exit 1 で止まり、エラーに実際の宛先とシェルの変数を外す案内を出す。
      本番を触るときは --env .env を指定し、別の DB を触るときは --env に別のファイルを渡す
    - python-dotenv が依存に含まれていること（reindex.py と同じ）
"""

from __future__ import annotations

import argparse
import asyncio
import os
import socket
import sqlite3
import sys
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

# NOTE: env ロードは _bootstrap_env() で main() 冒頭に行う。
# coral_chronicle 系の import は env を見た後に遅延 import する関数があるため、
# トップレベルでは最小限の標準ライブラリだけ import する。

REPO_ROOT = Path(__file__).parent.parent.resolve()

# C2_DB_PATH がないときの DB。本番の既定の置き場所でもある。
DEFAULT_DB_PATH = "./data/c2.db"

# C2_API_PORT がないときのポート。本番の既定でもある。
DEFAULT_PORT = "8100"


# ──────────────────────────────────────────────────────────────
# 共通ユーティリティ
# ──────────────────────────────────────────────────────────────
def _is_port_listening(port: int, host: str = "127.0.0.1", timeout: float = 0.5) -> bool:
    """指定ポートが listening 状態かを判定する。

    C2 サービスが起動中なら restore / delete 操作は危険なため拒否する。
    判定に失敗した場合（タイムアウト等）は False 扱い。
    """
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(timeout)
    try:
        return s.connect_ex((host, port)) == 0
    finally:
        s.close()


def _absolute_db_path(value: str) -> Path:
    """C2_DB_PATH の値を絶対パスへ解決する。相対パスはリポルート基準。"""
    db_path = Path(value)
    if not db_path.is_absolute():
        db_path = (REPO_ROOT / db_path).resolve()
    return db_path


def _resolve_db_path() -> Path:
    """env から C2_DB_PATH を解決し、相対パスならリポルート基準で絶対化する。"""
    return _absolute_db_path(os.environ.get("C2_DB_PATH", DEFAULT_DB_PATH))


def _port_value() -> str:
    """env の C2_API_PORT を文字列で返す。未設定か空なら 8100 (本番)。run スクリプトと同じ読み方。"""
    return os.environ.get("C2_API_PORT", "").strip() or DEFAULT_PORT


def _resolve_port() -> int:
    """env から C2_API_PORT を解決する。未設定か空なら 8100 (本番)。"""
    return int(_port_value())


def _safety_check_service_stopped(port: int) -> int:
    """サービスが起動中なら停止を要求する。終了コードを返す（0=OK、1=BUSY）。"""
    if _is_port_listening(port):
        print(
            f"[c2-db] ERROR: C2 service is running on port {port}.",
            file=sys.stderr,
        )
        print(
            "[c2-db]        Stop C2 first: aibyss-workspace/scripts/aibyss.ps1 stop",
            file=sys.stderr,
        )
        return 1
    return 0


def _format_size(path: Path) -> str:
    """ファイルサイズを人間可読な形式で返す。存在しない場合は (missing)。"""
    if not path.exists():
        return "(missing)"
    size = float(path.stat().st_size)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if size < 1024:
            return f"{size:.2f} {unit}"
        size /= 1024
    return f"{size:.2f} TiB"


def _online_copy(src_path: Path, dst_path: Path) -> None:
    """SQLite Online Backup API でコピーする。

    sqlite3.Connection.backup() を使うと WAL モードでもアトミックに
    一貫スナップショットが取れる。WAL モード未使用の現状でも安全。
    """
    src_conn = sqlite3.connect(str(src_path))
    dst_conn = sqlite3.connect(str(dst_path))
    try:
        src_conn.backup(dst_conn)
    finally:
        dst_conn.close()
        src_conn.close()


# sqlite-vec を読み込めないときに出る例外。ImportError はパッケージがない、AttributeError は拡張の読み込みに
# 対応しない Python、sqlite3.Error は読み込みの失敗か、DB として開けないとき。
_VEC_LOAD_ERRORS = (ImportError, AttributeError, sqlite3.Error)


def _connect_with_vec(db_path: Path) -> sqlite3.Connection:
    """DB を開き、raw_events_vec があれば sqlite-vec を読み込んだ接続を返す。

    WHY: raw_events_vec は vec0 の仮想テーブルなので、拡張を読み込んでいない接続では DELETE も DROP も
    no such module: vec0 で失敗する。テーブルがない DB（sqlite-vec を使えない環境で作った DB）は拡張が要らないので、
    読み込めなくても止めない。

    Args:
        db_path: 開く DB。

    Returns:
        呼び出し側が閉じる接続。

    Raises:
        ImportError, AttributeError, sqlite3.Error: テーブルがあるのに拡張を読み込めないとき、または DB として開けないとき。
    """
    conn = sqlite3.connect(str(db_path))
    try:
        has_vec_table = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name = 'raw_events_vec'"
        ).fetchone()
        if has_vec_table:
            import sqlite_vec

            conn.enable_load_extension(True)
            sqlite_vec.load(conn)
            # 拡張の読み込みは使い終わったら閉じる（db.py の _ensure_vec_extension と同じ）
            conn.enable_load_extension(False)
    except Exception:
        conn.close()
        raise
    return conn


def _strip_embeddings(db_path: Path) -> None:
    """DB の写しから派生データを取り除いて軽量化する。

    raw_events_vec (vec0 仮想テーブル) は派生情報なので DROP しても安全。
    必要なら scripts/reindex.py --force で再生成可能。

    Args:
        db_path: 書き換えてよい写し。

    Raises:
        ImportError, AttributeError, sqlite3.Error: _connect_with_vec と同じ。取り除く文の失敗も sqlite3.Error で出る。
    """
    conn = _connect_with_vec(db_path)
    try:
        cur = conn.cursor()
        cur.execute("DELETE FROM embeddings")
        # raw_events_vec が存在しないこともあるので IF EXISTS
        cur.execute("DROP TABLE IF EXISTS raw_events_vec")
        conn.commit()
        cur.execute("VACUUM")  # ファイルサイズを切り詰める
    finally:
        conn.close()


def _delete_db_sidecars(db_path: Path) -> None:
    """DB ファイルに付随する WAL / SHM / journal ファイルがあれば削除する。

    SQLite は削除時に -wal / -shm / -journal が残ることがあり、
    リストア後の不整合源になるため明示的に消す。
    """
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = db_path.parent / f"{db_path.name}{suffix}"
        if sidecar.exists():
            sidecar.unlink()


# ──────────────────────────────────────────────────────────────
# backup
# ──────────────────────────────────────────────────────────────
def cmd_backup(args: argparse.Namespace) -> int:
    """DB の一貫スナップショットを取得する。

    sqlite3.backup() なので C2 起動中でも安全（推奨は停止後）。
    出力先のデフォルトは {repo_root}/data/backups/。
    """
    src_path = _resolve_db_path()
    if not src_path.exists():
        print(f"[c2-db] ERROR: Source DB not found: {src_path}", file=sys.stderr)
        return 1

    output_dir = Path(args.output) if args.output else (REPO_ROOT / "data" / "backups")
    output_dir.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    suffix = "_no-embeddings" if args.no_embeddings else ""
    dst_path = output_dir / f"{src_path.stem}_{timestamp}{suffix}.db"

    print(f"[c2-db] Backing up: {src_path} ({_format_size(src_path)})")
    print(f"[c2-db]      → {dst_path}")

    if args.no_embeddings:
        # WHY: 途中で失敗したときに、名前は軽量版なのに中身は全部入りのファイルを残さない。
        #      一時名で取り除いてから本来の名前へ変え、失敗したら一時ファイルを消す。
        tmp_path = dst_path.with_name(f"{dst_path.name}.tmp")
        try:
            _online_copy(src_path, tmp_path)
            _strip_embeddings(tmp_path)
            os.replace(tmp_path, dst_path)
        except (*_VEC_LOAD_ERRORS, OSError) as exc:
            print(
                f"[c2-db] ERROR: could not strip embeddings, so no backup was written: {exc}",
                file=sys.stderr,
            )
            return 1
        finally:
            tmp_path.unlink(missing_ok=True)
            _delete_db_sidecars(tmp_path)
        print("[c2-db] Stripped embeddings + raw_events_vec (use reindex.py to regenerate)")
    else:
        _online_copy(src_path, dst_path)

    print(f"[c2-db] OK: backed up to {dst_path} ({_format_size(dst_path)})")
    return 0


# ──────────────────────────────────────────────────────────────
# restore
# ──────────────────────────────────────────────────────────────
def cmd_restore(args: argparse.Namespace) -> int:
    """バックアップから DB を復元する。

    安全装置:
      1. 宛先に触る前に --from を確かめる（宛先そのものでないこと、読み取り専用で開いて壊れていないこと）
      2. C2 サービス起動中なら拒否（ポート listening でチェック）
      3. 確認プロンプト（--yes で飛ばせる）
      4. 宛先の隣の一時ファイルへ写し、PRAGMA integrity_check で確かめる。途中で失敗しても宛先は元のまま
      5. 既存 DB が存在する場合、置き換える前に自動退避（--no-safety-backup で無効化）
      6. os.replace で一度に置き換える

    Returns:
        終了コード（0=完了か確認で中止、1=失敗か停止。1 のとき宛先は元のまま）。
    """
    src_path = Path(args.source).resolve()
    if not src_path.exists():
        print(f"[c2-db] ERROR: Backup file not found: {src_path}", file=sys.stderr)
        return 1
    if src_path.suffix != ".db":
        print(f"[c2-db] WARN: Source file does not have .db extension: {src_path}")

    dst_path = _resolve_db_path()
    port = _resolve_port()

    # 1. --from の確認
    # WHY: 宛先を消してから読むと、使えない控えを渡したときに宛先が 0 バイトで残り、起動すると空の DB へ追記が始まる。
    #      宛先そのものを渡すと、写しが終わらないまま固まる。
    if _same_db_file(src_path, dst_path):
        print(f"[c2-db] ERROR: --from is the same file as the target: {dst_path}", file=sys.stderr)
        print("[c2-db]        Pass a file from data/backups/. Nothing was changed.", file=sys.stderr)
        return 1
    problem = _db_file_problem(src_path)
    if problem is not None:
        print(f"[c2-db] ERROR: Cannot restore from {src_path}: {problem}", file=sys.stderr)
        print("[c2-db]        Nothing was changed.", file=sys.stderr)
        return 1

    # 2. サービス停止チェック
    rc = _safety_check_service_stopped(port)
    if rc != 0:
        return rc

    # 3. 確認プロンプト
    if not args.yes:
        print(f"[c2-db] CONFIRM: Restore {src_path}")
        print(f"[c2-db]          → {dst_path}")
        ans = input("[c2-db]          Type 'yes' to proceed: ").strip()
        if ans != "yes":
            print("[c2-db] CANCELLED")
            return 0

    # 4. 一時ファイルへ写して確かめる
    # WHY: 名前を .db で終えて、中断で残っても data/*.db の .gitignore に入るようにする。プロセス番号を入れるのは、
    #      前回の中断の残りを --from に渡されたときに、その控えを一時ファイルと取り違えて消さないため。
    tmp_path = dst_path.with_name(f"{dst_path.stem}.restoring-{os.getpid()}.db")
    try:
        _online_copy(src_path, tmp_path)
        problem = _db_file_problem(tmp_path)
        if problem is not None:
            print(f"[c2-db] ERROR: The restored copy is broken: {problem}", file=sys.stderr)
            print(f"[c2-db]        {dst_path} was left as it was.", file=sys.stderr)
            return 1
        print("[c2-db] integrity_check: ok")

        # 5. 既存 DB の自動退避
        if dst_path.exists() and not args.no_safety_backup:
            rc = _safety_backup_before_restore(dst_path)
            if rc != 0:
                return rc

        # 6. 置き換え（古いジャーナルを新しい DB の隣に残さない）
        _delete_db_sidecars(dst_path)
        os.replace(tmp_path, dst_path)
    except (sqlite3.Error, OSError) as exc:
        print(f"[c2-db] ERROR: Restore failed: {exc}", file=sys.stderr)
        print(f"[c2-db]        {dst_path} was left as it was.", file=sys.stderr)
        return 1
    finally:
        tmp_path.unlink(missing_ok=True)
        _delete_db_sidecars(tmp_path)

    print(f"[c2-db] OK: restored {src_path} → {dst_path} ({_format_size(dst_path)})")
    return 0


def _db_file_problem(db_path: Path) -> str | None:
    """DB ファイルが復元に使えるかを読み取り専用で確かめ、問題があれば説明を返す。

    WHY: 読み取り専用で開くので、確かめるだけで控えのファイルを変えない。init_db で作った実物の DB は
    sqlite-vec の仮想テーブルを持つが、拡張を読み込まなくても integrity_check は ok を返す。

    Args:
        db_path: 確かめるファイル。

    Returns:
        問題の説明。問題がなければ None。
    """
    # WHY: Path.as_uri() は UNC パスを file://server/... にするが、SQLite は localhost 以外の authority を拒むので、
    #      ネットワーク共有の控えを開けない。authority を空にして書く（ドライブのパスは file:///C:/... になる）。
    posix_path = db_path.as_posix()
    if not posix_path.startswith("/"):
        posix_path = f"/{posix_path}"
    uri = f"file://{quote(posix_path, safe='/:')}?mode=ro"
    try:
        conn = sqlite3.connect(uri, uri=True)
        try:
            result = conn.execute("PRAGMA integrity_check").fetchone()[0]
            has_raw_events = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'raw_events'"
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error as exc:
        return str(exc)
    if result != "ok":
        return f"integrity_check failed: {result}"
    if has_raw_events is None:
        return "it has no raw_events table"
    return None


def _safety_backup_before_restore(dst_path: Path) -> int:
    """置き換える前の宛先を data/backups/ へ退避する。

    Args:
        dst_path: 復元の宛先の DB。

    Returns:
        終了コード（0=退避した、1=退避できない）。
    """
    safety_dir = REPO_ROOT / "data" / "backups"
    safety_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    safety_path = safety_dir / f"{dst_path.stem}_pre_restore_{timestamp}.db"
    print(f"[c2-db] Pre-restore safety backup: {safety_path}")
    try:
        _online_copy(dst_path, safety_path)
    except sqlite3.Error as exc:
        # 作りかけの退避を、使える退避と見誤らないように消す
        safety_path.unlink(missing_ok=True)
        print(f"[c2-db] ERROR: Could not back up the current DB first: {exc}", file=sys.stderr)
        print(
            "[c2-db]        If it is broken and you accept losing it, retry with --no-safety-backup.",
            file=sys.stderr,
        )
        return 1
    return 0


# ──────────────────────────────────────────────────────────────
# delete
# ──────────────────────────────────────────────────────────────
def cmd_delete(args: argparse.Namespace) -> int:
    """レコード削除を実行する。

    モード:
      - default (archive): DB ファイルを backups/ にアーカイブし、
                           init_db() で空の新 DB を作る。
                           append-only 思想に最も忠実。
      - --hard-delete: 真の DELETE 文を発行。フィルタ可能（--before / --stream-id / --type）。
                       append-only 違反だが運用上の必要性に対応。

    Returns:
        終了コード（0=完了、1=失敗か停止、2=--hard-delete でしか効かないオプションを archive に指定した）。
    """
    # WHY: --dry-run とフィルタは --hard-delete でしか効かない。黙って無視すると、--hard-delete を書き忘れた
    #      --dry-run --yes が、何も変えないつもりのまま本当にアーカイブして DB を空にする。
    if not args.hard_delete:
        given = [
            flag
            for flag, is_given in (
                ("--dry-run", args.dry_run),
                ("--before", args.before is not None),
                ("--stream-id", args.stream_id is not None),
                ("--type", args.event_type is not None),
            )
            if is_given
        ]
        if given:
            print(
                f"[c2-db] ERROR: {', '.join(given)} only work with --hard-delete. Nothing was changed.",
                file=sys.stderr,
            )
            print(
                "[c2-db]        Add --hard-delete to use them, or remove them to archive the whole DB.",
                file=sys.stderr,
            )
            return 2

    db_path = _resolve_db_path()
    port = _resolve_port()

    # サービス停止チェック（両モード共通）
    rc = _safety_check_service_stopped(port)
    if rc != 0:
        return rc

    if args.hard_delete:
        return _do_hard_delete(db_path, args)
    return _do_archive_and_init(db_path, args)


def _do_archive_and_init(db_path: Path, args: argparse.Namespace) -> int:
    """DB ファイルをアーカイブして空の新 DB を初期化する。"""
    if not db_path.exists():
        print(f"[c2-db] INFO: DB does not exist (skip archive): {db_path}")
    else:
        # 確認プロンプト
        if not args.yes:
            print(f"[c2-db] CONFIRM: Archive and re-initialize {db_path}")
            print(f"[c2-db]          (current size: {_format_size(db_path)})")
            ans = input("[c2-db]          Type 'yes' to proceed: ").strip()
            if ans != "yes":
                print("[c2-db] CANCELLED")
                return 0

        # アーカイブ（sqlite3.backup でアトミックにコピー）
        archive_dir = REPO_ROOT / "data" / "backups"
        archive_dir.mkdir(parents=True, exist_ok=True)
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        archive_path = archive_dir / f"{db_path.stem}_archived_{timestamp}.db"

        _online_copy(db_path, archive_path)

        # 元 DB ファイル + サイドカーを削除
        db_path.unlink()
        _delete_db_sidecars(db_path)

        print(f"[c2-db] Archived: {db_path} → {archive_path} ({_format_size(archive_path)})")

    # 空の新 DB を初期化
    # NOTE: init_db() は async なので asyncio.run で実行。
    # 遅延 import: env ロード後に実行することで、get_embedding_dim() 等の
    # env 参照関数が正しく動く。
    # WHY: 解決済みのパスを渡す。省くと init_db は相対の C2_DB_PATH を作業ディレクトリ基準で開くので、
    #      退避したのと別の場所に空の DB ができ、下の行が嘘になる。
    from coral_chronicle.db import init_db
    asyncio.run(init_db(str(db_path)))
    print(f"[c2-db] OK: Initialized empty DB at {db_path}")
    return 0


def _do_hard_delete(db_path: Path, args: argparse.Namespace) -> int:
    """真の DELETE 文を発行する（append-only 違反、確認必須）。

    削除順序: embeddings → raw_events_vec → raw_events
        派生データ（embeddings / vec）を先に消すことで、外部参照の整合性を保つ。
        単一トランザクション内で実行し、途中で失敗したら全ロールバックして exit 1 で終わる。
        raw_events_vec があるのに sqlite-vec を読み込めないときも、何も消さずに exit 1 で終わる。
    """
    if not db_path.exists():
        print(f"[c2-db] ERROR: DB does not exist: {db_path}", file=sys.stderr)
        return 1

    # フィルタ条件を構築（プレースホルダで SQL injection 防止）
    where_parts: list[str] = []
    params: list[str] = []
    if args.before:
        where_parts.append("ts < ?")
        params.append(args.before)
    if args.stream_id:
        where_parts.append("stream_id = ?")
        params.append(args.stream_id)
    if args.event_type:
        where_parts.append("type = ?")
        params.append(args.event_type)

    has_filter = bool(where_parts)
    where_clause = (" WHERE " + " AND ".join(where_parts)) if has_filter else ""

    try:
        conn = _connect_with_vec(db_path)
    except _VEC_LOAD_ERRORS as exc:
        print(
            f"[c2-db] ERROR: could not open the DB with sqlite-vec, so raw_events_vec cannot be changed: {exc}",
            file=sys.stderr,
        )
        print("[c2-db]        Nothing was deleted.", file=sys.stderr)
        return 1

    try:
        cur = conn.cursor()

        # 対象件数
        count_sql = f"SELECT COUNT(*) FROM raw_events{where_clause}"
        cur.execute(count_sql, params)
        target_count = cur.fetchone()[0]

        print("[c2-db] HARD DELETE plan:")
        print(f"[c2-db]   db_path     = {db_path}")
        print(f"[c2-db]   filter      = {where_clause.strip() or '(none, ALL records)'}")
        print(f"[c2-db]   target_count= {target_count}")

        if target_count == 0:
            print("[c2-db] No records match. Nothing to delete.")
            return 0

        if args.dry_run:
            # サンプル表示
            cur.execute(
                f"SELECT event_id, ts, type, stream_id FROM raw_events{where_clause} "
                "ORDER BY ts ASC LIMIT 5",
                params,
            )
            print("[c2-db] DRY-RUN: First 5 matching records:")
            for row in cur.fetchall():
                print(f"[c2-db]   {row[0]} | {row[1]} | {row[2]} | stream_id={row[3]}")
            print("[c2-db] DRY-RUN: No changes made. Re-run without --dry-run to delete.")
            return 0

        # 確認プロンプト
        # WHY: --yes が飛ばすのはフィルタつきの確認だけ。全削除は --stream-id などの書き忘れでも起き、退避なしで
        #      正史が消えるので、--yes を付けても入力を求める。
        if not has_filter or not args.yes:
            print()
            print("[c2-db] WARNING: This violates the append-only invariant on raw_events.")
            print("[c2-db]          Consider archive mode (default, no --hard-delete) instead.")
            if not has_filter:
                # 全削除はさらに強い確認
                try:
                    ans = input(
                        f"[c2-db]          Type 'DELETE ALL' to PERMANENTLY delete all "
                        f"{target_count} record(s): "
                    ).strip()
                except EOFError:
                    # --yes で流す自動化には標準入力がないことがある。答えがないので消さない
                    print(
                        "[c2-db] ERROR: deleting all records needs the input 'DELETE ALL', "
                        "even with --yes. Nothing was deleted.",
                        file=sys.stderr,
                    )
                    return 1
                if ans != "DELETE ALL":
                    print("[c2-db] CANCELLED")
                    return 0
            else:
                ans = input(
                    f"[c2-db]          Type 'yes' to PERMANENTLY delete "
                    f"{target_count} record(s): "
                ).strip()
                if ans != "yes":
                    print("[c2-db] CANCELLED")
                    return 0

        # 単一トランザクションで一貫削除
        # WHY: raw_events への DELETE と派生テーブルの DELETE を分けると
        #      どこかで失敗した時に整合性が崩れる。BEGIN ... COMMIT で囲む。
        cur.execute("BEGIN")
        try:
            # 対象 event_id を取得
            cur.execute(f"SELECT event_id FROM raw_events{where_clause}", params)
            event_ids = [r[0] for r in cur.fetchall()]

            # SQLite の placeholder 上限（999）に引っかからないようバッチ処理
            BATCH = 500
            embeddings_deleted = 0
            vec_deleted = 0
            for start in range(0, len(event_ids), BATCH):
                batch = event_ids[start:start + BATCH]
                placeholders = ",".join(["?"] * len(batch))

                cur.execute(
                    f"DELETE FROM embeddings WHERE event_id IN ({placeholders})",
                    batch,
                )
                embeddings_deleted += cur.rowcount

                # raw_events_vec は仮想テーブル。sqlite-vec を使えない環境で作った DB にはない。
                # WHY: 無視するのは「テーブルがない」だけ。no such module などを握りつぶすと、消したはずの
                #      発話のベクトルが残ったまま OK で終わる。それ以外は外へ投げて全部戻す。
                try:
                    cur.execute(
                        f"DELETE FROM raw_events_vec WHERE event_id IN ({placeholders})",
                        batch,
                    )
                    vec_deleted += cur.rowcount
                except sqlite3.OperationalError as exc:
                    if "no such table" not in str(exc):
                        raise
                    print(
                        f"[c2-db] NOTE: raw_events_vec skip ({exc})",
                        file=sys.stderr,
                    )

            # 最後に raw_events
            cur.execute(f"DELETE FROM raw_events{where_clause}", params)
            raw_deleted = cur.rowcount

            conn.commit()
        except Exception:
            conn.rollback()
            raise

        print("[c2-db] OK:")
        print(f"[c2-db]   raw_events     deleted: {raw_deleted}")
        print(f"[c2-db]   embeddings     deleted: {embeddings_deleted}")
        print(f"[c2-db]   raw_events_vec deleted: {vec_deleted}")
        print("[c2-db] HINT: Run sqlite VACUUM to reclaim space if needed.")
    except sqlite3.Error as exc:
        print(f"[c2-db] ERROR: hard delete failed. Nothing was deleted: {exc}", file=sys.stderr)
        return 1
    finally:
        conn.close()

    return 0


# ──────────────────────────────────────────────────────────────
# env bootstrap (reindex.py と同じパターン)
# ──────────────────────────────────────────────────────────────
def _resolve_env_path(env_file: str) -> Path:
    """--env の値を絶対パスへ解決する。相対パスはリポルート基準。"""
    env_path = Path(env_file)
    if not env_path.is_absolute():
        env_path = REPO_ROOT / env_path
    return env_path.resolve()


def _require_env_file(env_file: str, command: str) -> int:
    """書き換え系の操作の前に、指定の env ファイルがあることを確かめる。

    WHY: ファイルがないまま進むと C2_DB_PATH が .env の値か既定値のまま、つまり本番 DB を
    指したままになる。dev のつもりの restore / delete が本番を上書きする窓を閉じる。

    Args:
        env_file: --env に渡された値（既定は .env）。
        command: 実行しようとしているサブコマンド名（メッセージ用）。

    Returns:
        終了コード（0=あり、1=なし）。
    """
    env_path = _resolve_env_path(env_file)
    if env_path.is_file():
        return 0
    print(f"[c2-db] ERROR: env file not found: {env_path}", file=sys.stderr)
    print(
        f"[c2-db]        {command} stopped: without it, C2_DB_PATH may point at the production DB.",
        file=sys.stderr,
    )
    print(
        "[c2-db]        Create it from the matching .example file, or pass the right file with --env.",
        file=sys.stderr,
    )
    return 1


def _comparable_db_path(db_path: str | Path) -> str:
    """C2_DB_PATH の値を、同じ場所なら同じ文字列になる形へ直す。

    WHY: 文字列のまま比べると、相対と絶対、.. を含む書き方、Windows の大文字小文字や区切り文字の
    違いで、同じ DB を別物と見誤る。相対パスは _resolve_db_path と同じくリポルート基準で解決する。

    Args:
        db_path: C2_DB_PATH の値、または解決済みのパス。

    Returns:
        比較専用の文字列（Windows では小文字になるので、表示には使わない）。
    """
    return os.path.normcase(os.path.realpath(REPO_ROOT / db_path))


def _same_db_file(left: str | Path, right: str | Path) -> bool:
    """2 つのパスが同じ DB を指すかを返す。相対パスはリポルート基準。

    WHY: パスの比較だけではハードリンクを見抜けない。名前が違っても実体は同じなので、dev のつもりの --hard-delete が
    本番を空にする。両方のファイルがあるときは実体でも比べる。

    Args:
        left: C2_DB_PATH の値、または解決済みのパス。
        right: 同上。

    Returns:
        同じなら True。
    """
    if _comparable_db_path(left) == _comparable_db_path(right):
        return True
    try:
        return os.path.samefile(REPO_ROOT / left, REPO_ROOT / right)
    except OSError:
        # どちらかのファイルがまだない。パスが違い実体もなければ、同じファイルではない
        return False


def _declared_value(env_path: Path, key: str) -> str:
    """env ファイル自身に書かれた値を返す。空かキーがなければ空文字を返す。

    Args:
        env_path: 読む env ファイルの絶対パス。
        key: 環境変数の名前。
    """
    # dotenv_values は os.environ を書き換えず、PYTHON_DOTENV_DISABLED にも左右されない。
    # 実際に効いている値（os.environ）と比べる材料にできる。
    from dotenv import dotenv_values

    return (dotenv_values(env_path).get(key) or "").strip()


def _declared_db_path(env_path: Path) -> str:
    """env ファイル自身に書かれた C2_DB_PATH を返す。空かキーがなければ空文字を返す。

    Args:
        env_path: 読む env ファイルの絶対パス。
    """
    return _declared_value(env_path, "C2_DB_PATH")


def _is_base_env(env_file: str) -> bool:
    """--env の値がリポルートの .env を指すかを返す。"""
    return _resolve_env_path(env_file) == (REPO_ROOT / ".env").resolve()


def _require_base_env_applied(command: str) -> int:
    """--env .env の操作の前に、実際の宛先とポートが .env のとおりかを確かめる。

    WHY: .env は override=False で読むので、シェルに残った値が .env に勝つ。run_dev.ps1 はファイルの値をプロセス環境へ
    入れたまま終わるので、同じシェルの「本番の控え」が dev の DB の写しになり、restore は本番を戻さず dev を上書きして、
    どちらも exit 0 で OK と言う。ポートが違うと、停止の確認が別のポートを見る。
    override=True で読んでも、.env に行がなければ残った値を防げないので、読んだ後で比べて止める。
    別の DB を触るときは --env に別のファイルを渡す。

    Args:
        command: 実行しようとしているサブコマンド名（メッセージ用）。

    Returns:
        終了コード（0=.env のとおり、1=止める）。
    """
    base_path = (REPO_ROOT / ".env").resolve()
    expected_db = _declared_db_path(base_path) or DEFAULT_DB_PATH
    expected_port = _declared_value(base_path, "C2_API_PORT") or DEFAULT_PORT
    actual_db = _resolve_db_path()

    # (変数の名前, .env が期待する値, 実際に使う値)
    mismatches: list[tuple[str, str, str]] = []
    if not _same_db_file(expected_db, actual_db):
        mismatches.append(("C2_DB_PATH", str(_absolute_db_path(expected_db)), str(actual_db)))
    if expected_port != _port_value():
        mismatches.append(("C2_API_PORT", expected_port, _port_value()))
    if not mismatches:
        return 0

    for name, expected, actual in mismatches:
        print(
            f"[c2-db] ERROR: {name} does not match .env: expected {expected}, but this run would use {actual}.",
            file=sys.stderr,
        )
    print(f"[c2-db]        {command} stopped. Nothing was touched.", file=sys.stderr)
    print(
        "[c2-db]        A value left in this shell wins over .env (run_dev.ps1 leaves them). Clear it and retry:",
        file=sys.stderr,
    )
    names = ", ".join(f"Env:{name}" for name, _expected, _actual in mismatches)
    print(f"[c2-db]          Remove-Item {names}", file=sys.stderr)
    print("[c2-db]        To operate on another DB, pass its env file with --env.", file=sys.stderr)
    return 1


def _require_isolated_db(env_file: str, command: str) -> int:
    """書き換え系の操作の前に、--env のファイルが本当に分離された DB を指していることを確かめる。

    WHY: ファイルがあるだけでは足りない。C2_DB_PATH が空かキーがなければ .env の値か既定値のまま、
    つまり本番 DB を指す。.env の写しや PYTHON_DOTENV_DISABLED でも同じで、dev のつもりの
    restore / delete が本番を書き換えてしまう。--hard-delete は元に戻せない。
    --env .env は本番を明示した操作なので、ここでは確かめない（_require_base_env_applied が見る）。

    Args:
        env_file: --env に渡された値（既定は .env）。
        command: 実行しようとしているサブコマンド名（メッセージ用）。

    Returns:
        終了コード（0=分離できている、または本番の明示、1=止める）。
    """
    if _is_base_env(env_file):
        return 0

    env_path = _resolve_env_path(env_file)
    base_path = (REPO_ROOT / ".env").resolve()
    declared = _declared_db_path(env_path)
    actual = _resolve_db_path()
    production_paths = [DEFAULT_DB_PATH]
    if base_path.is_file():
        base_value = _declared_db_path(base_path)
        if base_value:
            production_paths.append(base_value)

    if not declared:
        reason = (
            f"{env_file} does not set C2_DB_PATH "
            "(empty, commented out, or, with python-dotenv 1.2.3 or older, hidden by a BOM on the first line)."
        )
    elif _comparable_db_path(declared) != _comparable_db_path(actual):
        reason = f"C2_DB_PATH from {env_file} was not applied (is PYTHON_DOTENV_DISABLED set?)."
    elif any(_same_db_file(actual, path) for path in production_paths):
        reason = f"{env_file} points at the production DB."
    else:
        return 0

    print(f"[c2-db] ERROR: {reason}", file=sys.stderr)
    print(f"[c2-db]        {command} would operate on: {actual}", file=sys.stderr)
    print(
        f"[c2-db]        {command} stopped. To operate on production, pass --env .env explicitly.",
        file=sys.stderr,
    )
    return 1


def _report_env_load(loaded: bool, label: str, env_path: Path) -> None:
    """env ファイルを読んだ結果を表示する。

    WHY: load_dotenv は PYTHON_DOTENV_DISABLED が立っているときと中身が空のときに False を返す。
    読めていないのに「読んだ」と出すと、宛先を調べるときの手がかりを誤らせる。

    Args:
        loaded: load_dotenv の戻り値。
        label: 表示の区別（base / overlay）。
        env_path: 読もうとしたファイル。
    """
    if loaded:
        print(f"[c2-db] env loaded ({label}): {env_path}", file=sys.stderr)
    else:
        print(
            f"[c2-db] warning: nothing loaded from {env_path} "
            "(empty file, or PYTHON_DOTENV_DISABLED is set)",
            file=sys.stderr,
        )


def _bootstrap_env(env_file: str) -> None:
    """.env (base) → 指定 env ファイル（あれば overlay）の順で読み込む。

    .env はプロセス環境変数で既に設定済みの値を上書きしない。--env で base と異なるファイルを指定した場合のみ
    override=True で差分を反映する。読む順と優先は reindex.py の _bootstrap_env と同じ。
    シェルに残った値が .env に勝ったまま本番の操作へ進まないよう、--env .env のときは main() が宛先を比べて止める
    （_require_base_env_applied）。別の DB を触るときは --env に別のファイルを渡す。
    """
    try:
        from dotenv import load_dotenv
    except ImportError:
        print(
            "[c2-db] warning: python-dotenv が未インストール。"
            "$env:C2_DB_PATH 等を直接指定するか uv sync を実行してください。",
            file=sys.stderr,
        )
        return

    base_path = (REPO_ROOT / ".env").resolve()
    if base_path.is_file():
        _report_env_load(load_dotenv(base_path, override=False), "base", base_path)

    target_path = _resolve_env_path(env_file)

    if target_path != base_path:
        if target_path.is_file():
            _report_env_load(load_dotenv(target_path, override=True), "overlay", target_path)
        else:
            print(
                f"[c2-db] warning: env file not found: {target_path}",
                file=sys.stderr,
            )


# ──────────────────────────────────────────────────────────────
# argparse
# ──────────────────────────────────────────────────────────────
def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="c2-db",
        description="Backup / restore / delete utilities for C2 SQLite DB.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--env",
        default=".env",
        help=(
            "読み込む env ファイル（default: .env、dev なら --env .env.dev）。"
            "restore / delete はこのファイルがないか、.env 以外で本番と別の DB を"
            "指していなければ止まる。.env のときは backup も含めて、宛先とポートが"
            " .env のとおりでなければ止まる"
        ),
    )

    sub = parser.add_subparsers(
        dest="command", required=True, metavar="{backup,restore,delete}"
    )

    # backup ────────────────────────────────────
    p_backup = sub.add_parser("backup", help="DB の一貫スナップショットを取得")
    p_backup.add_argument(
        "--output",
        default=None,
        help="出力ディレクトリ（default: data/backups/）",
    )
    p_backup.add_argument(
        "--no-embeddings",
        action="store_true",
        help="embeddings / raw_events_vec を除外して軽量化",
    )

    # restore ───────────────────────────────────
    p_restore = sub.add_parser("restore", help="バックアップから DB を復元（要 C2 停止）")
    p_restore.add_argument(
        "--from",
        dest="source",
        required=True,
        help="バックアップファイルパス（必須）",
    )
    p_restore.add_argument(
        "--no-safety-backup",
        action="store_true",
        help="上書き前の自動退避をスキップ（危険、推奨しない）",
    )
    p_restore.add_argument(
        "--yes",
        action="store_true",
        help="確認プロンプトをスキップ（自動化用）",
    )

    # delete ────────────────────────────────────
    p_delete = sub.add_parser(
        "delete",
        help="レコード削除（default: archive + 再初期化、--hard-delete で真の DELETE）",
    )
    p_delete.add_argument(
        "--hard-delete",
        action="store_true",
        help="真の DELETE 文を発行（append-only 違反、明示 opt-in 必須）",
    )
    p_delete.add_argument(
        "--before",
        default=None,
        help="--hard-delete 時、ts < この値の event のみ削除（ISO 8601）",
    )
    p_delete.add_argument(
        "--stream-id",
        dest="stream_id",
        default=None,
        help="--hard-delete 時、指定 stream_id の event のみ削除",
    )
    p_delete.add_argument(
        "--type",
        dest="event_type",  # type は組み込みなので逃がす
        default=None,
        help="--hard-delete 時、指定 event type の event のみ削除",
    )
    p_delete.add_argument(
        "--dry-run",
        action="store_true",
        help="--hard-delete 時、対象件数とサンプルだけ表示して実行しない",
    )
    p_delete.add_argument(
        "--yes",
        action="store_true",
        help="確認プロンプトをスキップ（自動化用）。--hard-delete の全削除は --yes でも DELETE ALL の入力を求める",
    )

    return parser


# ──────────────────────────────────────────────────────────────
# main
# ──────────────────────────────────────────────────────────────
def main(argv: list[str] | None = None) -> int:
    # 1. pre-parse で --env だけ取得（reindex.py と同じパターン）
    #    こうすることで argparse の default 解決時には既に env が反映済み。
    pre_parser = argparse.ArgumentParser(add_help=False)
    pre_parser.add_argument("--env", default=".env")
    pre_args, _ = pre_parser.parse_known_args(argv)
    _bootstrap_env(pre_args.env)

    # 2. 本番 parse
    parser = _build_parser()
    args = parser.parse_args(argv)

    # 3. 書き換え系は、env ファイルがないか、分離された DB を指していなければ止める
    if args.command in ("restore", "delete"):
        rc = _require_env_file(args.env, args.command) or _require_isolated_db(
            args.env, args.command
        )
        if rc != 0:
            return rc

    # 4. --env .env は backup も含めて、シェルに残った値で別の宛先へ向いていないことを確かめる
    if _is_base_env(args.env):
        rc = _require_base_env_applied(args.command)
        if rc != 0:
            return rc

    # 5. dispatch
    if args.command == "backup":
        return cmd_backup(args)
    elif args.command == "restore":
        return cmd_restore(args)
    elif args.command == "delete":
        return cmd_delete(args)
    else:
        # required=True なので通常ここには来ない
        parser.print_help()
        return 2


if __name__ == "__main__":
    sys.exit(main())
