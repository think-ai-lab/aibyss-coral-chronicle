"""
tests/test_c2_db.py — scripts/c2_db.py の env ファイル必須化のテスト

restore / delete は、指定の env ファイルがなければ DB に触らず exit 1 で止まる。
ないまま進むと C2_DB_PATH が本番 DB を指したままになり、dev のつもりの操作で本番を
上書きしてしまうので、「DB のバイト列が変わらないこと」まで確かめる。

実の .env を読まないよう、REPO_ROOT を一時ディレクトリへ差し替えて流す。
"""

import sqlite3
import sys
from pathlib import Path

import pytest

# scripts/ を import 可能にする
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from scripts import c2_db  # noqa: E402


def _make_db(path: Path, event_id: str) -> None:
    """raw_events に 1 行だけ持つ小さな SQLite DB を作る。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE raw_events (event_id TEXT, ts TEXT, type TEXT, stream_id TEXT)"
        )
        conn.execute(
            "INSERT INTO raw_events VALUES (?, '2026-01-01', 'tts.done', 's')", (event_id,)
        )
        conn.commit()
    finally:
        conn.close()


def _event_ids(path: Path) -> list[str]:
    """DB の raw_events にある event_id の一覧を返す。"""
    conn = sqlite3.connect(path)
    try:
        return [row[0] for row in conn.execute("SELECT event_id FROM raw_events")]
    finally:
        conn.close()


def _write_env(path: Path, db_path: Path) -> None:
    """C2_DB_PATH だけを書いた env ファイルを作る。"""
    path.write_text(f"C2_DB_PATH={db_path.as_posix()}\n", encoding="utf-8")


@pytest.fixture
def repo(tmp_path, monkeypatch) -> Path:
    """一時ディレクトリをリポルートに見立て、本番 DB とそれを指す .env を置く。

    運用と同じ形にしてあるので、確認が抜けるとテストの操作がこの「本番 DB」を書き換える。

    Returns:
        見立てたリポルート。本番 DB は data/c2.db（C2_DB_PATH の既定値と同じ場所）。
    """
    monkeypatch.setattr(c2_db, "REPO_ROOT", tmp_path)
    # C2 が動いているかの確認はソケットに触るので、止まっている扱いに固定する
    monkeypatch.setattr(c2_db, "_is_port_listening", lambda *_args, **_kwargs: False)
    # main() の load_dotenv は os.environ を直接書く。delenv で控えておくとテスト後に元へ戻る
    monkeypatch.delenv("C2_DB_PATH")
    # 読むのは一時ディレクトリの env だけなので、読み込みの無効化を外して実際と同じ経路を通す
    monkeypatch.delenv("PYTHON_DOTENV_DISABLED", raising=False)

    prod_db = tmp_path / "data" / "c2.db"
    _make_db(prod_db, "prod")
    _write_env(tmp_path / ".env", prod_db)
    return tmp_path


@pytest.mark.parametrize("env_is_absolute", [False, True], ids=["relative", "absolute"])
def test_restore_stops_when_env_file_missing(repo, capsys, env_is_absolute):
    """指定の env ファイルがなければ restore は exit 1 で、本番 DB に触らない。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    backup = repo / "backup.db"
    _make_db(backup, "backup")
    env_arg = str(repo / ".env.dev") if env_is_absolute else ".env.dev"

    rc = c2_db.main(["--env", env_arg, "restore", "--from", str(backup), "--yes"])

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert not (repo / "data" / "backups").exists()
    assert ".env.dev" in capsys.readouterr().err


@pytest.mark.parametrize(
    "mode_args",
    [pytest.param([], id="archive"), pytest.param(["--hard-delete"], id="hard_delete")],
)
def test_delete_stops_when_env_file_missing(repo, capsys, mode_args):
    """指定の env ファイルがなければ delete はどのモードでも exit 1 で、本番 DB に触らない。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()

    rc = c2_db.main(["--env", ".env.dev", "delete", *mode_args, "--yes"])

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert not (repo / "data" / "backups").exists()
    assert ".env.dev" in capsys.readouterr().err


def test_restore_stops_when_default_env_file_missing(repo):
    """--env を省いたときの .env がなくても止まる（C2_DB_PATH の既定値は本番 DB なので）。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    (repo / ".env").unlink()
    backup = repo / "backup.db"
    _make_db(backup, "backup")

    rc = c2_db.main(["restore", "--from", str(backup), "--yes"])

    assert rc == 1
    assert prod_db.read_bytes() == before


def test_restore_writes_to_env_file_db_when_present(repo):
    """env ファイルがあれば、その C2_DB_PATH の DB へ復元し、本番 DB には触らない。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)
    backup = repo / "backup.db"
    _make_db(backup, "backup")

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(backup), "--yes"])

    assert rc == 0
    assert _event_ids(dev_db) == ["backup"]
    assert prod_db.read_bytes() == before


def test_delete_archives_env_file_db_when_present(repo):
    """env ファイルがあれば、その C2_DB_PATH の DB を退避して空にし、本番 DB には触らない。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)

    rc = c2_db.main(["--env", ".env.dev", "delete", "--yes"])

    assert rc == 0
    assert _event_ids(dev_db) == []
    archives = list((repo / "data" / "backups").glob("c2-dev_archived_*.db"))
    assert len(archives) == 1
    assert _event_ids(archives[0]) == ["dev"]
    assert prod_db.read_bytes() == before


def test_backup_runs_without_env_file(repo, capsys):
    """backup は読むだけなので、env ファイルがなくても警告だけで進む。"""
    output_dir = repo / "out"

    rc = c2_db.main(["--env", ".env.dev", "backup", "--output", str(output_dir)])

    assert rc == 0
    assert len(list(output_dir.glob("c2_*.db"))) == 1
    assert "warning" in capsys.readouterr().err
