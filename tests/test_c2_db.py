"""
tests/test_c2_db.py — scripts/c2_db.py の backup / restore / delete の止まり方と実動のテスト

restore / delete は、指定の env ファイルがないとき、またはそのファイルで分離された DB を
指せていないときは、DB に触らず exit 1 で止まる。そのまま進むと C2_DB_PATH が本番 DB を
指したままになり、dev のつもりの操作で本番を書き換えてしまう。--env .env は backup も含めて、
シェルに残った値で別の宛先へ向いていれば止まる。c2_db.py は本番の正史を書き換える道具なので、
止まる場面は「両方の DB のバイト列が変わらず、退避も増えないこと」まで確かめる。

実の .env と実の data/ に触らないよう、REPO_ROOT と作業ディレクトリを一時ディレクトリへ差し替えて流す。
"""

import asyncio
import os
import shlex
import sqlite3
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
import sqlite_vec

from coral_chronicle import db as chronicle_db

# scripts/ を import 可能にする
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from scripts import c2_db  # noqa: E402


def _make_db(path: Path, event_id: str) -> None:
    """raw_events に 1 行だけ持つ小さな SQLite DB を作る（--hard-delete が触る embeddings も置く）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.execute(
            "CREATE TABLE raw_events (event_id TEXT, ts TEXT, type TEXT, stream_id TEXT)"
        )
        conn.execute("CREATE TABLE embeddings (event_id TEXT)")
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
def repo(tmp_path, monkeypatch) -> Iterator[Path]:
    """一時ディレクトリをリポルートに見立て、本番 DB とそれを指す .env を置く。

    運用と同じ形にしてあるので、確認が抜けるとテストの操作がこの「本番 DB」を書き換える。

    Yields:
        見立てたリポルート。本番 DB は data/c2.db（C2_DB_PATH の既定値と同じ場所）。
    """
    monkeypatch.setattr(c2_db, "REPO_ROOT", tmp_path)
    # WHY: 実リポのルートで流しても、相対パスの解決が誤ったときに実の data/ へ書かないようにする
    monkeypatch.chdir(tmp_path)
    # C2 が動いているかの確認はソケットに触るので、止まっている扱いに固定する
    monkeypatch.setattr(c2_db, "_is_port_listening", lambda *_args, **_kwargs: False)
    monkeypatch.delenv("C2_DB_PATH")
    monkeypatch.delenv("C2_API_PORT", raising=False)
    # 読むのは一時ディレクトリの env だけなので、読み込みの無効化を外して実際と同じ経路を通す
    monkeypatch.delenv("PYTHON_DOTENV_DISABLED", raising=False)

    prod_db = tmp_path / "data" / "c2.db"
    _make_db(prod_db, "prod")
    _write_env(tmp_path / ".env", prod_db)

    # main() の load_dotenv は os.environ を直接書く。env に何が書いてあっても次のテストへ
    # 残らないよう丸ごと戻す（BOM 付きのキーのように、名前を前もって挙げられないものもある）
    saved_environ = dict(os.environ)
    yield tmp_path
    os.environ.clear()
    os.environ.update(saved_environ)


# 確認を通す 3 つの書き換え操作。_run_operation の引数
OPERATIONS = [
    pytest.param("restore", id="restore"),
    pytest.param("archive", id="delete_archive"),
    pytest.param("hard_delete", id="delete_hard"),
]

# 読むだけの backup も含めた全サブコマンド。--env .env の宛先の確認はこれを全部通す
ALL_OPERATIONS = [pytest.param("backup", id="backup"), *OPERATIONS]

# 操作が通ったとき、宛先の DB の raw_events に残る event_id
ROWS_AFTER_OPERATION = {"restore": ["backup"], "archive": [], "hard_delete": []}


def _run_operation(repo: Path, env_arg: str, operation: str) -> int:
    """--env env_arg で操作を流し、終了コードを返す。

    Args:
        repo: 見立てたリポルート。
        env_arg: --env に渡す値。
        operation: "backup" / "restore" / "archive"（delete の既定） / "hard_delete"（delete --hard-delete）。
    """
    if operation == "backup":
        command = ["backup"]
    elif operation == "restore":
        backup = repo / "backup.db"
        _make_db(backup, "backup")
        command = ["restore", "--from", str(backup), "--yes"]
    elif operation == "archive":
        command = ["delete", "--yes"]
    else:
        # _make_db の行の stream_id。フィルタなしの全削除は --yes でも入力を求めるので、ここでは使わない
        command = ["delete", "--hard-delete", "--stream-id", "s", "--yes"]
    return c2_db.main(["--env", env_arg, *command])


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


def _dotenv_strips_bom() -> bool:
    """インストールされた python-dotenv が、BOM 付きの 1 行目のキーを読めるか。

    1.2.3 以前は BOM をキー名の一部にしてしまい（C2_DB_PATH が効かない）、
    1.2.4 以降は BOM を外して読む。c2_db の守り自体は、どちらの版でも同じに働く。
    """
    from io import StringIO

    from dotenv import dotenv_values

    return dotenv_values(stream=StringIO("﻿C2_TEST_KEY=1\n")).get("C2_TEST_KEY") == "1"


# ─── env ファイルはあるが、分離された DB を指せていないとき ─────────────


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize(
    "dev_env",
    [
        pytest.param("", id="empty_file"),
        pytest.param("C2_TEST_OTHER_KEY=1\n", id="no_key"),
        pytest.param("# C2_DB_PATH=./data/c2-dev.db\n", id="commented_out"),
        pytest.param("C2_DB_PATH=\n", id="empty_value"),
        pytest.param('C2_DB_PATH="   "\n', id="blank_value"),
        pytest.param("C2_DB_PATH\n", id="no_equals"),
        # python-dotenv 1.2.3 以前は BOM をキーの一部として読むので、1 行目のキーは効かない。
        # 1.2.4 以降は BOM を外して読む（キーが効く）ので、このケースは意味を失う。
        pytest.param(
            "﻿C2_DB_PATH=./data/c2-dev.db\n",
            id="bom_on_first_line",
            marks=pytest.mark.skipif(
                _dotenv_strips_bom(),
                reason="python-dotenv が BOM を外して読むので、1 行目のキーも効く",
            ),
        ),
    ],
)
def test_operation_stops_when_env_file_does_not_set_db_path(repo, capsys, dev_env, operation):
    """ファイルがあっても C2_DB_PATH が効かなければ、本番 DB に触らず止まる。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    (repo / ".env.dev").write_text(dev_env, encoding="utf-8")

    rc = _run_operation(repo, ".env.dev", operation)

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert not (repo / "data" / "backups").exists()
    err = capsys.readouterr().err
    assert str(c2_db._resolve_db_path()) in err, "実際の宛先を出す"
    assert "--env .env" in err, "本番を触るときの指定を案内する"


def test_error_names_the_production_db_it_would_have_hit(repo, capsys):
    """キーがないときのエラーには、止まった理由と、書き換えていたはずの本番 DB のパスが出る。"""
    (repo / ".env.dev").write_text("C2_TEST_OTHER_KEY=1\n", encoding="utf-8")

    _run_operation(repo, ".env.dev", "archive")

    err = capsys.readouterr().err
    assert ".env.dev does not set C2_DB_PATH" in err
    assert str(repo / "data" / "c2.db") in err


@pytest.mark.parametrize("operation", OPERATIONS)
def test_operation_stops_when_env_file_is_a_copy_of_base(repo, operation):
    """.env の写しは本番 DB を指しているので止まる。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    (repo / ".env.dev").write_bytes((repo / ".env").read_bytes())

    rc = _run_operation(repo, ".env.dev", operation)

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert not (repo / "data" / "backups").exists()


@pytest.mark.parametrize("operation", OPERATIONS)
def test_operation_stops_when_dotenv_is_disabled(repo, monkeypatch, operation):
    """PYTHON_DOTENV_DISABLED で読まれなければ、正しい .env.dev でも宛先は既定の本番 DB なので止まる。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")

    rc = _run_operation(repo, ".env.dev", operation)

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert _event_ids(dev_db) == ["dev"]
    assert not (repo / "data" / "backups").exists()


def test_operation_stops_when_shell_value_wins_over_env_file(repo, monkeypatch, capsys):
    """読み込みが無効でシェルの C2_DB_PATH が残ると、本番でなくても .env.dev と違う DB なので止まる。

    --env で指定したファイルの宛先だと思っている操作が、別の DB を書き換えないようにする。
    """
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)
    shell_db = repo / "data" / "from-shell.db"
    _make_db(shell_db, "shell")
    monkeypatch.setenv("C2_DB_PATH", str(shell_db))
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")

    rc = _run_operation(repo, ".env.dev", "archive")

    assert rc == 1
    assert _event_ids(shell_db) == ["shell"]
    assert _event_ids(dev_db) == ["dev"]
    err = capsys.readouterr().err
    assert "was not applied" in err
    assert str(shell_db) in err


def test_operation_stops_when_env_file_points_at_default_db(repo):
    """.env が別の値でも、既定の ./data/c2.db は本番の置き場所なので止まる。"""
    default_db = repo / "data" / "c2.db"
    before = default_db.read_bytes()
    prod_db = repo / "data" / "prod.db"
    _make_db(prod_db, "prod")
    _write_env(repo / ".env", prod_db)
    (repo / ".env.dev").write_text("C2_DB_PATH=./data/c2.db\n", encoding="utf-8")

    rc = _run_operation(repo, ".env.dev", "archive")

    assert rc == 1
    assert default_db.read_bytes() == before


def test_operation_stops_at_default_db_even_without_base_env(repo):
    """.env がなくても、既定の ./data/c2.db を指す .env.dev は止まる。"""
    default_db = repo / "data" / "c2.db"
    before = default_db.read_bytes()
    (repo / ".env").unlink()
    (repo / ".env.dev").write_text("C2_DB_PATH=./data/c2.db\n", encoding="utf-8")

    rc = _run_operation(repo, ".env.dev", "archive")

    assert rc == 1
    assert default_db.read_bytes() == before


@pytest.mark.parametrize(
    ("base_value", "dev_value"),
    [
        pytest.param("./data/prod.db", "{repo}/data/prod.db", id="relative_and_absolute"),
        pytest.param("{repo}/data/prod.db", "./data/prod.db", id="absolute_and_relative"),
        pytest.param("./data/prod.db", "data/sub/../prod.db", id="dotdot"),
        pytest.param("./data/prod.db", "./data/./prod.db", id="dot"),
    ],
)
def test_same_db_spelled_differently_still_stops(repo, base_value, dev_value):
    """相対と絶対、.. を含む書き方の違いでは、本番 DB を別物と見誤らない。"""
    prod_db = repo / "data" / "prod.db"
    _make_db(prod_db, "prod")
    before = prod_db.read_bytes()
    root = repo.as_posix()
    (repo / ".env").write_text(f"C2_DB_PATH={base_value.format(repo=root)}\n", encoding="utf-8")
    (repo / ".env.dev").write_text(f"C2_DB_PATH={dev_value.format(repo=root)}\n", encoding="utf-8")

    rc = _run_operation(repo, ".env.dev", "archive")

    assert rc == 1
    assert prod_db.read_bytes() == before


@pytest.mark.skipif(sys.platform != "win32", reason="大文字小文字と区切り文字を区別しないのは Windows だけ")
@pytest.mark.parametrize(
    "dev_value",
    [
        pytest.param("./DATA/PROD.DB", id="upper_case"),
        pytest.param(r".\data\prod.db", id="backslash"),
    ],
)
def test_same_db_spelled_differently_on_windows_still_stops(repo, dev_value):
    """Windows の大文字小文字と区切り文字の違いでも、本番 DB を別物と見誤らない。"""
    prod_db = repo / "data" / "prod.db"
    _make_db(prod_db, "prod")
    before = prod_db.read_bytes()
    (repo / ".env").write_text("C2_DB_PATH=./data/prod.db\n", encoding="utf-8")
    (repo / ".env.dev").write_text(f"C2_DB_PATH={dev_value}\n", encoding="utf-8")

    rc = _run_operation(repo, ".env.dev", "archive")

    assert rc == 1
    assert prod_db.read_bytes() == before


@pytest.mark.skipif(sys.platform != "win32", reason="大文字小文字を区別しないのは Windows だけ")
def test_case_difference_is_noticed_before_production_db_exists(repo):
    """本番 DB がまだなくても、大文字小文字の違いで別物と見誤らない。

    OS がファイルの実際の綴りへ直してくれるのは、ファイルがあるときだけ。restore はここへ
    DB を作るので、dev のつもりの操作が本番の場所を埋めないようにする。
    """
    prod_db = repo / "data" / "prod.db"
    (repo / ".env").write_text("C2_DB_PATH=./data/prod.db\n", encoding="utf-8")
    (repo / ".env.dev").write_text("C2_DB_PATH=./data/PROD.DB\n", encoding="utf-8")

    rc = _run_operation(repo, ".env.dev", "restore")

    assert rc == 1
    assert not prod_db.exists()


# ─── --env .env で、シェルに残った値が別の宛先を指しているとき ──────────


@pytest.mark.parametrize("operation", ALL_OPERATIONS)
def test_base_env_stops_when_values_left_in_the_shell_point_elsewhere(repo, monkeypatch, capsys, operation):
    """run_dev の後の同じシェルで本番を指定しても、残った値の DB を触らず止まる。

    WHY: .env は override=False で読むので残った値が勝つ。止めないと、本番の控えのつもりの backup が dev の写しになり、
    restore は本番を戻さず dev を上書きして、どちらも exit 0 で OK と言う。
    """
    prod_db = repo / "data" / "c2.db"
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    prod_before = prod_db.read_bytes()
    dev_before = dev_db.read_bytes()
    monkeypatch.setenv("C2_DB_PATH", "./data/c2-dev.db")
    monkeypatch.setenv("C2_API_PORT", "8101")

    rc = _run_operation(repo, ".env", operation)

    assert rc == 1
    assert prod_db.read_bytes() == prod_before
    assert dev_db.read_bytes() == dev_before
    assert not (repo / "data" / "backups").exists()
    err = capsys.readouterr().err
    assert str(dev_db) in err, "実際の宛先を出す"
    assert "Remove-Item Env:C2_DB_PATH, Env:C2_API_PORT" in err, "シェルの変数を外す案内を出す"


@pytest.mark.parametrize("spelling", [".env", "./.env", "{repo}/.env"], ids=["plain", "dot", "absolute"])
def test_base_env_is_checked_however_it_is_spelled(repo, monkeypatch, spelling):
    """--env の書き方が違っても .env は .env。"""
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    dev_before = dev_db.read_bytes()
    monkeypatch.setenv("C2_DB_PATH", str(dev_db))

    rc = c2_db.main(["--env", spelling.format(repo=repo.as_posix()), "backup"])

    assert rc == 1
    assert dev_db.read_bytes() == dev_before
    assert not (repo / "data" / "backups").exists()


def test_default_env_is_checked_too(repo, monkeypatch):
    """--env を省いたときも .env なので確かめる。"""
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    monkeypatch.setenv("C2_DB_PATH", str(dev_db))

    rc = c2_db.main(["backup"])

    assert rc == 1
    assert not (repo / "data" / "backups").exists()


@pytest.mark.parametrize(
    "base_env",
    [
        pytest.param("C2_TEST_OTHER_KEY=1\n", id="no_key"),
        pytest.param("C2_DB_PATH=\n", id="empty_value"),
        pytest.param(None, id="no_file"),
    ],
)
def test_base_env_without_a_value_expects_the_default_db(repo, monkeypatch, base_env):
    """.env に値がなければ期待する宛先は既定の ./data/c2.db。残った値を行がないことで見逃さない。"""
    if base_env is None:
        (repo / ".env").unlink()
    else:
        (repo / ".env").write_text(base_env, encoding="utf-8")
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    monkeypatch.setenv("C2_DB_PATH", "./data/c2-dev.db")

    rc = _run_operation(repo, ".env", "backup")

    assert rc == 1
    assert not (repo / "data" / "backups").exists()


def test_empty_db_path_in_base_env_stops(repo):
    """.env の C2_DB_PATH= は宛先がリポのルートになるので、既定と違うとして止まる（空の DB の控えを作らない）。"""
    (repo / ".env").write_text("C2_DB_PATH=\n", encoding="utf-8")

    rc = _run_operation(repo, ".env", "backup")

    assert rc == 1
    assert not (repo / "data" / "backups").exists()


@pytest.mark.parametrize("operation", OPERATIONS)
def test_base_env_stops_when_only_the_port_left_in_the_shell_differs(repo, monkeypatch, capsys, operation):
    """ポートが違うと、停止の確認が別のポートを見るので、動いている本番 C2 の DB を書き換えてしまう。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    monkeypatch.setenv("C2_API_PORT", "8101")

    rc = _run_operation(repo, ".env", operation)

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert not (repo / "data" / "backups").exists()
    err = capsys.readouterr().err
    assert "C2_API_PORT" in err
    assert "Remove-Item Env:C2_API_PORT" in err
    assert "Env:C2_DB_PATH" not in err, "外す必要のない変数を案内しない"


def test_port_is_compared_with_the_value_in_base_env(repo, monkeypatch):
    """.env が別のポートを書いていれば、それが期待値。既定の 8100 と比べない。"""
    prod_db = repo / "data" / "c2.db"
    (repo / ".env").write_text(f"C2_DB_PATH={prod_db.as_posix()}\nC2_API_PORT=18100\n", encoding="utf-8")
    monkeypatch.setenv("C2_API_PORT", "8100")

    rc = _run_operation(repo, ".env", "archive")

    assert rc == 1
    assert _event_ids(prod_db) == ["prod"]


@pytest.mark.parametrize("operation", ALL_OPERATIONS)
def test_empty_port_in_base_env_is_read_as_the_default(repo, monkeypatch, operation):
    """.env の C2_API_PORT= は既定の 8100 と読む。run スクリプトも同じ読み方なので、この行のある本番でも使える。

    WHY: 空の値をそのまま読むと、.env のとおりなのに「シェルに残った値」と言って止まり、案内どおり変数を外しても
    直らない。整数へ読み替える処理も空の値で落ちる。
    """
    prod_db = repo / "data" / "c2.db"
    (repo / ".env").write_text(f"C2_DB_PATH={prod_db.as_posix()}\nC2_API_PORT=\n", encoding="utf-8")
    checked: list[int] = []
    monkeypatch.setattr(c2_db, "_is_port_listening", lambda port, *_args, **_kwargs: checked.append(port) or False)

    rc = _run_operation(repo, ".env", operation)

    assert rc == 0
    assert checked == ([] if operation == "backup" else [8100]), "止まっているかは既定のポートで確かめる"


@pytest.mark.parametrize("operation", OPERATIONS)
def test_base_env_passes_when_values_left_in_the_shell_are_the_same(repo, monkeypatch, operation):
    """run_prod の後の同じシェルでは、書き方が違っても同じ場所とポートなので止めない。"""
    prod_db = repo / "data" / "c2.db"
    monkeypatch.setenv("C2_DB_PATH", "./data/c2.db")
    monkeypatch.setenv("C2_API_PORT", "8100")

    rc = _run_operation(repo, ".env", operation)

    assert rc == 0
    assert _event_ids(prod_db) == ROWS_AFTER_OPERATION[operation]


def test_backup_of_base_env_copies_the_production_db(repo):
    """残った値がなければ、本番の控えは本番の中身になる。"""
    rc = _run_operation(repo, ".env", "backup")

    assert rc == 0
    backups = list((repo / "data" / "backups").glob("c2_*.db"))
    assert len(backups) == 1
    assert _event_ids(backups[0]) == ["prod"]


def test_dotenv_disabled_with_base_env_stops_when_the_file_says_otherwise(repo, monkeypatch):
    """PYTHON_DOTENV_DISABLED で .env が読まれず宛先が既定のままなら、.env と違うので止まる。"""
    default_db = repo / "data" / "c2.db"
    before = default_db.read_bytes()
    prod_db = repo / "data" / "prod.db"
    _make_db(prod_db, "prod")
    _write_env(repo / ".env", prod_db)
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")

    rc = _run_operation(repo, ".env", "archive")

    assert rc == 1
    assert default_db.read_bytes() == before
    assert _event_ids(prod_db) == ["prod"]


# ─── C2 が動いているとき ──────────────────────────────────────────────


@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize(("env_arg", "port"), [(".env.dev", 18101), (".env", 18100)], ids=["dev", "prod"])
def test_operation_stops_while_c2_is_listening(repo, monkeypatch, capsys, env_arg, port, operation):
    """その env ファイルのポートで C2 が動いていれば、DB を変えず、退避も作らずに止まる。

    WHY: 動いている C2 の DB を置き換えると、C2 は消えたファイルへ書き続ける。listen するのはそのポートだけに
    するので、別のポートを見る退行でも赤くなる。
    """
    prod_db = repo / "data" / "c2.db"
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    (repo / ".env").write_text(f"C2_DB_PATH={prod_db.as_posix()}\nC2_API_PORT=18100\n", encoding="utf-8")
    (repo / ".env.dev").write_text(f"C2_DB_PATH={dev_db.as_posix()}\nC2_API_PORT=18101\n", encoding="utf-8")
    prod_before = prod_db.read_bytes()
    dev_before = dev_db.read_bytes()
    monkeypatch.setattr(c2_db, "_is_port_listening", lambda checked, *_args, **_kwargs: checked == port)

    rc = _run_operation(repo, env_arg, operation)

    assert rc == 1
    assert prod_db.read_bytes() == prod_before
    assert dev_db.read_bytes() == dev_before
    assert not (repo / "data" / "backups").exists()
    assert f"port {port}" in capsys.readouterr().err


def test_backup_runs_while_c2_is_listening(repo, monkeypatch):
    """backup はオンラインの API なので、C2 が動いていても止めない（読むだけなので）。"""
    monkeypatch.setattr(c2_db, "_is_port_listening", lambda *_args, **_kwargs: True)

    rc = _run_operation(repo, ".env", "backup")

    assert rc == 0


# ─── 同じファイルの別名 ──────────────────────────────────────────────


@pytest.mark.skipif(sys.platform != "win32", reason="mklink /J は Windows だけ（権限なしで作れる）")
@pytest.mark.parametrize("operation", OPERATIONS)
def test_junction_to_the_production_directory_still_stops(repo, operation):
    """ジャンクションを通る絶対パスで本番 DB を指しても、別物と見誤らない。

    WHY: 相対パスで書くと、realpath を abspath へ替える退行は別の分岐（値が効いていない）で止まるので検知できない。
    """
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    link = repo / "data-link"
    subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(repo / "data")], check=True, capture_output=True)
    try:
        _write_env(repo / ".env.dev", link / "c2.db")

        rc = _run_operation(repo, ".env.dev", operation)
    finally:
        # 先に消す。ジャンクションのまま一時ディレクトリの掃除に任せると、先の中身まで辿りかねない
        os.rmdir(link)

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert not (repo / "data" / "backups").exists()


@pytest.mark.skipif(sys.platform != "win32", reason="mklink /J は Windows だけ（権限なしで作れる）")
def test_junction_is_followed_before_the_production_db_exists(repo):
    """本番 DB がまだなくても、ジャンクションを解決して本番の場所だと分かる（restore がその場所を埋めない）。

    WHY: ファイルがあれば実体の比較でも止まるが、まだないときはパスの解決だけが頼り。
    """
    prod_db = repo / "data" / "c2.db"
    prod_db.unlink()
    link = repo / "data-link"
    subprocess.run(["cmd", "/c", "mklink", "/J", str(link), str(repo / "data")], check=True, capture_output=True)
    try:
        _write_env(repo / ".env.dev", link / "c2.db")

        rc = _run_operation(repo, ".env.dev", "restore")
    finally:
        os.rmdir(link)

    assert rc == 1
    assert not prod_db.exists()


def _hard_link_or_skip(source: Path, link: Path) -> None:
    """ハードリンクを作る。作れないファイルシステムならテストを飛ばす。"""
    try:
        os.link(source, link)
    except OSError as exc:
        pytest.skip(f"ハードリンクを作れない環境: {exc}")


@pytest.mark.parametrize("operation", OPERATIONS)
def test_hard_link_of_the_production_db_still_stops(repo, operation):
    """本番 DB のハードリンクは、名前が違っても実体は本番なので止まる。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    link = repo / "data" / "c2-dev.db"
    _hard_link_or_skip(prod_db, link)
    _write_env(repo / ".env.dev", link)

    rc = _run_operation(repo, ".env.dev", operation)

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert not (repo / "data" / "backups").exists()


def test_hard_link_of_the_db_in_base_env_still_stops(repo):
    """.env が別の場所を指していても、その DB のハードリンクなら止まる。"""
    prod_db = repo / "data" / "prod.db"
    _make_db(prod_db, "prod")
    _write_env(repo / ".env", prod_db)
    before = prod_db.read_bytes()
    link = repo / "data" / "c2-dev.db"
    _hard_link_or_skip(prod_db, link)
    _write_env(repo / ".env.dev", link)

    rc = _run_operation(repo, ".env.dev", "archive")

    assert rc == 1
    assert prod_db.read_bytes() == before


def test_restore_from_a_hard_link_of_the_target_stops(repo, monkeypatch, capsys):
    """--from が宛先のハードリンクでも、同じファイルなので止まる（写しが終わらないまま固まらない）。"""
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)
    before = dev_db.read_bytes()
    link = repo / "link-of-target.db"
    _hard_link_or_skip(dev_db, link)

    def must_not_copy(*_args) -> None:
        raise AssertionError("宛先に触る前に止まるはず")

    monkeypatch.setattr(c2_db, "_online_copy", must_not_copy)

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(link), "--yes"])

    assert rc == 1
    assert dev_db.read_bytes() == before
    assert "same file" in capsys.readouterr().err


def test_base_env_passes_when_the_shell_value_is_a_hard_link_of_the_same_db(repo, monkeypatch):
    """--env .env で、シェルの値が .env の DB のハードリンクなら実体は同じ。別の宛先として止めない。"""
    prod_db = repo / "data" / "c2.db"
    link = repo / "data" / "another-name.db"
    _hard_link_or_skip(prod_db, link)
    monkeypatch.setenv("C2_DB_PATH", str(link))

    rc = _run_operation(repo, ".env", "backup")

    assert rc == 0


def test_separate_files_with_the_same_contents_are_not_the_same_db(repo):
    """中身が同じでも別のファイルなら本番ではない（dev を本番の写しから作る運用を止めない）。"""
    prod_db = repo / "data" / "c2.db"
    prod_before = prod_db.read_bytes()
    dev_db = repo / "data" / "c2-dev.db"
    dev_db.write_bytes(prod_before)
    _write_env(repo / ".env.dev", dev_db)

    rc = _run_operation(repo, ".env.dev", "archive")

    assert rc == 0
    assert _event_ids(dev_db) == []
    assert prod_db.read_bytes() == prod_before


# ─── 分離された DB を指しているとき、本番を明示したとき ──────────────────


@pytest.mark.parametrize("operation", OPERATIONS)
def test_operation_passes_with_isolated_env_file(repo, operation):
    """.env.dev が別の DB を指していれば通り、その DB だけが変わる。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)

    rc = _run_operation(repo, ".env.dev", operation)

    assert rc == 0
    assert _event_ids(dev_db) == ROWS_AFTER_OPERATION[operation]
    assert prod_db.read_bytes() == before


@pytest.mark.parametrize("operation", OPERATIONS)
def test_operation_passes_with_explicit_base_env(repo, operation):
    """--env .env は本番を明示した操作なので、宛先が .env のとおりなら止めない。"""
    prod_db = repo / "data" / "c2.db"

    rc = _run_operation(repo, ".env", operation)

    assert rc == 0
    assert _event_ids(prod_db) == ROWS_AFTER_OPERATION[operation]


def test_operation_passes_with_copy_of_example_env_file(repo):
    """.env.dev.example をそのまま写した .env.dev で通る（案内している手順が止まらないこと）。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    (repo / ".env.dev").write_bytes((REPO_ROOT / ".env.dev.example").read_bytes())

    rc = _run_operation(repo, ".env.dev", "hard_delete")

    assert rc == 0
    assert _event_ids(dev_db) == []
    assert prod_db.read_bytes() == before


def test_operation_passes_when_bom_is_on_a_comment_line(repo):
    """BOM があっても 1 行目がコメントならキーは読めるので、止める理由がない。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    (repo / ".env.dev").write_text(
        "﻿# dev profile\nC2_DB_PATH=./data/c2-dev.db\n", encoding="utf-8"
    )

    rc = _run_operation(repo, ".env.dev", "hard_delete")

    assert rc == 0
    assert _event_ids(dev_db) == []
    assert prod_db.read_bytes() == before


# ─── --hard-delete の確認 ─────────────────────────────────────────────


@pytest.mark.parametrize(
    ("answer", "rows_left"),
    [
        pytest.param("DELETE ALL", [], id="confirmed"),
        pytest.param("yes", ["prod"], id="plain_yes_is_not_enough"),
        pytest.param("", ["prod"], id="empty"),
    ],
)
def test_hard_delete_without_filter_asks_even_with_yes(repo, monkeypatch, answer, rows_left):
    """フィルタなしの全削除は --yes でも DELETE ALL の入力を求める。

    WHY: -StreamId や -Before の書き忘れでも起きる操作で、退避なしで正史が消える。--yes が飛ばすのは
    フィルタつきの確認だけにする。
    """
    prod_db = repo / "data" / "c2.db"
    prompts: list[str] = []

    def fake_input(prompt: str = "") -> str:
        prompts.append(prompt)
        return answer

    monkeypatch.setattr("builtins.input", fake_input)

    rc = c2_db.main(["--env", ".env", "delete", "--hard-delete", "--yes"])

    assert rc == 0
    assert len(prompts) == 1
    assert "DELETE ALL" in prompts[0]
    assert _event_ids(prod_db) == rows_left


def test_hard_delete_without_filter_stops_when_nobody_can_answer(repo, monkeypatch, capsys):
    """自動化で標準入力がなければ、消さずに exit 1 で止まり、理由を出す（traceback にしない）。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()

    def no_stdin(_prompt: str = "") -> str:
        raise EOFError

    monkeypatch.setattr("builtins.input", no_stdin)

    rc = c2_db.main(["--env", ".env", "delete", "--hard-delete", "--yes"])

    assert rc == 1
    assert prod_db.read_bytes() == before
    assert "DELETE ALL" in capsys.readouterr().err


@pytest.mark.parametrize(
    "filter_args",
    [
        pytest.param(["--stream-id", "s"], id="stream_id"),
        pytest.param(["--before", "2030-01-01"], id="before"),
        pytest.param(["--type", "tts.done"], id="type"),
    ],
)
def test_hard_delete_with_filter_does_not_ask_with_yes(repo, monkeypatch, filter_args):
    """フィルタつきは --yes で確認を飛ばせる（自動化の口を残す）。"""
    prod_db = repo / "data" / "c2.db"

    def must_not_ask(_prompt: str = "") -> str:
        raise AssertionError("--yes のフィルタつきは確認を求めない")

    monkeypatch.setattr("builtins.input", must_not_ask)

    rc = c2_db.main(["--env", ".env", "delete", "--hard-delete", *filter_args, "--yes"])

    assert rc == 0
    assert _event_ids(prod_db) == []


def test_hard_delete_with_filter_asks_without_yes(repo, monkeypatch):
    """--yes がなければ、フィルタつきも確認を求める。"""
    prod_db = repo / "data" / "c2.db"
    monkeypatch.setattr("builtins.input", lambda _prompt="": "no")

    rc = c2_db.main(["--env", ".env", "delete", "--hard-delete", "--stream-id", "s"])

    assert rc == 0
    assert _event_ids(prod_db) == ["prod"]


def test_hard_delete_dry_run_without_filter_does_not_ask(repo, monkeypatch):
    """dry-run は何も変えないので確認を求めない。"""
    prod_db = repo / "data" / "c2.db"
    before = prod_db.read_bytes()

    def must_not_ask(_prompt: str = "") -> str:
        raise AssertionError("dry-run は確認を求めない")

    monkeypatch.setattr("builtins.input", must_not_ask)

    rc = c2_db.main(["--env", ".env", "delete", "--hard-delete", "--dry-run", "--yes"])

    assert rc == 0
    assert prod_db.read_bytes() == before


# ─── --hard-delete のない delete の、効かないオプション ─────────────────


@pytest.mark.parametrize(
    "ignored_args",
    [
        pytest.param(["--dry-run"], id="dry_run"),
        pytest.param(["--before", "2026-04-01"], id="before"),
        pytest.param(["--stream-id", "s"], id="stream_id"),
        pytest.param(["--type", "tts.done"], id="type"),
        pytest.param(["--before", ""], id="before_empty"),
    ],
)
@pytest.mark.parametrize("env_arg", [".env.dev", ".env"])
def test_delete_without_hard_delete_rejects_options_that_would_not_work(repo, capsys, env_arg, ignored_args):
    """--hard-delete の書き忘れを黙って通さない。

    WHY: --dry-run や --before は --hard-delete でしか効かない。無視して進むと、何も変えないつもりの -DryRun -Yes が
    本当にアーカイブして DB を空にする。
    """
    prod_db = repo / "data" / "c2.db"
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)
    prod_before = prod_db.read_bytes()
    dev_before = dev_db.read_bytes()

    rc = c2_db.main(["--env", env_arg, "delete", *ignored_args, "--yes"])

    assert rc == 2
    assert prod_db.read_bytes() == prod_before
    assert dev_db.read_bytes() == dev_before
    assert not (repo / "data" / "backups").exists()
    err = capsys.readouterr().err
    assert ignored_args[0] in err
    assert "--hard-delete" in err


# ─── sqlite-vec の仮想テーブルを持つ、実物の形の DB ──────────────────────


def _make_real_db(path: Path, events: list[tuple[str, str]]) -> None:
    """init_db と insert_embedding で、実物と同じ形の DB を作る（raw_events_vec は vec0 の仮想テーブル）。

    WHY: _make_db の DB には raw_events_vec がないので、拡張を読み込まない実装でも緑になる。

    Args:
        path: DB の置き場所。
        events: (event_id, stream_id) の一覧。
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    asyncio.run(chronicle_db.init_db(str(path)))
    conn = sqlite3.connect(path)
    try:
        for index, (event_id, stream_id) in enumerate(events):
            conn.execute(
                "INSERT INTO raw_events (event_id, ver, ts, stream_id, session_id, trace_id, type, source,"
                " payload, ingested_at, stream_idx)"
                " VALUES (?, '0.1', '2026-01-01T00:00:00.000Z', ?, 'ses', 'tr', 'utterance.final', 'lab-lounge',"
                " '{\"text\": \"t\"}', '2026-01-01T00:00:00.000Z', ?)",
                (event_id, stream_id, index),
            )
        conn.commit()
    finally:
        conn.close()
    dim = chronicle_db.get_embedding_dim()
    for index, (event_id, _stream_id) in enumerate(events):
        vector = [1.0 if position == index else 0.0 for position in range(dim)]
        asyncio.run(chronicle_db.insert_embedding(event_id, vector, db_path=str(path)))


def _rows_by_table(path: Path) -> dict[str, list[str]]:
    """raw_events, embeddings, raw_events_vec の event_id を返す（vec は拡張を読み込んだ接続で読む）。"""
    conn = sqlite3.connect(path)
    try:
        conn.enable_load_extension(True)
        sqlite_vec.load(conn)
        conn.enable_load_extension(False)
        return {
            table: sorted(row[0] for row in conn.execute(f"SELECT event_id FROM {table}"))
            for table in ("raw_events", "embeddings", "raw_events_vec")
        }
    finally:
        conn.close()


def _table_names(path: Path) -> list[str]:
    """DB にあるテーブルの名前を返す。拡張なしで読める。"""
    conn = sqlite3.connect(path)
    try:
        return [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")]
    finally:
        conn.close()


@pytest.fixture
def real_dev_db(repo) -> Path:
    """.env.dev が指す、実物の形の dev DB を返す。e1 は stream-a、e2 は stream-b。"""
    dev_db = repo / "data" / "c2-dev.db"
    _make_real_db(dev_db, [("e1", "stream-a"), ("e2", "stream-b")])
    _write_env(repo / ".env.dev", dev_db)
    return dev_db


def _break_vec_load_with_error(monkeypatch) -> None:
    """拡張の読み込みを失敗させる。"""

    def fail(_conn) -> None:
        raise sqlite3.OperationalError("simulated: cannot load the extension")

    monkeypatch.setattr(sqlite_vec, "load", fail)


def _break_vec_load_with_missing_package(monkeypatch) -> None:
    """sqlite_vec を import できなくする。"""
    monkeypatch.setitem(sys.modules, "sqlite_vec", None)


def _break_vec_load_silently(monkeypatch) -> None:
    """読み込んだつもりで何もしない。後の文が no such module: vec0 で失敗する。"""
    monkeypatch.setattr(sqlite_vec, "load", lambda _conn: None)


VEC_LOAD_FAILURES = [
    pytest.param(_break_vec_load_with_error, id="load_error"),
    pytest.param(_break_vec_load_with_missing_package, id="no_package"),
    pytest.param(_break_vec_load_silently, id="no_such_module"),
]


def test_hard_delete_removes_the_vectors_of_the_deleted_events(repo, real_dev_db, capsys):
    """個人情報の除去で消した発話のベクトルも消える。残ると KNN の枠を占め、生きている文書が見つからなくなる。"""
    rc = c2_db.main(["--env", ".env.dev", "delete", "--hard-delete", "--stream-id", "stream-a", "--yes"])

    assert rc == 0
    assert _rows_by_table(real_dev_db) == {"raw_events": ["e2"], "embeddings": ["e2"], "raw_events_vec": ["e2"]}
    captured = capsys.readouterr()
    assert "raw_events_vec deleted: 1" in captured.out
    assert "raw_events_vec skip" not in captured.err


def test_hard_delete_of_everything_removes_all_vectors(repo, real_dev_db, monkeypatch):
    """全削除でも vec まで空になる。"""
    monkeypatch.setattr("builtins.input", lambda _prompt="": "DELETE ALL")

    rc = c2_db.main(["--env", ".env.dev", "delete", "--hard-delete", "--yes"])

    assert rc == 0
    assert _rows_by_table(real_dev_db) == {"raw_events": [], "embeddings": [], "raw_events_vec": []}


@pytest.mark.parametrize("break_load", VEC_LOAD_FAILURES)
def test_hard_delete_fails_and_changes_nothing_when_vec_cannot_be_loaded(repo, real_dev_db, monkeypatch, capsys, break_load):
    """モジュールを読めなければ、ベクトルを残したまま OK とは言わず、何も消さずに失敗で終わる。"""
    before = real_dev_db.read_bytes()
    break_load(monkeypatch)

    rc = c2_db.main(["--env", ".env.dev", "delete", "--hard-delete", "--stream-id", "stream-a", "--yes"])

    assert rc == 1
    assert real_dev_db.read_bytes() == before
    assert "ERROR" in capsys.readouterr().err


def test_hard_delete_rolls_back_everything_when_a_later_step_fails(repo, real_dev_db, capsys):
    """途中で失敗したら、先に消した embeddings と vec も全部戻る（単一トランザクション）。"""
    conn = sqlite3.connect(real_dev_db)
    conn.execute(
        "CREATE TRIGGER block_raw_delete BEFORE DELETE ON raw_events BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"
    )
    conn.commit()
    conn.close()
    before = _rows_by_table(real_dev_db)

    rc = c2_db.main(["--env", ".env.dev", "delete", "--hard-delete", "--stream-id", "stream-a", "--yes"])

    assert rc == 1
    assert _rows_by_table(real_dev_db) == before
    assert "simulated failure" in capsys.readouterr().err


def test_hard_delete_works_without_the_extension_on_a_db_without_vec_table(repo, monkeypatch):
    """sqlite-vec を使えない環境で作った DB には raw_events_vec がないので、拡張がなくても止めない。"""
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)
    _break_vec_load_with_missing_package(monkeypatch)

    rc = c2_db.main(["--env", ".env.dev", "delete", "--hard-delete", "--stream-id", "s", "--yes"])

    assert rc == 0
    assert _event_ids(dev_db) == []


def test_backup_no_embeddings_strips_derived_data(repo, real_dev_db):
    """実物の形の DB でも軽量版を作れる。正史は残り、派生データだけが消え、元の DB は変わらない。"""
    source_before = real_dev_db.read_bytes()
    output_dir = repo / "out"

    rc = c2_db.main(["--env", ".env.dev", "backup", "--no-embeddings", "--output", str(output_dir)])

    assert rc == 0
    files = list(output_dir.iterdir())
    assert len(files) == 1
    assert files[0].name.startswith("c2-dev_") and files[0].name.endswith("_no-embeddings.db")
    assert not [name for name in _table_names(files[0]) if name.startswith("raw_events_vec")]
    conn = sqlite3.connect(files[0])
    try:
        assert sorted(row[0] for row in conn.execute("SELECT event_id FROM raw_events")) == ["e1", "e2"]
        assert conn.execute("SELECT COUNT(*) FROM embeddings").fetchone()[0] == 0
    finally:
        conn.close()
    assert real_dev_db.read_bytes() == source_before


@pytest.mark.parametrize("break_load", VEC_LOAD_FAILURES)
def test_backup_no_embeddings_leaves_no_file_when_it_cannot_strip(repo, real_dev_db, monkeypatch, capsys, break_load):
    """取り除けなければ、名前は軽量版で中身は全部入りのファイルも、一時ファイルも残さない。"""
    source_before = real_dev_db.read_bytes()
    output_dir = repo / "out"
    break_load(monkeypatch)

    rc = c2_db.main(["--env", ".env.dev", "backup", "--no-embeddings", "--output", str(output_dir)])

    assert rc == 1
    assert list(output_dir.iterdir()) == []
    assert real_dev_db.read_bytes() == source_before
    assert "ERROR" in capsys.readouterr().err


def test_plain_backup_of_a_real_db_keeps_everything(repo, real_dev_db):
    """素の backup は全部入りのまま写す（拡張は要らない）。"""
    output_dir = repo / "out"

    rc = c2_db.main(["--env", ".env.dev", "backup", "--output", str(output_dir)])

    assert rc == 0
    files = list(output_dir.iterdir())
    assert len(files) == 1
    assert _rows_by_table(files[0]) == _rows_by_table(real_dev_db)


# ─── restore の --from の確認と置き換え ─────────────────────────────────


@pytest.fixture
def restore_target(repo) -> Path:
    """.env.dev が指す、復元の宛先の dev DB を返す。"""
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    _write_env(repo / ".env.dev", dev_db)
    return dev_db


def _data_snapshot(repo: Path) -> dict[str, bytes | None]:
    """data/ の中身を返す。比べると、両方の DB のバイト列が変わらず、退避も一時ファイルも増えていないことが分かる。"""
    return {
        path.relative_to(repo).as_posix(): path.read_bytes() if path.is_file() else None
        for path in (repo / "data").rglob("*")
    }


def _source_not_a_db(path: Path) -> None:
    path.write_bytes(b"this is not a sqlite database, just some text\n" * 200)


def _source_empty_file(path: Path) -> None:
    path.write_bytes(b"")


def _source_cut_after_header(path: Path) -> None:
    _make_real_db(path, [("b1", "stream-a")])
    path.write_bytes(path.read_bytes()[:100])


def _source_cut_in_half(path: Path) -> None:
    _make_real_db(path, [("b1", "stream-a")])
    data = path.read_bytes()
    path.write_bytes(data[: len(data) // 2])


def _source_without_raw_events(path: Path) -> None:
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE something_else (x)")
    conn.commit()
    conn.close()


def _source_with_a_broken_index(path: Path) -> None:
    """開けて raw_events もあるのに、integrity_check が ok を返さない DB を作る（索引のページの件数を 0 にする）。

    WHY: ファイルの途中が壊れた控えは、例外にならず integrity_check の結果にだけ現れる。切り詰めたファイルは開く時点で
    例外になるので、結果を見ない実装でも緑になる。
    """
    _make_real_db(path, [("b1", "stream-a")])
    conn = sqlite3.connect(path)
    try:
        page_size = conn.execute("PRAGMA page_size").fetchone()[0]
        root_page = conn.execute("SELECT rootpage FROM sqlite_master WHERE name = 'idx_type'").fetchone()[0]
    finally:
        conn.close()
    data = bytearray(path.read_bytes())
    # ページの見出しの 3 から 4 バイト目がセルの数（SQLite のファイル形式）。
    offset = page_size * (root_page - 1)
    data[offset + 3:offset + 5] = b"\x00\x00"
    path.write_bytes(bytes(data))


BAD_SOURCES = [
    pytest.param(_source_not_a_db, id="not_a_db"),
    pytest.param(_source_empty_file, id="empty_file"),
    pytest.param(_source_cut_after_header, id="cut_after_header"),
    pytest.param(_source_cut_in_half, id="cut_in_half"),
    pytest.param(_source_without_raw_events, id="no_raw_events"),
    pytest.param(_source_with_a_broken_index, id="broken_index"),
]


@pytest.mark.parametrize("safety_args", [[], ["--no-safety-backup"]], ids=["with_safety", "no_safety"])
@pytest.mark.parametrize("make_source", BAD_SOURCES)
def test_restore_from_a_bad_file_stops_before_touching_the_target(repo, restore_target, capsys, make_source, safety_args):
    """壊れた控えを渡しても宛先を消さない。

    WHY: restore は復旧の操作なので、途中までしか写せていない控えを渡す場面に意味がある。宛先を消してから読むと、
    宛先が 0 バイトで残り、起動すると空の DB へ追記が始まる。--no-safety-backup では元に戻せない。
    """
    before = _data_snapshot(repo)
    source = repo / "bad.db"
    make_source(source)
    source_before = source.read_bytes()

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), *safety_args, "--yes"])

    assert rc == 1
    assert _data_snapshot(repo) == before
    assert source.read_bytes() == source_before, "控えは読むだけ"
    assert str(source) in capsys.readouterr().err


def test_restore_from_a_directory_stops(repo, restore_target):
    """ディレクトリは DB として開けないので止まる。"""
    before = _data_snapshot(repo)
    source = repo / "a_directory"
    source.mkdir()

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 1
    assert _data_snapshot(repo) == before


@pytest.mark.parametrize(
    "spelling",
    ["data/c2-dev.db", "./data/../data/c2-dev.db", "{repo}/data/c2-dev.db"],
    ids=["relative", "dotdot", "absolute"],
)
def test_restore_from_the_target_itself_stops(repo, restore_target, monkeypatch, capsys, spelling):
    """宛先そのものを --from に渡すと止まる。

    WHY: 消してから同じファイルへ写そうとすると、写しが終わらないまま宛先は 0 バイトになる。
    固まったときにテストまで固まらないよう、写しは呼ばれたら失敗にする。
    """
    before = _data_snapshot(repo)

    def must_not_copy(*_args) -> None:
        raise AssertionError("宛先に触る前に止まるはず")

    monkeypatch.setattr(c2_db, "_online_copy", must_not_copy)

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", spelling.format(repo=repo.as_posix()), "--yes"])

    assert rc == 1
    assert _data_snapshot(repo) == before
    assert "same file" in capsys.readouterr().err


def test_restore_checks_the_source_before_asking(repo, restore_target, monkeypatch):
    """使えない控えなら、確認を求める前に止まる（確認に答えてから失敗させない）。"""
    before = _data_snapshot(repo)
    source = repo / "bad.db"
    _source_not_a_db(source)

    def must_not_ask(_prompt: str = "") -> str:
        raise AssertionError("確認の前に止まるはず")

    monkeypatch.setattr("builtins.input", must_not_ask)

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source)])

    assert rc == 1
    assert _data_snapshot(repo) == before


def test_restore_of_a_real_db_replaces_the_target_and_keeps_a_safety_backup(repo, restore_target, capsys):
    """実物の形の DB を復元でき、元の DB は退避に残り、一時ファイルは残らない。"""
    source = repo / "backup.db"
    _make_real_db(source, [("b1", "stream-a")])
    source_before = source.read_bytes()

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 0
    assert _rows_by_table(restore_target) == {"raw_events": ["b1"], "embeddings": ["b1"], "raw_events_vec": ["b1"]}
    assert source.read_bytes() == source_before
    safety = list((repo / "data" / "backups").glob("c2-dev_pre_restore_*.db"))
    assert len(safety) == 1
    assert _event_ids(safety[0]) == ["dev"]
    assert sorted(path.name for path in restore_target.parent.iterdir()) == ["backups", "c2-dev.db", "c2.db"]
    assert "integrity_check: ok" in capsys.readouterr().out


def test_restore_into_a_place_without_a_db_needs_no_safety_backup(repo):
    """宛先に DB がなければ退避は作らず、そのまま置く。"""
    dev_db = repo / "data" / "c2-dev.db"
    _write_env(repo / ".env.dev", dev_db)
    source = repo / "backup.db"
    _make_db(source, "backup")

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 0
    assert _event_ids(dev_db) == ["backup"]
    assert not (repo / "data" / "backups").exists()


def test_cancelled_restore_changes_nothing(repo, restore_target, monkeypatch):
    """確認で断ると、宛先は変わらず、退避も増えない。"""
    before = _data_snapshot(repo)
    source = repo / "backup.db"
    _make_db(source, "backup")
    monkeypatch.setattr("builtins.input", lambda _prompt="": "no")

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source)])

    assert rc == 0
    assert _data_snapshot(repo) == before


def test_restore_keeps_the_target_when_copying_fails(repo, restore_target, monkeypatch, capsys):
    """写しの途中で失敗しても、宛先は元のまま。退避も一時ファイルも残らない。"""
    before = _data_snapshot(repo)
    source = repo / "backup.db"
    _make_db(source, "backup")

    def disk_full(_src: Path, dst: Path) -> None:
        dst.write_bytes(b"partial")
        raise sqlite3.OperationalError("simulated: disk is full")

    monkeypatch.setattr(c2_db, "_online_copy", disk_full)

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 1
    assert _data_snapshot(repo) == before
    assert "simulated: disk is full" in capsys.readouterr().err


def test_restore_temporary_file_is_covered_by_the_ignore_rule(repo, restore_target, monkeypatch):
    """一時ファイルの名前は .db で終わる。中断で残っても .gitignore の data/*.db に入る。

    WHY: 中身は発話の入った DB の写しで、リポは公開する。名前が .gitignore から外れると、中断の後の commit で一緒に入りうる。
    """
    source = repo / "backup.db"
    _make_db(source, "backup")
    written: list[Path] = []
    real_copy = c2_db._online_copy

    def recording_copy(src: Path, dst: Path) -> None:
        written.append(dst)
        real_copy(src, dst)

    monkeypatch.setattr(c2_db, "_online_copy", recording_copy)

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--no-safety-backup", "--yes"])

    assert rc == 0
    assert len(written) == 1
    assert written[0].parent == restore_target.parent, "data/ の中に置く"
    assert written[0].suffix == ".db"
    assert "data/*.db" in (REPO_ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()


def test_restore_keeps_the_target_when_the_copy_is_broken(repo, restore_target, monkeypatch):
    """写した一時ファイルの確認で落ちたら置き換えない。"""
    before = _data_snapshot(repo)
    source = repo / "backup.db"
    _make_db(source, "backup")
    real_check = c2_db._db_file_problem

    def broken_copy(path: Path) -> str | None:
        return "simulated: broken copy" if path != source else real_check(path)

    monkeypatch.setattr(c2_db, "_db_file_problem", broken_copy)

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 1
    assert _data_snapshot(repo) == before


def test_restore_over_a_broken_target_needs_no_safety_backup_to_proceed(repo, capsys):
    """宛先が壊れていると退避を取れない。止めて、--no-safety-backup を案内し、指定すれば戻せる。"""
    dev_db = repo / "data" / "c2-dev.db"
    dev_db.write_bytes(b"this is not a sqlite database\n" * 200)
    before = dev_db.read_bytes()
    _write_env(repo / ".env.dev", dev_db)
    source = repo / "backup.db"
    _make_db(source, "backup")

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 1
    assert dev_db.read_bytes() == before
    assert list((repo / "data" / "backups").iterdir()) == [], "作りかけの退避を残さない"
    assert "--no-safety-backup" in capsys.readouterr().err

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--no-safety-backup", "--yes"])

    assert rc == 0
    assert _event_ids(dev_db) == ["backup"]


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
def test_restore_removes_stale_sidecars_of_the_target(repo, restore_target, suffix):
    """古いジャーナルが新しい DB の隣に残ると、次に開いたときの不整合の元になる。"""
    sidecar = restore_target.parent / f"{restore_target.name}{suffix}"
    sidecar.write_bytes(b"stale")
    source = repo / "backup.db"
    _make_db(source, "backup")

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--no-safety-backup", "--yes"])

    assert rc == 0
    # WHY: 先に DB を開くと SQLite が読めないジャーナルを片付けるので、スクリプトが消したことを確かめられない
    assert not sidecar.exists()
    assert _event_ids(restore_target) == ["backup"]


@pytest.mark.parametrize(
    "folder",
    ["日本語 の パス", "per%20cent", "ha#sh", "brack[et]", "it's"],
    ids=["japanese_and_spaces", "percent", "hash", "brackets", "quote"],
)
def test_restore_from_a_path_with_special_characters(repo, restore_target, folder):
    """--from の確認は URI で開くので、URI で特別な意味を持つ文字を含むパスでも開ける。"""
    source = repo / folder / "backup.db"
    source.parent.mkdir()
    _make_db(source, "backup")

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 0
    assert _event_ids(restore_target) == ["backup"]


@pytest.mark.skipif(sys.platform != "win32", reason="管理共有を通る UNC パスは Windows だけ")
def test_restore_from_a_unc_path(repo, restore_target):
    """ネットワーク共有に置いた控えからも戻せる（SQLite の URI は localhost 以外の authority を拒むので、書き方に注意が要る）。"""
    source = repo / "backup.db"
    _make_db(source, "backup")
    absolute = str(source.resolve())
    unc = Path(rf"\\localhost\{absolute[0]}$") / absolute[3:]
    if not unc.exists():
        pytest.skip("管理共有を使えない環境")

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(unc), "--yes"])

    assert rc == 0
    assert _event_ids(restore_target) == ["backup"]


def test_restore_from_a_file_next_to_the_target_keeps_the_source(repo, restore_target):
    """宛先の隣にある控え（前回の中断の残りのような名前でも）を一時ファイルと取り違えて消さない。"""
    source = restore_target.parent / f"{restore_target.stem}.restoring.db"
    _make_db(source, "backup")
    source_before = source.read_bytes()

    rc = c2_db.main(["--env", ".env.dev", "restore", "--from", str(source), "--yes"])

    assert rc == 0
    assert _event_ids(restore_target) == ["backup"]
    assert source.read_bytes() == source_before


def test_source_check_only_reads(repo):
    """--from の確認は読み取り専用で開く。読み書きで開くと、ないファイルを作り、控えのジャーナルで控えを書き換えうる。"""
    missing = repo / "no-such-file.db"

    problem = c2_db._db_file_problem(missing)

    assert problem is not None
    assert not missing.exists()


# ─── 作業ディレクトリによらないこと ───────────────────────────────────


def test_fixture_keeps_the_working_directory_inside_the_temp_dir(repo):
    """テストの操作は一時ディレクトリの中で流す。実リポのルートで流しても実の data/ に届かないように。"""
    assert Path.cwd().resolve() == repo.resolve()


def test_archive_recreates_the_db_under_repo_root_not_the_working_directory(repo, monkeypatch, capsys):
    """相対の C2_DB_PATH でも、空の DB は退避したのと同じリポのルート基準の場所に作る。

    WHY: 作り直しだけが作業ディレクトリ基準だと、別の場所から流したときに宛先の DB はないまま別の場所に空の DB ができ、
    「宛先を初期化した」と嘘を言う。作業ディレクトリに同じ名前の DB があれば、それを開いて次元の違う vec テーブルを作り直す。
    """
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    (repo / ".env.dev").write_text("C2_DB_PATH=./data/c2-dev.db\n", encoding="utf-8")
    elsewhere = repo / "elsewhere"
    decoy = elsewhere / "data" / "c2-dev.db"
    _make_db(decoy, "decoy")
    decoy_before = decoy.read_bytes()
    monkeypatch.chdir(elsewhere)

    rc = c2_db.main(["--env", ".env.dev", "delete", "--yes"])

    assert rc == 0
    assert _event_ids(dev_db) == []
    assert decoy.read_bytes() == decoy_before
    assert str(dev_db) in capsys.readouterr().out


def test_archive_does_not_create_anything_in_the_working_directory(repo, monkeypatch):
    """別の場所から流しても、作業ディレクトリに data/ を作らない。"""
    dev_db = repo / "data" / "c2-dev.db"
    _make_db(dev_db, "dev")
    (repo / ".env.dev").write_text("C2_DB_PATH=./data/c2-dev.db\n", encoding="utf-8")
    elsewhere = repo / "elsewhere"
    elsewhere.mkdir()
    monkeypatch.chdir(elsewhere)

    rc = c2_db.main(["--env", ".env.dev", "delete", "--yes"])

    assert rc == 0
    assert list(elsewhere.iterdir()) == []


# ─── 「env loaded」の表示 ─────────────────────────────────────────────


def test_env_loaded_is_shown_when_files_were_read(repo, capsys):
    """実際に読めたときは、base と overlay の両方を「読んだ」と出す。"""
    dev_db = repo / "data" / "c2-dev.db"
    _write_env(repo / ".env.dev", dev_db)

    c2_db.main(["--env", ".env.dev", "backup", "--output", str(repo / "out")])

    err = capsys.readouterr().err
    assert "env loaded (base)" in err
    assert "env loaded (overlay)" in err


def test_env_loaded_is_not_shown_when_dotenv_is_disabled(repo, monkeypatch, capsys):
    """PYTHON_DOTENV_DISABLED で何も読んでいないのに「読んだ」とは出さず、警告する。"""
    _write_env(repo / ".env.dev", repo / "data" / "c2-dev.db")
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")

    c2_db.main(["--env", ".env.dev", "backup", "--output", str(repo / "out")])

    err = capsys.readouterr().err
    assert "env loaded" not in err
    assert "warning" in err
    assert "PYTHON_DOTENV_DISABLED" in err


def test_env_loaded_is_not_shown_for_empty_overlay(repo, capsys):
    """空の .env.dev からは何も読めていないので、overlay を「読んだ」とは出さない。"""
    (repo / ".env.dev").write_text("", encoding="utf-8")

    c2_db.main(["--env", ".env.dev", "backup", "--output", str(repo / "out")])

    err = capsys.readouterr().err
    assert "env loaded (base)" in err
    assert "env loaded (overlay)" not in err
    assert "warning" in err


# ─── docstring の実行例 ───────────────────────────────────────────────


def test_docstring_examples_are_accepted_by_argparse():
    """docstring の実行例は、どれも argparse に受け付けられる（--env はサブコマンドの前）。

    引数の組み立てを確かめるだけで、main() は呼ばないので DB には触らない。
    """
    prefix = "uv run python -m scripts.c2_db "
    examples = [
        shlex.split(line.strip().removeprefix(prefix), comments=True)
        for line in c2_db.__doc__.splitlines()
        if line.strip().startswith(prefix)
    ]
    assert examples, "docstring から実行例を取り出せていない"

    parser = c2_db._build_parser()
    rejected = []
    for args in examples:
        try:
            parser.parse_args(args)
        except SystemExit:
            rejected.append(" ".join(args))

    assert rejected == []
