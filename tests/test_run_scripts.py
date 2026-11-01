"""
tests/test_run_scripts.py — scripts/run_dev.ps1 と run_prod.ps1 の起動行のテスト

PowerShell で流さず、文字列として確かめる。流すと実の env ファイルを読んで C2 が起動してしまうので。
"""

import itertools
import re
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parents[1] / "scripts"

RUN_SCRIPTS = ["run_dev.ps1", "run_prod.ps1"]

# コメントではなく uv を呼ぶ行。& を前に付けた呼び方も拾う
_UV_LINE = re.compile(r"\s*(&\s*)?uv(\.exe)?\s")


def _script_lines(script: str) -> list[str]:
    """scripts/ のスクリプトの全行を返す。"""
    return (SCRIPTS_DIR / script).read_text(encoding="utf-8").splitlines()


@pytest.mark.parametrize("script", RUN_SCRIPTS)
def test_uv_line_is_frozen_and_listens_only_on_loopback(script):
    """uv の行は uv run --frozen で始まり、待ち受けは --host 127.0.0.1 だけ。

    WHY: 素の uv run に戻ると起動のたびに uv.lock が書き換わりうる。--host を広げると、
    認証のない読み書きの API が LAN へ出る。どちらも起動はするので、外れても誰も気づかない。
    """
    uv_lines = [line.strip() for line in _script_lines(script) if _UV_LINE.match(line)]

    assert len(uv_lines) == 1, uv_lines
    assert uv_lines[0].startswith("uv run --frozen ")
    assert re.findall(r"--host\s+(\S+)", uv_lines[0]) == ["127.0.0.1"]


@pytest.mark.parametrize("script", RUN_SCRIPTS)
def test_frozen_comment_says_the_environment_can_still_sync(script):
    """uv の行のコメントは、venv がずれていれば同期されることを隠さない。

    WHY: --frozen は uv.lock を書き換えないだけで、起動の時点で依存を入れ替えることはある。
    「依存が動かない」と読めると、配信の直前に同期が走りうることを見落とす。
    """
    lines = _script_lines(script)
    uv_index = next(i for i, line in enumerate(lines) if _UV_LINE.match(line))
    comments: list[str] = []
    for line in reversed(lines[:uv_index]):
        if not line.lstrip().startswith("#"):
            break
        comments.append(line)
    comment_block = "\n".join(comments)

    assert "--frozen" in comment_block
    assert "同期" in comment_block
    assert "依存が動かない" not in comment_block


@pytest.mark.parametrize(
    ("script", "stated_priority", "load_count"),
    [
        ("run_dev.ps1", ".env.dev > .env > プロセス環境変数", 2),
        ("run_prod.ps1", ".env > プロセス環境変数", 1),
    ],
)
def test_header_states_the_env_priority_the_script_implements(
    script, stated_priority, load_count
):
    """先頭コメントの優先順は実動と同じ。どの読み込みも -Override なので env ファイルが勝つ。

    WHY: 逆に書いてあると、シェルで立てた値で上書きしたつもりの起動が別の設定で動く。
    -Override を外すときにコメントも直すよう、読み込みの行と一緒に確かめる。
    """
    lines = _script_lines(script)
    header = "\n".join(itertools.takewhile(lambda line: line.startswith("#"), lines))
    load_lines = [line.strip() for line in lines if line.strip().startswith("Import-DotEnvFile -Path")]

    assert stated_priority in header
    assert len(load_lines) == load_count, load_lines
    assert all(line.endswith(" -Override") for line in load_lines), load_lines
