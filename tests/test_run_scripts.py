"""
tests/test_run_scripts.py — scripts/run_dev.ps1 と run_prod.ps1 の起動行のテスト

PowerShell で流さず、文字列として確かめる。流すと実の env ファイルを読んで C2 が起動してしまうので。
"""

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
