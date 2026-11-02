"""
tests/test_run_scripts.py — scripts/run_dev.ps1 と run_prod.ps1 のテスト

起動前の分離の確認は、スクリプトの写しを一時ディレクトリへ置き、uv を呼び出しの記録だけの偽物に替えて、
PowerShell で最後まで流して確かめる。読む env ファイルも作業ディレクトリも写しの中に閉じるので、
実の env ファイルは読まず、C2 も起動しない。流さなくても分かる約束（起動行やコメント）は文字列で確かめる。
"""

import itertools
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = REPO_ROOT / "scripts"

RUN_SCRIPTS = ["run_dev.ps1", "run_prod.ps1"]
ALL_SCRIPTS = [*RUN_SCRIPTS, "c2-db.ps1"]

# コメントではなく uv を呼ぶ行。& を前に付けた呼び方も拾う
_UV_LINE = re.compile(r"\s*(&\s*)?uv(\.exe)?\s")

# WHY: Windows の subprocess は env の PATH で実行ファイルを探さないので、親のうちに絶対パスにしておく。
_PWSH = shutil.which("pwsh")
needs_pwsh = pytest.mark.skipif(_PWSH is None, reason="pwsh がない環境")
# Windows に標準で入っている古い版 (5.1)。誤ってこちらで開いたときの動きを確かめる。
_WINDOWS_POWERSHELL = shutil.which("powershell")
# 円記号が区切り文字になるのは Windows だけ。ほかの OS では別のファイル名なので本番と同じ場所ではない。
_WINDOWS_ONLY = pytest.mark.skipif(os.name != "nt", reason="円記号が区切り文字になるのは Windows だけ")

# 起動に渡る分離の設定。親の値を子へ渡さず（渡すと env ファイルに行がない場面を作れない）、偽の uv が値を記録する。
_RECORDED_VARS = ("C2_DB_PATH", "C2_API_PORT", "REDIS_STREAM_KEY", "REDIS_CONSUMER_GROUP")

_UV_CMD = (
    "@echo off\n"
    + '>>"%UV_STUB_LOG%" echo ARGS %*\n'
    + "".join(f'>>"%UV_STUB_LOG%" echo {name}=%{name}%\n' for name in _RECORDED_VARS)
)
_UV_SH = (
    "#!/bin/sh\n"
    + 'echo "ARGS $*" >> "$UV_STUB_LOG"\n'
    + "".join(f'echo "{name}=${name}" >> "$UV_STUB_LOG"\n' for name in _RECORDED_VARS)
)


class Scene:
    """スクリプトの写し、偽の uv、雛形どおりの .env と .env.dev を置いた一時ディレクトリ。

    スクリプトの $RepoRoot は自分の場所から決まるので、写しを流すと読むのはこの中の env ファイルだけになる。
    """

    def __init__(self, root: Path) -> None:
        self.root = root
        # 起動するシェルに残っている値（前の実行の残りなど）
        self.env: dict[str, str] = {}
        self._log = root / "uv.log"
        scripts = root / "scripts"
        scripts.mkdir(parents=True)
        for name in ALL_SCRIPTS:
            shutil.copy(SCRIPTS_DIR / name, scripts / name)
        self._bin = root / "bin"
        self._bin.mkdir()
        if os.name == "nt":
            (self._bin / "uv.cmd").write_text(_UV_CMD, encoding="ascii", newline="\r\n")
        else:
            stub = self._bin / "uv"
            stub.write_text(_UV_SH, encoding="ascii")
            stub.chmod(0o755)
        shutil.copy(REPO_ROOT / ".env.example", root / ".env")
        shutil.copy(REPO_ROOT / ".env.dev.example", root / ".env.dev")

    def set_lines(self, env_file: str, values: dict[str, str | None]) -> None:
        """env ファイルの行を差し替える。None はその行を消す。値の {root} は写しのルートに置き換える。"""
        path = self.root / env_file
        lines = path.read_text(encoding="utf-8").splitlines()
        for key, value in values.items():
            lines = [line for line in lines if not re.match(rf"\s*{key}\s*=", line)]
            if value is not None:
                lines.append(f"{key}={value.format(root=self.root.as_posix())}")
        path.write_text("\n".join(lines) + "\n", encoding="utf-8")

    def _child_env(self) -> dict[str, str]:
        """子の環境を返す。

        WHY: PATH を偽の uv とシステムのコマンドだけにする。本物の uv が先に見つかると、依存の同期や C2 の起動が走ってしまう。
        """
        system = str(Path(os.environ["SystemRoot"]) / "System32") if os.name == "nt" else "/usr/bin:/bin"
        inherited = {name: value for name, value in os.environ.items() if name not in _RECORDED_VARS}
        return {
            **inherited,
            "PATH": f"{self._bin}{os.pathsep}{system}",
            "UV_STUB_LOG": str(self._log),
            **self.env,
        }

    def run(self, script: str, *args: str, cwd: Path | None = None) -> subprocess.CompletedProcess:
        """スクリプトを流す。日本語の出力を読むため、出力の文字コードを UTF-8 へ揃えて -Command で呼ぶ。

        cwd を渡すと、そこを作業ディレクトリにして起動する（既定は写しのルート）。
        """
        command = (
            "[Console]::OutputEncoding = [System.Text.Encoding]::UTF8; "
            f"& '{self.root / 'scripts' / script}' {' '.join(args)}; exit $LASTEXITCODE"
        )
        return subprocess.run(
            [_PWSH, "-NoProfile", "-NonInteractive", "-Command", command],
            capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120, check=False,
            env=self._child_env(), cwd=cwd or self.root, stdin=subprocess.DEVNULL,
        )

    @property
    def uv_lines(self) -> list[str]:
        """偽の uv が記録した行。"""
        return self._log.read_text(encoding="ascii").splitlines() if self._log.exists() else []

    @property
    def uv_calls(self) -> list[str]:
        """偽の uv に渡った引数。"""
        return [line.removeprefix("ARGS ").strip() for line in self.uv_lines if line.startswith("ARGS ")]

    def recorded(self, name: str) -> str:
        """最後の uv の呼び出しに渡った環境変数の値を返す。"""
        prefix = f"{name}="
        return [line.removeprefix(prefix).strip() for line in self.uv_lines if line.startswith(prefix)][-1]


@pytest.fixture
def scene(tmp_path) -> Scene:
    """雛形どおりで起動まで届く場面を返す。テストは env ファイルの行やシェルの値を変えてから run を呼ぶ。"""
    return Scene(tmp_path / "repo")


def _assert_stopped_before_uv(scene: Scene, done: subprocess.CompletedProcess, reason: str) -> None:
    """exit 1 で止まり、uv を呼ばず、理由を出していることを確かめる。"""
    output = done.stdout + done.stderr
    assert done.returncode == 1, output
    assert scene.uv_calls == [], output
    assert reason in output, output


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


# ─── PowerShell の版 ──────────────────────────────────────────────────


@pytest.mark.parametrize("script", ALL_SCRIPTS)
def test_powershell_7_5_is_required_on_the_first_line(script):
    """1 行目で版を求める。

    WHY: 日本語の Windows の PowerShell 5.1 は UTF-8 の日本語を読み違え、文字化けした構文エラーだけを出す。また、
    REDIS_STREAM_KEY= の検査には空の値の環境変数が要る（7.4 以前は空の値を入れると環境変数ごと消える）。
    """
    assert _script_lines(script)[0] == "#Requires -Version 7.5"


@pytest.mark.skipif(_WINDOWS_POWERSHELL is None, reason="Windows PowerShell がない環境")
@pytest.mark.parametrize("script", ALL_SCRIPTS)
def test_windows_powershell_stops_with_the_reason(scene, script):
    """古い版で開くと、読めない構文エラーではなく版の違いとして止まり、何も起動しない。"""
    done = subprocess.run(
        [_WINDOWS_POWERSHELL, "-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass",
         "-File", str(scene.root / "scripts" / script)],
        capture_output=True, timeout=120, check=False, env=scene._child_env(), cwd=scene.root,
        stdin=subprocess.DEVNULL,
    )

    # 文面は OS の言語で変わるので、エラーの識別子で確かめる。
    assert b"ScriptRequiresUnmatchedPSVersion" in done.stdout + done.stderr
    assert done.returncode == 1
    assert scene.uv_calls == []


@needs_pwsh
def test_c2_db_comment_based_help_still_works(scene):
    """#Requires はコメントベースヘルプより前に置くので、ヘルプが読めなくなっていないことを確かめる。"""
    done = scene.run("c2-db.ps1", "-Detailed")

    assert done.returncode == 0, done.stdout + done.stderr
    assert "ラッパースクリプト" in done.stdout
    assert ".PARAMETER" not in done.stdout, "ヘルプとして解釈されず本文のまま出ていないこと"
    assert "-NoSafetyBackup" in done.stdout
    assert scene.uv_calls == []


# ─── [ ] を含むパス ───────────────────────────────────────────────────


@pytest.fixture
def bracket_scene(tmp_path) -> Scene:
    """[ ] を含むパスに置いた場面を返す。PowerShell のパスの引数はワイルドカードとして読むので、ここが壊れやすい。"""
    return Scene(tmp_path / "work[2026]" / "repo")


@needs_pwsh
@pytest.mark.parametrize("script", RUN_SCRIPTS)
def test_run_script_reaches_uv_from_a_path_with_brackets(bracket_scene, script):
    """[ ] を含む場所へ clone しても起動する。止まると窓にしか原因が出ず、aibyss start は「応答なし」とだけ言う。"""
    done = bracket_scene.run(script)

    assert done.returncode == 0, done.stdout + done.stderr
    assert len(bracket_scene.uv_calls) == 1
    # env ファイルも読めていること（読めないと雛形の値が uv に渡らない）
    assert bracket_scene.recorded("REDIS_STREAM_KEY").startswith("aibyss:events")


@needs_pwsh
def test_run_dev_reads_the_base_env_file_from_a_path_with_brackets(bracket_scene):
    """[ ] を含む場所でも .env を読む。

    WHY: .env は任意なので、ワイルドカードと読んで「ない」と判定しても止まらない。共通の設定と本番 DB の場所が黙って
    抜けたまま起動する。雛形の .env.dev は分離の値を全部書いているので、それだけでは気づけない。
    """
    bracket_scene.set_lines(".env", {"REDIS_CONSUMER_GROUP": "cg-only-in-base"})
    bracket_scene.set_lines(".env.dev", {"REDIS_CONSUMER_GROUP": None})

    done = bracket_scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert bracket_scene.recorded("REDIS_CONSUMER_GROUP") == "cg-only-in-base"


@needs_pwsh
def test_run_script_stops_when_the_env_file_is_missing_from_a_path_with_brackets(bracket_scene):
    """[ ] を含むパスでも、ファイルの有無を正しく判定する。"""
    (bracket_scene.root / ".env.dev").unlink()

    done = bracket_scene.run("run_dev.ps1")

    _assert_stopped_before_uv(bracket_scene, done, ".env.dev が見つかりません")


@needs_pwsh
def test_c2_db_reaches_uv_from_a_path_with_brackets(bracket_scene):
    """c2-db.ps1 も同じ。リポのルートへ移ってから uv を呼ぶ。"""
    done = bracket_scene.run("c2-db.ps1", "backup", "prod")

    assert done.returncode == 0, done.stdout + done.stderr
    assert len(bracket_scene.uv_calls) == 1
    assert bracket_scene.uv_calls[0].endswith("python -m scripts.c2_db --env .env backup")


# ─── run_dev.ps1 の分離の確認 ─────────────────────────────────────────


@needs_pwsh
@pytest.mark.parametrize(
    ("base", "dev"),
    [
        pytest.param({}, {"C2_DB_PATH": "./data/c2.db"}, id="default_db"),
        pytest.param({}, {"C2_DB_PATH": r".\data\c2.db"}, id="default_db_backslash", marks=_WINDOWS_ONLY),
        pytest.param({}, {"C2_DB_PATH": "data/c2.db"}, id="default_db_without_dot"),
        pytest.param({}, {"C2_DB_PATH": r"data\c2.db"}, id="default_db_backslash_without_dot", marks=_WINDOWS_ONLY),
        pytest.param({}, {"C2_DB_PATH": "./data/../data/c2.db"}, id="default_db_dotdot"),
        pytest.param({}, {"C2_DB_PATH": ".//data//c2.db"}, id="default_db_double_separator"),
        pytest.param({}, {"C2_DB_PATH": "./DATA/C2.DB"}, id="default_db_upper_case"),
        pytest.param({}, {"C2_DB_PATH": "{root}/data/c2.db"}, id="default_db_absolute"),
        # .env が本番の場所を別に決めているとき
        pytest.param({"C2_DB_PATH": "./data/prod.db"}, {"C2_DB_PATH": None}, id="base_value_no_dev_line"),
        pytest.param({"C2_DB_PATH": "{root}/data/prod.db"}, {"C2_DB_PATH": None}, id="base_absolute_no_dev_line"),
        pytest.param({"C2_DB_PATH": "./data/prod.db"}, {"C2_DB_PATH": "data/prod.db"}, id="base_value_other_spelling"),
        pytest.param({"C2_DB_PATH": "./data/prod.db"}, {"C2_DB_PATH": "{root}/data/prod.db"}, id="base_value_absolute"),
        # .env が別の場所でも、既定の場所は本番の置き場所
        pytest.param({"C2_DB_PATH": "./data/prod.db"}, {"C2_DB_PATH": "data/c2.db"}, id="default_db_with_other_base"),
    ],
)
def test_run_dev_stops_when_db_path_is_production(scene, base, dev):
    """書き方によらず、.env の値か既定の data/c2.db と同じ場所なら止める。dev の発話が正史へ混ざると戻しにくい。"""
    scene.set_lines(".env", base)
    scene.set_lines(".env.dev", dev)

    done = scene.run("run_dev.ps1")

    _assert_stopped_before_uv(scene, done, "本番 DB")


@needs_pwsh
@pytest.mark.parametrize(
    ("base", "dev"),
    [
        pytest.param({"C2_DB_PATH": None}, {"C2_DB_PATH": None}, id="no_line"),
        pytest.param({}, {"C2_DB_PATH": ""}, id="empty"),
        pytest.param({}, {"C2_DB_PATH": '"  "'}, id="blank"),
    ],
)
def test_run_dev_stops_when_db_path_is_unset_or_empty(scene, base, dev):
    """未設定は C2 の既定の本番 DB へ向き、空の値は正史へ書けないので止める。"""
    scene.set_lines(".env", base)
    scene.set_lines(".env.dev", dev)

    done = scene.run("run_dev.ps1")

    _assert_stopped_before_uv(scene, done, "C2_DB_PATH が未設定か空")


@needs_pwsh
@pytest.mark.parametrize(
    ("base", "dev", "reason"),
    [
        pytest.param({}, {"REDIS_STREAM_KEY": "aibyss:events"}, "本番ストリーム", id="production"),
        pytest.param({}, {"REDIS_STREAM_KEY": None}, "本番ストリーム", id="base_value_no_dev_line"),
        pytest.param(
            {"REDIS_STREAM_KEY": None}, {"REDIS_STREAM_KEY": None}, "REDIS_STREAM_KEY が未設定か空", id="no_line"
        ),
        pytest.param({}, {"REDIS_STREAM_KEY": ""}, "REDIS_STREAM_KEY が未設定か空", id="empty"),
        pytest.param({}, {"REDIS_STREAM_KEY": '"  "'}, "REDIS_STREAM_KEY が未設定か空", id="blank"),
    ],
)
def test_run_dev_stops_when_stream_is_production_unset_or_empty(scene, base, dev, reason):
    """未設定は C2 の既定の本番ストリームへ向き、group が別でも本番の発話を dev の DB へ読み込む。空の名前には何も届かない。"""
    scene.set_lines(".env", base)
    scene.set_lines(".env.dev", dev)

    done = scene.run("run_dev.ps1")

    _assert_stopped_before_uv(scene, done, reason)


@needs_pwsh
def test_run_dev_stops_on_the_production_port(scene):
    """本番と同じポートでは、並行稼働の前提が崩れる。"""
    scene.set_lines(".env.dev", {"C2_API_PORT": "8100"})

    done = scene.run("run_dev.ps1")

    _assert_stopped_before_uv(scene, done, "本番ポート")


@needs_pwsh
def test_run_dev_stops_on_the_production_group(scene):
    """本番と同じグループは、本番 C2 と発話を取り合う。"""
    scene.set_lines(".env.dev", {"REDIS_CONSUMER_GROUP": "cg-c2"})

    done = scene.run("run_dev.ps1")

    _assert_stopped_before_uv(scene, done, "本番 CG")


@needs_pwsh
def test_run_dev_starts_without_a_group_line(scene):
    """グループの未設定は既定の cg-c2 になるが、読むのは dev のストリームなので本番と取り合わない。止めない。"""
    scene.set_lines(".env", {"REDIS_CONSUMER_GROUP": None})
    scene.set_lines(".env.dev", {"REDIS_CONSUMER_GROUP": None})

    done = scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert scene.recorded("REDIS_STREAM_KEY") == "aibyss:events-dev"
    assert scene.recorded("REDIS_CONSUMER_GROUP") == ""


@needs_pwsh
@pytest.mark.parametrize(
    ("base", "dev"),
    [
        pytest.param({"C2_DB_PATH": "./data/prod.db"}, {"C2_DB_PATH": "./data/c2.db"}, id="default_db"),
        pytest.param({"C2_DB_PATH": "./data/prod.db"}, {"C2_DB_PATH": "./data/prod.db"}, id="base_value"),
    ],
)
def test_run_dev_compares_db_paths_from_the_repo_root_wherever_it_is_started(scene, tmp_path, base, dev):
    """別の作業ディレクトリから起動しても、相対パスはリポのルートから解決して比べる。

    WHY: aibyss start の窓は、start を流した場所を作業ディレクトリにして run_dev.ps1 を開く。Set-Location は .NET の
    現在のディレクトリを変えないので、基準を渡さない GetFullPath は起動元から解決する。C2 は同じ値をリポのルートから
    解決するので、比較だけがずれて本番 DB を見逃し、dev の発話が追記のみの正史へ入る。
    """
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    scene.set_lines(".env", base)
    scene.set_lines(".env.dev", dev)

    done = scene.run("run_dev.ps1", cwd=elsewhere)

    _assert_stopped_before_uv(scene, done, "C2_DB_PATH が本番 DB")


@needs_pwsh
def test_run_dev_starts_with_the_templates(scene):
    """雛形どおりの .env と .env.dev は uv まで届き、分離された値で起動する。"""
    done = scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert len(scene.uv_calls) == 1
    assert "--port 8101" in scene.uv_calls[0]
    assert scene.recorded("C2_DB_PATH") == "./data/c2-dev.db"
    assert scene.recorded("REDIS_STREAM_KEY") == "aibyss:events-dev"
    assert scene.recorded("REDIS_CONSUMER_GROUP") == "cg-c2-dev"


@needs_pwsh
def test_run_dev_starts_without_a_base_env_file(scene):
    """.env は任意（案内のとおり）。.env.dev だけでも起動する。"""
    (scene.root / ".env").unlink()

    done = scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert len(scene.uv_calls) == 1


@needs_pwsh
def test_run_dev_starts_with_an_absolute_db_path_that_is_not_production(scene):
    """本番と別の場所なら、絶対パスでも止めない。"""
    scene.set_lines(".env.dev", {"C2_DB_PATH": "{root}/elsewhere/dev.db"})

    done = scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert scene.recorded("C2_DB_PATH") == f"{scene.root.as_posix()}/elsewhere/dev.db"


@needs_pwsh
def test_run_dev_can_be_run_again_in_the_same_shell(scene):
    """前回の run_dev が残した値を、.env の値（本番の場所）と取り違えない。

    WHY: 同じ窓で Ctrl+C のあとに流し直すのはよくある操作。.env に行がないと、読んだ直後の値は前回の残りなので、
    それを本番とみなすと正しい .env.dev で止まる。
    """
    scene.set_lines(".env", {"C2_DB_PATH": None})
    scene.env = {"C2_DB_PATH": "./data/c2-dev.db"}

    done = scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert scene.recorded("C2_DB_PATH") == "./data/c2-dev.db"


@needs_pwsh
def test_run_dev_file_wins_over_production_values_left_in_the_shell(scene):
    """run_prod の後の同じシェルでも、.env.dev の値が勝つので止めない。"""
    scene.env = {
        "C2_DB_PATH": "./data/c2.db",
        "C2_API_PORT": "8100",
        "REDIS_STREAM_KEY": "aibyss:events",
        "REDIS_CONSUMER_GROUP": "cg-c2",
    }

    done = scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert scene.recorded("C2_DB_PATH") == "./data/c2-dev.db"
    assert scene.recorded("REDIS_STREAM_KEY") == "aibyss:events-dev"


@needs_pwsh
def test_run_dev_keeps_the_shell_value_when_neither_file_has_the_line(scene):
    """どちらのファイルにも行がなければシェルの値が効く（見出しの優先順のとおり）。読む間だけ外した値を戻す。"""
    scene.set_lines(".env", {"C2_DB_PATH": None})
    scene.set_lines(".env.dev", {"C2_DB_PATH": None})
    scene.env = {"C2_DB_PATH": "./data/from-shell.db"}

    done = scene.run("run_dev.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert scene.recorded("C2_DB_PATH") == "./data/from-shell.db"


@needs_pwsh
def test_run_dev_stops_on_the_default_db_left_in_the_shell(scene):
    """どちらのファイルにも行がなければシェルの値が効くので、本番の場所なら止める。"""
    scene.set_lines(".env", {"C2_DB_PATH": None})
    scene.set_lines(".env.dev", {"C2_DB_PATH": None})
    scene.env = {"C2_DB_PATH": "data/c2.db"}

    done = scene.run("run_dev.ps1")

    _assert_stopped_before_uv(scene, done, "本番 DB")


# ─── run_prod.ps1 の分離の確認 ────────────────────────────────────────


@needs_pwsh
@pytest.mark.parametrize(
    ("value", "reason"),
    [
        pytest.param("aibyss:events-dev", "dev ストリーム", id="dev_stream"),
        pytest.param("", "空です", id="empty"),
        pytest.param('"  "', "空です", id="blank"),
    ],
)
def test_run_prod_stops_on_a_stream_that_is_not_production(scene, value, reason):
    """dev のストリームは過去の発話が丸ごと本番 DB へ入り、空の名前はどこからも届かないので、起動しない。"""
    scene.set_lines(".env", {"REDIS_STREAM_KEY": value})

    done = scene.run("run_prod.ps1")

    _assert_stopped_before_uv(scene, done, reason)


@needs_pwsh
def test_run_prod_stops_on_a_dev_stream_left_in_the_shell(scene):
    """.env に行がなければシェルの値が効く。run_dev の後の同じシェルで、本番 DB へ dev の発話を入れない。"""
    scene.set_lines(".env", {"REDIS_STREAM_KEY": None})
    scene.env = {"REDIS_STREAM_KEY": "aibyss:events-dev"}

    done = scene.run("run_prod.ps1")

    _assert_stopped_before_uv(scene, done, "dev ストリーム")


@needs_pwsh
def test_run_prod_starts_with_the_template(scene):
    """雛形どおりの .env は uv まで届く（案内している手順が止まらないこと）。"""
    done = scene.run("run_prod.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert len(scene.uv_calls) == 1
    assert scene.uv_calls[0].startswith("run --frozen uvicorn coral_chronicle.main:app")
    assert scene.recorded("REDIS_STREAM_KEY") == "aibyss:events"
    assert scene.recorded("C2_DB_PATH") == "./data/c2.db"


@needs_pwsh
def test_run_prod_starts_without_a_stream_line(scene):
    """行がないのは正しい設定。C2 の既定は本番のストリームなので、.env を最小にした利用者を止めない。"""
    scene.set_lines(".env", {"REDIS_STREAM_KEY": None})

    done = scene.run("run_prod.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert len(scene.uv_calls) == 1
    assert scene.recorded("REDIS_STREAM_KEY") == ""


@needs_pwsh
def test_run_prod_file_wins_over_a_dev_stream_left_in_the_shell(scene):
    """.env に行があれば、シェルに残った dev の値はファイルの値に負けるので止めない。"""
    scene.env = {"REDIS_STREAM_KEY": "aibyss:events-dev"}

    done = scene.run("run_prod.ps1")

    assert done.returncode == 0, done.stdout + done.stderr
    assert scene.recorded("REDIS_STREAM_KEY") == "aibyss:events"
