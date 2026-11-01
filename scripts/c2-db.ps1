#Requires -Version 7.5
# WHY: 下の <# との間の空行を消さない。隣の行のコメントは 1 つのブロックとして読まれ、Get-Help がヘルプを見つけられなくなる。

<#
.SYNOPSIS
    C2 SQLite DB のバックアップ・リストア・削除を行うラッパースクリプト。

.DESCRIPTION
    aibyss-coral-chronicle の data/c2.db / data/c2-dev.db に対する
    メンテナンス操作を提供する PowerShell ラッパー。実体は scripts/c2_db.py
    （Python CLI）で、本スクリプトは引数の組み立てと uv 経由の起動を担う。

    引数無しで実行するとサマリヘルプを表示する。

    サブコマンド:
      backup  : DB の一貫スナップショットを取得（C2 起動中でも安全）
      restore : バックアップから DB を復元（要 C2 停止、上書き前に自動退避）
      delete  : DB をアーカイブして再初期化（default）、または条件付きで真の DELETE

.PARAMETER Command
    実行するサブコマンド。backup / restore / delete のいずれか。
    省略時はヘルプを表示して終了する。

.PARAMETER Mode
    対象 DB のモード。dev (.env.dev 読み込み) または prod (.env のみ)。既定: dev

.PARAMETER Output
    backup サブコマンド用。出力ディレクトリ。空なら data/backups/。

.PARAMETER NoEmbeddings
    backup サブコマンド用。embeddings / raw_events_vec を除外して軽量化。
    リストア後は scripts/reindex.py --force で再生成可能。

.PARAMETER From
    restore サブコマンド用。バックアップファイルパス（必須）。
    リポルートからの相対パス、または絶対パスのいずれも可。
    宛先そのもの、DB でないファイル、壊れたファイル、raw_events のない DB なら、宛先に触らず exit 1 で止まる。

.PARAMETER NoSafetyBackup
    restore サブコマンド用。上書き前の自動退避をスキップ（危険、推奨しない）。

.PARAMETER HardDelete
    delete サブコマンド用。真の DELETE 文を発行（append-only 違反、明示 opt-in）。

.PARAMETER Before
    delete -HardDelete 用。ts < この値の event のみ削除（ISO 8601、例: 2026-04-01）。

.PARAMETER StreamId
    delete -HardDelete 用。指定 stream_id の event のみ削除。

.PARAMETER Type
    delete -HardDelete 用。指定 event type の event のみ削除（例: tts.done）。

.PARAMETER DryRun
    delete -HardDelete 用。対象件数とサンプル 5 件だけ表示して実行しない。

.PARAMETER Yes
    確認プロンプトをスキップ（自動化用）。-HardDelete の全削除時のみ強い確認を別途要求。

.PARAMETER Help
    サマリヘルプを表示して終了する。サブコマンド指定後でも有効。

.PARAMETER Detailed
    Get-Help -Full の出力（全パラメータ・全例）を表示して終了する。

.EXAMPLE
    .\scripts\c2-db.ps1 backup
    開発 DB (c2-dev.db) のスナップショットを data/backups/ に取得する（既定モード dev）。

.EXAMPLE
    .\scripts\c2-db.ps1 backup prod
    本番 DB (c2.db) のスナップショットを取得する。

.EXAMPLE
    .\scripts\c2-db.ps1 backup prod -NoEmbeddings
    embeddings を除外した軽量バックアップを取得（reindex で再生成前提）。

.EXAMPLE
    .\scripts\c2-db.ps1 restore dev -From data/backups/c2-dev_20260506_143000.db
    開発 DB を指定バックアップから復元する。要 C2 停止。

.EXAMPLE
    .\scripts\c2-db.ps1 delete dev
    開発 DB をアーカイブして再初期化する（append-only 思想に忠実なデフォルト）。

.EXAMPLE
    .\scripts\c2-db.ps1 delete dev -HardDelete -Before 2026-04-01 -DryRun
    2026-04-01 より古い event を削除対象として件数とサンプルだけ表示する。

.EXAMPLE
    .\scripts\c2-db.ps1 delete dev -HardDelete -StreamId session-x -Yes
    指定 stream_id の event を確認なしで削除する（自動化用、append-only 違反注意）。

.NOTES
    【append-only 思想と削除コマンド】
      raw_events は append-only として設計されており、レコード削除はその不変条件
      に違反する。本スクリプトは default で「アーカイブ + 再初期化」を選択し、
      元 DB を data/backups/ に保管する。-HardDelete は明示 opt-in が必要。

    【サービス起動中の制約】
      restore / delete は C2 サービスが停止していることを要求する（ポート listening
      でチェック）。先に aibyss-workspace/scripts/aibyss.ps1 stop で停止すること。
      backup は sqlite3.backup() のオンライン API なので起動中でも安全。

    【env ファイルと宛先の確認】
      restore / delete は対象モードの env ファイル（dev: .env.dev、prod: .env）が
      なければ exit 1 で止まる。ないまま進むと C2_DB_PATH が本番 DB を指したままに
      なるため。backup は読むだけなので警告のみで進む。
      dev モードの restore / delete は、次のどれかでも exit 1 で止まり、エラーに実際の
      宛先を出す。本番を触るときは prod モード（--env .env）を指定する。
        - .env.dev の C2_DB_PATH が空か無い（空ファイル、キーなし、コメントアウト、1 行目の BOM）
        - 読み込んだ後の宛先がその値と違う（PYTHON_DOTENV_DISABLED など）
        - .env の値か既定の ./data/c2.db と同じパスを指す（.env の写しなど）
      prod モードは backup も含めて、宛先とポートが .env のとおり（行がなければ既定の
      ./data/c2.db と 8100）でなければ exit 1 で止まり、何も触らない。run_dev.ps1 を流した
      シェルには C2_DB_PATH と C2_API_PORT が残り、.env より勝つため。案内のとおり
      Remove-Item Env:C2_DB_PATH, Env:C2_API_PORT で外してから流し直す。

    【バックアップ方式】
      Python sqlite3.backup() API による一貫スナップショット。WAL モード移行時
      にも安全に動く設計。出力先は data/backups/ で gitignore 済み。

.LINK
    reindex.py
.LINK
    run_dev.ps1
.LINK
    run_prod.ps1
#>

param(
    [Parameter(Position = 0)]
    [ValidateSet("backup", "restore", "delete")]
    [string]$Command = "",

    [Parameter(Position = 1)]
    [ValidateSet("dev", "prod")]
    [string]$Mode = "dev",

    # backup
    [string]$Output = "",
    [switch]$NoEmbeddings,

    # restore
    [string]$From = "",
    [switch]$NoSafetyBackup,

    # delete
    [switch]$HardDelete,
    [string]$Before = "",
    [string]$StreamId = "",
    [string]$Type = "",
    [switch]$DryRun,

    # 共通
    [switch]$Yes,

    # ヘルプ
    [switch]$Help,
    [switch]$Detailed
)

$ErrorActionPreference = "Stop"
$ScriptDir = $PSScriptRoot
$RepoRoot = Split-Path -Parent $ScriptDir

# ──────────────────────────────────────────────────────────────
# Show-C2DbHelp: 引数無し / -Help 指定時の色付き要約ヘルプ
# ──────────────────────────────────────────────────────────────
function Show-C2DbHelp {
    <#
    .SYNOPSIS
        c2-db.ps1 のサブコマンド一覧を色付きで整形表示する。
    .DESCRIPTION
        引数無し実行 / -Help 指定時に呼ばれる。-Detailed なら Get-Help -Full に降りる。
        メンテ注記: ファイル先頭のコメントベースヘルプの .EXAMPLE ブロックを
        更新する時は、本関数の「例:」セクションも揃えること。
    #>
    Write-Host ""
    Write-Host "════════════════════════════════════════════════════════════" -ForegroundColor Cyan
    Write-Host " A.I.byss Coral Chronicle — DB メンテナンス" -ForegroundColor Cyan
    Write-Host "════════════════════════════════════════════════════════════" -ForegroundColor Cyan
    Write-Host ""
    Write-Host "使い方:" -ForegroundColor Yellow
    Write-Host "  .\scripts\c2-db.ps1 <command> [<mode>] [options]"
    Write-Host ""
    Write-Host "コマンド:" -ForegroundColor Yellow
    Write-Host "  backup   " -ForegroundColor Green -NoNewline
    Write-Host ": 海図を写し取る（DB の一貫スナップショットを取得）"
    Write-Host "  restore  " -ForegroundColor Green -NoNewline
    Write-Host ": 失われた海図を取り戻す（バックアップから復元、要 C2 停止）"
    Write-Host "  delete   " -ForegroundColor Green -NoNewline
    Write-Host ": 古い航海日誌を仕舞う（DB をアーカイブして再初期化／条件付き DELETE）"
    Write-Host ""
    Write-Host "モード:" -ForegroundColor Yellow
    Write-Host "  dev    : 開発 DB（data/c2-dev.db、port 8101）— .env + .env.dev を読む"
    Write-Host "  prod   : 本番 DB（data/c2.db、port 8100）— .env のみ（シェルに残った値が別の宛先を指していれば止まる）"
    Write-Host ""
    Write-Host "例:" -ForegroundColor Yellow
    Write-Host "  .\scripts\c2-db.ps1 backup                          " -NoNewline; Write-Host "# dev DB を data/backups/ に" -ForegroundColor Gray
    Write-Host "  .\scripts\c2-db.ps1 backup prod                     " -NoNewline; Write-Host "# 本番 DB のスナップショット" -ForegroundColor Gray
    Write-Host "  .\scripts\c2-db.ps1 backup prod -NoEmbeddings       " -NoNewline; Write-Host "# 派生データ除外で軽量化" -ForegroundColor Gray
    Write-Host "  .\scripts\c2-db.ps1 restore dev -From <backup.db>   " -NoNewline; Write-Host "# 復元（要 C2 停止）" -ForegroundColor Gray
    Write-Host "  .\scripts\c2-db.ps1 delete dev                      " -NoNewline; Write-Host "# アーカイブ + 再初期化（推奨）" -ForegroundColor Gray
    Write-Host "  .\scripts\c2-db.ps1 delete dev -HardDelete -DryRun  " -NoNewline; Write-Host "# 真の DELETE のリハーサル" -ForegroundColor Gray
    Write-Host "  .\scripts\c2-db.ps1 delete dev -HardDelete -Before 2026-04-01" -NoNewline; Write-Host "" -ForegroundColor Gray
    Write-Host "  .\scripts\c2-db.ps1 delete dev -HardDelete -StreamId session-x -Yes" -NoNewline; Write-Host "" -ForegroundColor Gray
    Write-Host ""
    Write-Host "詳細:" -ForegroundColor Yellow
    Write-Host "  .\scripts\c2-db.ps1 -Detailed   " -NoNewline; Write-Host "# Get-Help -Full（全オプション・全例）" -ForegroundColor Gray
    Write-Host ""
    Write-Host "── append-only な正史を尊重するため、delete は default で archive モード ──" -ForegroundColor Gray
    Write-Host "── -HardDelete は明示 opt-in（確認プロンプト必須、-DryRun は任意。全削除は -Yes でも DELETE ALL の入力を求める） ──" -ForegroundColor Gray
    Write-Host ""
}

# ──────────────────────────────────────────────────────────────
# 引数無し / -Help / -Detailed 指定時はヘルプを表示して終了
# WHY: $Command が "" のままだと switch では何も実行されないが、
#      明示的に分岐して -Detailed フラグも処理することで意図を明確化する。
# ──────────────────────────────────────────────────────────────
if ([string]::IsNullOrEmpty($Command) -or $Help -or $Detailed) {
    if ($Detailed) {
        Get-Help $PSCommandPath -Full | Out-Host
    } else {
        Show-C2DbHelp
    }
    return
}

# ── env ファイルの選択（Python CLI に渡す） ──
# Mode と env file の対応:
#   dev  → .env.dev（c2_db.py 側で .env を base に上書き読み込み）
#   prod → .env（基本のみ）
$EnvFile = if ($Mode -eq "dev") { ".env.dev" } else { ".env" }

# ── Python CLI への引数組み立て ──
# uv run python -m scripts.c2_db --env <envfile> <command> [options]
$pyArgs = @("python", "-m", "scripts.c2_db", "--env", $EnvFile, $Command)

switch ($Command) {
    "backup" {
        if ($Output) { $pyArgs += @("--output", $Output) }
        if ($NoEmbeddings) { $pyArgs += "--no-embeddings" }
    }
    "restore" {
        if (-not $From) {
            Write-Error "restore には -From <backup file> が必須です。"
            exit 1
        }
        $pyArgs += @("--from", $From)
        if ($NoSafetyBackup) { $pyArgs += "--no-safety-backup" }
        if ($Yes) { $pyArgs += "--yes" }
    }
    "delete" {
        if ($HardDelete) { $pyArgs += "--hard-delete" }
        if ($Before) { $pyArgs += @("--before", $Before) }
        if ($StreamId) { $pyArgs += @("--stream-id", $StreamId) }
        if ($Type) { $pyArgs += @("--type", $Type) }
        if ($DryRun) { $pyArgs += "--dry-run" }
        if ($Yes) { $pyArgs += "--yes" }
    }
}

# ── リポルートに移動して uv 経由で実行 ──
# WHY: uv run は CWD を pyproject.toml のあるディレクトリ基準で解決するため、
#      明示的に Push-Location する。終了時 (try/finally) で必ず Pop-Location。
#      -LiteralPath は [ ] を含むパスをワイルドカードとして読ませないため。
Push-Location -LiteralPath $RepoRoot
try {
    Write-Host "[c2-db] uv run $($pyArgs -join ' ')" -ForegroundColor Cyan
    & uv run @pyArgs
    $exitCode = $LASTEXITCODE
}
finally {
    Pop-Location
}

exit $exitCode
