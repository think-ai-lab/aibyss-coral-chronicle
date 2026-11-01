# ──────────────────────────────────────────────────────────────
# Coral Chronicle — dev プロファイル起動スクリプト
# ──────────────────────────────────────────────────────────────
# 本番 C2 (port 8100, c2.db) と並行稼働する開発 C2 (port 8101,
# c2-dev.db, aibyss:events-dev ストリーム) を起動する。
#
# 【env 読み込み順 (後勝ち)】
#   1. .env       (本番と共通の設定を継承)
#   2. .env.dev   (dev プロファイル固有の上書き)
#   → .env.dev > .env > プロセス環境変数 の優先度
#     (どちらも -Override で読むので、シェルで立てた値はファイルの値に負ける)
#
# 前提:
#   - Redis が起動中 (docker compose up -d redis)
#   - .env.dev が存在する (cp .env.dev.example .env.dev)
#   - .env は任意 (あれば base として読み込まれる)
#
# 使い方: PowerShell から実行
#   .\scripts\run_dev.ps1
#
# 本番と同時実行するシナリオ:
#   Terminal A:  .\scripts\run_prod.ps1   (port 8100, c2.db, aibyss:events)
#   Terminal B:  .\scripts\run_dev.ps1    (port 8101, c2-dev.db, aibyss:events-dev)
# ──────────────────────────────────────────────────────────────

$ErrorActionPreference = "Stop"

# ── dotenv パーサー (python-dotenv 準拠) ──
# 対応書式: KEY=value / KEY="value" / KEY='value' / export KEY=value /
#           KEY=value # comment / KEY="value # keep"
# -Override を指定すると既存のプロセス環境変数を強制上書きする。
function Import-DotEnvFile {
    param(
        [string]$Path,
        [switch]$Override
    )
    if (-not (Test-Path $Path)) { return }
    foreach ($rawLine in Get-Content $Path) {
        $line = $rawLine.Trim()
        if (-not $line -or $line.StartsWith("#")) { continue }
        if ($line.StartsWith("export ")) {
            $line = $line.Substring(7).Trim()
        }
        if (-not $line.Contains("=")) { continue }
        $eqIdx = $line.IndexOf("=")
        $key = $line.Substring(0, $eqIdx).Trim()
        $value = $line.Substring($eqIdx + 1).Trim()

        $isQuoted = $false
        if ($value.Length -ge 2) {
            $first = $value[0]
            if ($first -eq '"' -or $first -eq "'") {
                $closeIdx = $value.IndexOf($first, 1)
                if ($closeIdx -gt 0) {
                    $value = $value.Substring(1, $closeIdx - 1)
                    $isQuoted = $true
                }
            }
        }

        if (-not $isQuoted) {
            $spaceHash = $value.IndexOf(" #")
            $tabHash = $value.IndexOf("`t#")
            $commentIdx = -1
            if ($spaceHash -ge 0 -and $tabHash -ge 0) {
                $commentIdx = [Math]::Min($spaceHash, $tabHash)
            } elseif ($spaceHash -ge 0) {
                $commentIdx = $spaceHash
            } elseif ($tabHash -ge 0) {
                $commentIdx = $tabHash
            }
            if ($commentIdx -ge 0) {
                $value = $value.Substring(0, $commentIdx).TrimEnd()
            }
        }

        if ($Override -or -not [Environment]::GetEnvironmentVariable($key, "Process")) {
            [Environment]::SetEnvironmentVariable($key, $value, "Process")
        }
    }
}

$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

$DevEnvFile = Join-Path $RepoRoot ".env.dev"
if (-not (Test-Path $DevEnvFile)) {
    Write-Error ".env.dev が見つかりません。先に 'cp .env.dev.example .env.dev' を実行してください。"
    exit 1
}

# ── 1. .env を base として読み込み (強制上書き) ──
# セッション横断の env 残留を防ぐため、ファイルを常に source of truth とする。
$BaseEnvFile = Join-Path $RepoRoot ".env"
if (Test-Path $BaseEnvFile) {
    Write-Host "[coral-chronicle/dev] .env を base として読み込み..." -ForegroundColor Gray
    Import-DotEnvFile -Path $BaseEnvFile -Override
} else {
    Write-Host "[coral-chronicle/dev] .env が無いので .env.dev のみで起動" -ForegroundColor Gray
}

# ── 2. .env.dev で上書き (後勝ち) ──
Write-Host "[coral-chronicle/dev] .env.dev で上書き中..." -ForegroundColor Cyan
Import-DotEnvFile -Path $DevEnvFile -Override

# ── 起動設定の表示 ──
Write-Host "[coral-chronicle/dev] 起動設定 (最終値):" -ForegroundColor Cyan
Write-Host "  C2_DB_PATH            = $env:C2_DB_PATH"
Write-Host "  C2_API_PORT           = $env:C2_API_PORT"
Write-Host "  REDIS_STREAM_KEY      = $env:REDIS_STREAM_KEY"
Write-Host "  REDIS_CONSUMER_GROUP  = $env:REDIS_CONSUMER_GROUP"

# ── 分離違反の安全チェック ──
$ViolationFound = $false

if ($env:C2_DB_PATH -eq "./data/c2.db" -or $env:C2_DB_PATH -eq ".\data\c2.db") {
    Write-Warning "C2_DB_PATH が本番 DB (./data/c2.db) を指しています。dev の書き込みが本番 DB に混入します。"
    $ViolationFound = $true
}
if ($env:C2_API_PORT -eq "8100") {
    Write-Warning "C2_API_PORT が本番ポート 8100 を指しています。ポート衝突で起動失敗します。"
    $ViolationFound = $true
}
if ($env:REDIS_STREAM_KEY -eq "aibyss:events") {
    Write-Warning "REDIS_STREAM_KEY が本番ストリーム 'aibyss:events' を指しています。dev 発話が本番 C2 と同じストリームで競合します。"
    $ViolationFound = $true
}
if ($env:REDIS_CONSUMER_GROUP -eq "cg-c2") {
    Write-Warning "REDIS_CONSUMER_GROUP が本番 CG 'cg-c2' を指しています。本番 C2 と発話処理を取り合ってしまいます。"
    $ViolationFound = $true
}

if ($ViolationFound) {
    Write-Error ".env.dev で上記の項目を必ず上書きしてください (.env.dev.example を参照)。"
    exit 1
}

$Port = if ($env:C2_API_PORT) { $env:C2_API_PORT } else { "8101" }

Write-Host "[coral-chronicle/dev] uvicorn を起動します (port=$Port)..." -ForegroundColor Green
# WHY: API は認証なしなので LAN へ出さない。呼び出し元は同じ機械の L2 だけ。
# WHY: --frozen で起動のたびに依存を解決し直さず、uv.lock を書き換えない。
#      ただし venv が lock とずれていれば、起動の時点で lock のとおりに同期する (依存が入れ替わることはある)。
uv run --frozen uvicorn coral_chronicle.main:app --host 127.0.0.1 --port $Port
