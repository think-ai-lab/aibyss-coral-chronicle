#Requires -Version 7.5
# ──────────────────────────────────────────────────────────────
# Coral Chronicle — prod プロファイル起動スクリプト
# ──────────────────────────────────────────────────────────────
# 本番 C2 (port 8100, c2.db, aibyss:events ストリーム) を起動する。
#
# 【env の優先度】
#   .env > プロセス環境変数
#   (-Override で読むので、シェルで立てた値はファイルの値に負ける)
#
# 【起動を止める条件】
#   REDIS_STREAM_KEY が aibyss:events-dev か、設定されているのに空。未設定は既定の本番へ向くので通す。
#
# 前提:
#   - PowerShell 7.5 以上 (pwsh)。REDIS_STREAM_KEY= の検査には空の値の環境変数が要る (7.4 以前は空の値を入れると
#     環境変数ごと消える) ので、古い版は先頭の #Requires で原因を伝えて止める
#   - Redis が起動中 (docker compose up -d redis)
#   - .env が存在する (cp .env.example .env)
#
# 使い方: PowerShell から実行
#   .\scripts\run_prod.ps1
# ──────────────────────────────────────────────────────────────

$ErrorActionPreference = "Stop"

# ── dotenv パーサー (python-dotenv 準拠) ──
# 対応書式: KEY=value / KEY="value" / KEY='value' / export KEY=value /
#           KEY=value # comment / KEY="value # keep"
function Import-DotEnvFile {
    param(
        [string]$Path,
        [switch]$Override
    )
    if (-not (Test-Path -LiteralPath $Path)) { return }
    foreach ($rawLine in Get-Content -LiteralPath $Path) {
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

# WHY: -LiteralPath を付ける。付けないと [ ] を含むパスをワイルドカードとして読み、そこへ clone した C2 が起動しない。
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $RepoRoot

$EnvFile = Join-Path $RepoRoot ".env"
if (-not (Test-Path -LiteralPath $EnvFile)) {
    Write-Error ".env が見つかりません。先に 'cp .env.example .env' を実行してください。"
    exit 1
}

Write-Host "[coral-chronicle/prod] 環境変数を .env から読み込み中..." -ForegroundColor Cyan
Import-DotEnvFile -Path $EnvFile -Override

Write-Host "[coral-chronicle/prod] 起動設定:" -ForegroundColor Cyan
Write-Host "  C2_DB_PATH            = $env:C2_DB_PATH"
Write-Host "  C2_API_PORT           = $env:C2_API_PORT"
Write-Host "  REDIS_STREAM_KEY      = $env:REDIS_STREAM_KEY"
Write-Host "  REDIS_CONSUMER_GROUP  = $env:REDIS_CONSUMER_GROUP"

# ── 分離違反の安全チェック ──
# WHY: 正史へ書くのは C2 だけ。dev のストリームを読むと、グループは id=0 で作るので、起動しただけで dev の過去の発話が
#      まとめて本番 DB へ入り、追記のみの正史からは戻しにくい。V2 と L2 の run_prod も同じ値を止めている。
if ($env:REDIS_STREAM_KEY -eq "aibyss:events-dev") {
    Write-Warning "REDIS_STREAM_KEY が dev ストリーム 'aibyss:events-dev' を指しています。prod モードでは 'aibyss:events' が期待値です。.env を直すか、.env に行がなければシェルに残った値を外してください (Remove-Item Env:REDIS_STREAM_KEY)。"
    exit 1
}
# WHY: 未設定は既定の aibyss:events へ向くので、prod では正しい。空の値は既定へ戻らず空の名前のストリームを読むので、
#      発話が 1 件も届かないまま 200 を返し続ける。
if ($null -ne $env:REDIS_STREAM_KEY -and [string]::IsNullOrWhiteSpace($env:REDIS_STREAM_KEY)) {
    Write-Warning "REDIS_STREAM_KEY が空です。発話が届きません。行を消すか 'aibyss:events' を指定してください。"
    exit 1
}

$Port = if ($env:C2_API_PORT) { $env:C2_API_PORT } else { "8100" }

Write-Host "[coral-chronicle/prod] uvicorn を起動します (port=$Port)..." -ForegroundColor Green
# WHY: API は認証なしなので LAN へ出さない。呼び出し元は同じ機械の L2 だけ。
# WHY: --frozen で起動のたびに依存を解決し直さず、uv.lock を書き換えない。
#      ただし venv が lock とずれていれば、起動の時点で lock のとおりに同期する (依存が入れ替わることはある)。
uv run --frozen uvicorn coral_chronicle.main:app --host 127.0.0.1 --port $Port
