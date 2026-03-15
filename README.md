# aibyss-coral-chronicle (C2)

A.I.byss Suite の「歴史書」。Event Bus から購読したイベントを append-only RAW store に保存し、タイムライン取得・意味検索・分析の基盤を提供する。

> **Walking Skeleton 実装状況**:
> Step 3 完了 -- Redis Streams Consumer 追加済み。
> `REDIS_URL` を設定して起動すると Bus から自動購読して SQLite に永続化する。
> `POST /events` はデバッグ / リプレイ用として引き続き利用可能。

---

## セットアップ

### 前提

- Python 3.11 以上
- [uv](https://github.com/astral-sh/uv) がインストール済み
- `aibyss-workspace` が兄弟ディレクトリに clone 済み（スキーマ自動探索に使用）

```
repos/
  aibyss-workspace/          <- specs/event-envelope-0.1.schema.json を含む
  aibyss-coral-chronicle/    <- このリポジトリ
```

### インストール

```bash
cd aibyss-coral-chronicle

# 依存ライブラリをインストール（.venv を自動作成）
uv sync

# 開発用ツール（pytest 等）を含めてインストール
uv sync --extra dev
```

### 環境変数

```bash
cp .env.example .env
# 必要に応じて .env を編集する（既定値のまま動作する）
```

主要変数:

| 変数 | 既定値 | 説明 |
|------|--------|------|
| `C2_DB_PATH` | `./data/c2.db` | SQLite ファイルのパス |
| `C2_API_PORT` | `8100` | REST API リッスンポート |
| `AIBYSS_SCHEMA_PATH` | *(自動探索)* | スキーマファイルの絶対パス（省略で兄弟 workspace を探索） |
| `REDIS_URL` | `redis://localhost:6379` | Redis 接続 URL（空文字にすると Consumer 無効化） |
| `REDIS_STREAM_KEY` | `aibyss:events` | 購読する Redis Stream キー |
| `REDIS_CONSUMER_GROUP` | `cg-c2` | Consumer Group 名 |
| `REDIS_CONSUMER_NAME` | `c2-<hostname>-<pid>` | Consumer 名（省略時は自動生成） |

---

## 起動

### Step 2 モード（Redis なし・直接 POST のみ）

```bash
uv run uvicorn coral_chronicle.main:app --host 0.0.0.0 --port 8100
```

### Step 3 モード（Redis Streams Consumer 有効）

1. aibyss-workspace で Redis を起動する（初回のみ）

```bash
cd ../aibyss-workspace
docker compose up -d
docker compose exec redis redis-cli ping
# -> PONG
```

2. `.env` を編集して `REDIS_URL` を設定する（`.env.example` からコピー済みの場合は既定値でOK）

3. C2 を起動する

```bash
cd ../aibyss-coral-chronicle
uv run uvicorn coral_chronicle.main:app --host 0.0.0.0 --port 8100
```

起動直後のログに以下が出れば Consumer 準備完了:

```
INFO     coral_chronicle.bus:bus.py:... Consumer Group 'cg-c2' を確認/作成しました
```

起動後 `http://localhost:8100/docs` で Swagger UI にアクセスできる。

---

## Redis Streams スモークテスト（Step 3）

別ターミナルで Redis に直接イベントを投入し、C2 が自動的に受信して SQLite に永続化することを確認する。

```bash
# Windows PowerShell の場合はシングルクォートのエスケープが不要なコマンドプロンプトを使う
cd ../aibyss-workspace
docker compose exec redis redis-cli XADD aibyss:events "*" event "{\"ver\":\"0.1\",\"event_id\":\"11111111-2222-4333-8444-555555555555\",\"ts\":\"2026-03-08T10:00:00.000Z\",\"stream_id\":\"stream-smoke-001\",\"session_id\":\"sess-001\",\"trace_id\":\"4bf92f3577b34da6a3ce929d0e0e4736\",\"type\":\"utterance.final\",\"source\":\"lab-lounge\",\"payload\":{\"text\":\"smoke-test\"}}"
```

C2 のログに `appended stream_idx=0` が出ることを確認してから、タイムラインを取得する:

```bash
curl -s "http://localhost:8100/timeline?stream_id=stream-smoke-001" | python -m json.tool
# -> {"events": [{"type": "utterance.final", "stream_idx": 0, ...}], "total": 1}
```

---

## API 確認コマンド（curl 例）

### イベントを1件 append する

```bash
curl -s -X POST http://localhost:8100/events \
  -H "Content-Type: application/json" \
  -d '{
    "ver": "0.1",
    "event_id": "a1b2c3d4-0001-4000-8000-aabbccddeeff",
    "ts": "2026-03-08T10:00:00.000Z",
    "stream_id": "stream-test-001",
    "session_id": "sess-test-001",
    "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
    "type": "utterance.final",
    "source": "lab-lounge",
    "payload": {"text": "今日の天気を教えて", "confidence": 0.97, "lang": "ja-JP", "duration_ms": 1400}
  }' | python -m json.tool
# -> {"inserted": true, "event_id": "...", "stream_id": "...", "stream_idx": 0}
```

### 重複 event_id を送って 409 を確認する

```bash
# 同じリクエストをもう1度送る -> 409
curl -s -o /dev/null -w "%{http_code}" -X POST http://localhost:8100/events \
  -H "Content-Type: application/json" \
  -d '{"ver":"0.1","event_id":"a1b2c3d4-0001-4000-8000-aabbccddeeff","ts":"2026-03-08T10:00:00.000Z","stream_id":"stream-test-001","session_id":"sess-test-001","trace_id":"4bf92f3577b34da6a3ce929d0e0e4736","type":"utterance.final","source":"lab-lounge","payload":{}}'
```

### タイムライン取得

```bash
curl -s "http://localhost:8100/timeline?stream_id=stream-test-001" | python -m json.tool
# -> {"events": [...], "total": 1}
```

### type でフィルタしてタイムライン取得

```bash
curl -s "http://localhost:8100/timeline?stream_id=stream-test-001&types=utterance.final,llm.final" \
  | python -m json.tool
```

---

## テスト

```bash
uv run pytest -v
```

---

## ディレクトリ構成

```
aibyss-coral-chronicle/
  .env.example
  .gitignore
  pyproject.toml
  data/
    .gitkeep               # c2.db はここに生成（.gitignore 対象）
  src/
    coral_chronicle/
      __init__.py
      db.py                # SQLite 操作・append_event・init_db・get_timeline
      api.py               # FastAPI ルーター（POST /events, GET /timeline）
      bus.py               # Redis Streams Consumer（consume_loop・_process_message）
      main.py              # エントリポイント（lifespan 管理）
  tests/
    conftest.py
    test_db.py
    test_api.py
    test_bus.py
```

---

## Step 4 に入る前の前提条件

- [ ] `uv run pytest -v` が全 PASS する
- [ ] `docker compose up -d` で Redis が起動している
- [ ] C2 起動後に Redis `XADD` したイベントが `GET /timeline` で取得できる
- [ ] Consumer ログに `appended stream_idx=0` が出る

---

## real E2E での 4 イベント確認（Phase 1〜5 完了後）

Walking Skeleton (Step 6) ではダミーモードで 3 イベントを確認した。  
Phase 1〜5 (real STT/LLM/TTS) + V2 が起動済みの状態では **4 イベント**が C2 に保存される。

| stream_idx | type | source |
|-----------|------|--------|
| 0 | `utterance.final` | `lab-lounge` |
| 1 | `llm.final` | `lab-lounge` |
| 2 | `tts.done` | `lab-lounge` |
| 3 | `hud.caption` | `nautilus-v2` |

### 確認コマンド（PowerShell）

```powershell
$SID = "<L2 エミッタが表示した stream_id>"

# 4 イベント全件確認
Invoke-RestMethod "http://localhost:8100/timeline?stream_id=$SID" | ConvertTo-Json -Depth 5

# 件数だけ確認
(Invoke-RestMethod "http://localhost:8100/timeline?stream_id=$SID").total   # -> 4

# タイプ一覧を表示
(Invoke-RestMethod "http://localhost:8100/timeline?stream_id=$SID").events |
  Select-Object stream_idx, type, source | Format-Table
```

### 重複 event_id の確認（再起動後の保持含む）

```powershell
# 同じ event_id を 2 回送って 409 を確認
$body = '{"ver":"0.1","event_id":"fffffff0-0000-4000-8000-000000000001","ts":"2026-01-01T00:00:00.000Z","stream_id":"dup-test","session_id":"s1","trace_id":"00000000000000000000000000000001","type":"utterance.final","source":"lab-lounge","payload":{"text":"dup"}}'
Invoke-RestMethod -Method Post -Uri "http://localhost:8100/events" -ContentType "application/json" -Body $body
# -> {"inserted": true, "event_id": "...", "stream_idx": 0}   (201)

Invoke-RestMethod -Method Post -Uri "http://localhost:8100/events" -ContentType "application/json" -Body $body
# -> 409 エラー

# C2 再起動後もデータが残ることを確認（Ctrl+C → 再起動後に再実行）
Invoke-RestMethod "http://localhost:8100/timeline?stream_id=dup-test" |
  Select-Object -ExpandProperty total   # -> 1
```

> 詳細な real E2E 手順は [`aibyss-workspace/docs/plan/real-e2e.md`](../aibyss-workspace/docs/plan/real-e2e.md) を参照。

---

## Step 6 スモークテスト確認コマンド（Windows PowerShell）

> **前提**: Redis・C2・V2 が起動済みで、L2 エミッタを 1 パス実行済みであること。

```powershell
# L2 エミッタ出力の stream_id を代入
$sid = "ここに stream_id を貼り付け"

# A/B/C/D: タイムライン 4 件確認
Invoke-RestMethod "http://localhost:8100/timeline?stream_id=$sid" | ConvertTo-Json -Depth 5
```

期待レスポンス:
```json
{
  "events": [
    { "type": "utterance.final", "stream_idx": 0, "source": "lab-lounge", "ver": "0.1" },
    { "type": "llm.final",       "stream_idx": 1, "source": "lab-lounge", "ver": "0.1" },
    { "type": "tts.done",        "stream_idx": 2, "source": "lab-lounge", "ver": "0.1" },
    { "type": "hud.caption",     "stream_idx": 3, "source": "nautilus-v2","ver": "0.1" }
  ],
  "total": 4
}
```

```powershell
# F: 重複排除（1回目 201 / 2回目 409 を確認）
$body = '{
  "ver":"0.1","event_id":"fffffff0-0000-4000-8000-000000000001",
  "ts":"2026-01-01T00:00:00.000Z","stream_id":"dup-test",
  "session_id":"s1","trace_id":"00000000000000000000000000000001",
  "type":"utterance.final","source":"lab-lounge","payload":{"text":"dup"}
}'
# 1 回目: inserted = True
Invoke-RestMethod -Method Post -Uri "http://localhost:8100/events" `
  -ContentType "application/json" -Body $body
# 2 回目: 409 エラーが出れば重複排除 OK
Invoke-RestMethod -Method Post -Uri "http://localhost:8100/events" `
  -ContentType "application/json" -Body $body
```

```powershell
# G: 再起動耐性 (C2 を Ctrl+C → 再起動 → timeline が残ることを確認)
# C2 再起動後に再度タイムラインを取得して 4 件あれば OK
Invoke-RestMethod "http://localhost:8100/timeline?stream_id=$sid" | ConvertTo-Json -Depth 5
```

**C2 の成功ログ**: `appended event_id=<uuid> stream_idx=<n>` が 4 行出ること。

---

## 設計概要（詳細は設計ドキュメント参照）

| ドキュメント | 場所 |
|------------|------|
| システム全体設計 | `../aibyss-workspace/docs/design/system.md` |
| C2 詳細設計 | `../aibyss-workspace/docs/design/coral-chronicle.md` |
| Walking Skeleton 計画 | `../aibyss-workspace/docs/plan/walking-skeleton.md` |
| Event Envelope スキーマ | `../aibyss-workspace/specs/event-envelope-0.1.schema.json` |

**設計契約上の重要事項**:
- `POST /events` は補助入口（デバッグ/リプレイ用）。通常の永続化は Event Bus 経由（Step 3）。
- タイムラインのソートは `stream_idx`（`seq` は使わない）。
- `stream_idx` は C2 の専権フィールド。L2/V2 は Event Envelope に含めない。