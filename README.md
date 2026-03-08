# aibyss-coral-chronicle (C2)

A.I.byss Suite の「歴史書」。Event Bus から購読したイベントを append-only RAW store に保存し、タイムライン取得・意味検索・分析の基盤を提供する。

> **Walking Skeleton 実装状況**:
> Step 2 完了 -- `POST /events` と `GET /timeline` の最小実装。
> Redis Streams consumer は **Step 3 で追加予定**（現在は `POST /events` の直接投入のみ動作）。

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

---

## 起動

```bash
uv run uvicorn coral_chronicle.main:app --host 0.0.0.0 --port 8100
```

起動後 `http://localhost:8100/docs` で Swagger UI にアクセスできる。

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
      main.py              # エントリポイント（lifespan 管理）
  tests/
    conftest.py
    test_db.py
    test_api.py
```

---

## Step 3 に入る前の前提条件

- [ ] `uv run pytest -v` が全テスト PASS する
- [ ] `POST /events` で 201 / 409 が正しく返る
- [ ] `GET /timeline?stream_id=<id>` で `stream_idx ASC` のレスポンスが返る
- [ ] `data/c2.db` が正しく生成される
- [ ] aibyss-workspace の `docker compose up -d` で Redis が起動している（Step 3 で必要）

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