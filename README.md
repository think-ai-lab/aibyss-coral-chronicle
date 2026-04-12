# aibyss-coral-chronicle (C2)

A.I.byss Suite の「歴史書」。Event Bus から購読したイベントを append-only RAW store に保存し、タイムライン取得・意味検索 (semantic search)・会話メモリ (RAG) の基盤を提供する。

> **実装状況** (2026-04-12):
> - Walking Skeleton (Step 2-3) 完了
> - Sprint Axis B Block 4-5: `/retrieve` (LIKE 検索) + `/retrieve/recent` (時系列リコール) 実装済み
> - Sprint Axis C: sqlite-vec + voyage-4-large による意味検索 (v0.2) 実装済み
> - Follow-up 1-7: モデル切替 .env 対応、TD-5〜8 修正、ログ改善 完了
> - テスト: **121 passed**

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
# Voyage AI の意味検索を有効にするには VOYAGE_API_KEY を設定する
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
| `VOYAGE_API_KEY` | *(空)* | Voyage AI API キー (意味検索に必須、未設定時は LIKE fallback) |
| `C2_EMBEDDING_MODEL` | `voyage-4-large` | 使用する Voyage モデル名 |
| `C2_EMBEDDING_DIM` | *(自動)* | 次元の明示上書き (省略時はモデルから自動解決) |
| `C2_EMBED_ENABLED` | `true` | Embedding Deriver を起動するか |

> 全変数の詳細は `.env.example` を参照。

---

## 起動

### 本番プロファイル (port 8100, c2.db)

```powershell
.\scripts\run_prod.ps1
```

### 開発プロファイル (port 8101, c2-dev.db, aibyss:events-dev)

```powershell
.\scripts\run_dev.ps1
```

> 本番と開発は並行起動可能。`.env` (base) + `.env.dev` (overlay) の 2 層構成。

### 手動起動 (uvicorn 直接)

```bash
uv run uvicorn coral_chronicle.main:app --host 0.0.0.0 --port 8100
```

起動直後のログ:
```
INFO  coral_chronicle.db: Embedding 設定: model=voyage-4-large dim=1024
INFO  coral_chronicle.main: Bus consumer タスク起動
INFO  coral_chronicle.main: Embedding Deriver タスク起動
```

---

## REST API

### エンドポイント一覧

| メソッド | パス | 説明 |
|---------|------|------|
| `POST /events` | Event Envelope を 1 件 append (補助入口) |
| `GET /timeline` | stream_idx ASC でイベント一覧を返す |
| `GET /retrieve` | RAG 用の意味検索 (v0.2: sqlite-vec + voyage、fallback: LIKE) |
| `GET /retrieve/recent` | 会話履歴の時系列取得 (直近 N 件) |

### GET /retrieve (意味検索)

```
GET /retrieve?q=東京の天気&k=5&stream_id=xxx&exclude_event_ids=uuid1,uuid2

Response 200:
{
  "results": [
    {"event_id": "...", "type": "utterance.final", "ts": "...", "stream_id": "...", "score": 0.87, "excerpt": "..."},
    ...
  ],
  "timed_out": false,
  "elapsed_ms": 350,
  "search_mode": "semantic"    // "semantic" | "like" (fallback)
}
```

- **Voyage API 不通時**: 自動的に LIKE 検索へ fallback (`search_mode: "like"`)
- **検索対象**: `utterance.final` + `llm.final` のみ
- **excerpt**: llm.final の JSON payload は `response` フィールドを自動抽出 (`extract_response_text`)

### GET /retrieve/recent (時系列)

```
GET /retrieve/recent?k=10&stream_id=xxx

Response 200:
{
  "results": [...],
  "search_mode": "recent"
}
```

- `stream_id` 指定時: そのストリーム内の直近 N 件
- `stream_id` 未指定時: 全ストリーム横断 (セッションまたぎメモリ)

---

## 既存データのバックフィル (reindex.py)

Voyage AI で既存 raw_events の embedding を生成する CLI:

```powershell
# 未処理のみ (default)
uv run python -m scripts.reindex

# dev プロファイル
uv run python -m scripts.reindex --env .env.dev

# 全件再生成 (--force)
uv run python -m scripts.reindex --force

# 特定日以降のみ
uv run python -m scripts.reindex --since 2026-04-01
```

### Embedding モデル変更

`.env` で `C2_EMBEDDING_MODEL` を書き換えて C2 を再起動するだけ:

```bash
# 1. .env 編集 (例: voyage-4-large → voyage-3-lite)
C2_EMBEDDING_MODEL=voyage-3-lite

# 2. C2 再起動 → raw_events_vec が自動リビルド

# 3. 既存データを新モデルで再生成
uv run python -m scripts.reindex
```

---

## テスト

```bash
uv run pytest -v
# 121 passed (2026-04-12 時点)
```

テスト内訳:

| ファイル | テスト数 | 内容 |
|---------|-------:|------|
| test_api.py | 30 | HTTP エンドポイント (POST/GET + semantic/LIKE fallback) |
| test_bus.py | 11 | Redis Consumer + embedding enqueue hook |
| test_db.py | 29 | SQLite 操作 + embeddings + semantic 検索 + dim 動的解決 |
| test_embedder.py | 16 | Deriver queue + batch 処理 + JSON 抽出 |
| test_embedder_client.py | 16 | Voyage API httpx ラッパー |
| test_log_setup.py | 13 | ログ設定 |
| test_reindex.py | 6 | reindex CLI (skip/force/since/JSON 抽出) |

---

## ディレクトリ構成

```
aibyss-coral-chronicle/
  .env.example / .env.dev.example
  pyproject.toml
  scripts/
    run_prod.ps1             # 本番起動スクリプト
    run_dev.ps1              # 開発起動スクリプト
    reindex.py               # Embedding バックフィル CLI
  data/
    .gitkeep                 # c2.db / c2-dev.db はここに生成 (.gitignore)
  logs/
    .gitkeep                 # ログファイル (.gitignore)
  src/
    coral_chronicle/
      __init__.py
      db.py                  # SQLite 操作・append_event・search (LIKE/semantic)・embedding
      api.py                 # FastAPI ルーター (events/timeline/retrieve/retrieve/recent)
      bus.py                 # Redis Streams Consumer + embedding enqueue hook
      main.py                # エントリポイント (lifespan: consumer + deriver 管理)
      embedder.py            # Embedding Deriver (asyncio.Queue + background task)
      embedder_client.py     # Voyage AI httpx async ラッパー
      log_setup.py           # ログ設定
  tests/
    conftest.py
    test_db.py / test_api.py / test_bus.py
    test_embedder.py / test_embedder_client.py
    test_reindex.py / test_log_setup.py
```

---

## アーキテクチャ

```
L2 / V2 ──(Redis Streams)──► bus.py (Consumer)
                                  │
                                  ├─► append_event() → raw_events (SQLite)
                                  │
                                  └─► enqueue_for_embedding() → asyncio.Queue
                                                                    │
                                                                    ▼
                                                          embedder.py (Deriver)
                                                                    │
                                                          ├─► Voyage API (httpx)
                                                          │
                                                          └─► embeddings + raw_events_vec

L2 ──(HTTP GET)──► api.py
                      │
                      ├─► /retrieve      → embed query → sqlite-vec K-NN → (fallback: LIKE)
                      ├─► /retrieve/recent → raw_events ORDER BY ts DESC
                      └─► /timeline       → raw_events ORDER BY stream_idx ASC
```

### 2 層データモデル

| Layer | テーブル | 可変性 |
|-------|---------|--------|
| **Layer 1 (正史)** | `raw_events` | append-only / 不変 |
| **Layer 2 (派生)** | `embeddings` / `raw_events_vec` | 再生成可能 (`reindex.py`) |

`raw_events` は唯一の真実源。embedding は常に `reindex.py --force` で再生成できる。

---

## 設計ドキュメント

| ドキュメント | 場所 |
|------------|------|
| システム全体設計 | `../aibyss-workspace/docs/design/system.md` |
| C2 詳細設計 | `../aibyss-workspace/docs/design/coral-chronicle.md` |
| L2 retriever 設計 | `../aibyss-workspace/docs/design/lab-lounge-retriever.md` |
| Event Envelope スキーマ | `../aibyss-workspace/specs/event-envelope-0.1.schema.json` |

**設計契約上の重要事項**:
- `POST /events` は補助入口（デバッグ/リプレイ用）。通常の永続化は Event Bus 経由。
- タイムラインのソートは `stream_idx`（`seq` は使わない）。
- `stream_idx` は C2 の専権フィールド。L2/V2 は Event Envelope に含めない。
- L2 側は C2 の内部実装を知らない純粋な HTTP クライアント。C2 が LIKE → sqlite-vec → 将来の pgvector に切り替えても L2 は無変更。
