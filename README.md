# aibyss-coral-chronicle (C2)

A.I.byss Suite の **歴史書（正史）**。Event Bus (Redis Streams) から購読したイベントを
append-only RAW store に保存し、タイムライン取得・意味検索 (semantic search)・会話メモリ (RAG)
の基盤を提供する。L2 が発行したすべてのイベントの「唯一の真実源」であり、L2 は C2 の
`/retrieve` を HTTP で叩いて過去の会話を参照する。

> 深海×AI の探求で「潜った記録」を失わないための層。崩れない配信の裏で、改善が回る運用を支える。

> **実装状況** (2026-11-02):
> - Walking Skeleton (Step 2-3) 完了
> - Sprint Axis B: `/retrieve` (LIKE 検索) + `/retrieve/recent` (時系列リコール) 実装済み
> - Sprint Axis C: sqlite-vec + voyage-4-large による意味検索 (v0.2) 実装済み（モデル切替 .env 対応・ログ改善）
> - `/health`: consumer が記録を続けているかを返す稼働確認を実装済み
> - `bus`: Redis の切断や group の消失から自動で戻り、保存に失敗した分は ack せずに読み直す（P3）
> - テスト: **433 件**（うち実の Redis を使う統合テスト 10 件は、`REDIS_TEST_URL` がないと skip）

関連リポジトリ: [L2 = aibyss-lab-lounge](https://github.com/think-ai-lab/aibyss-lab-lounge)（会話ランタイム / 発行元）・[V2 = aibyss-nautilus-v2](https://github.com/think-ai-lab/aibyss-nautilus-v2)（HUD）・[aibyss-workspace](https://github.com/think-ai-lab/aibyss-workspace)（港 / 共通スキーマ）。

---

## セットアップ

### 前提

- Python 3.11 以上
- [uv](https://github.com/astral-sh/uv) がインストール済み
- PowerShell 7.5 以上（`pwsh`）。`scripts/run_dev.ps1`, `run_prod.ps1`, `c2-db.ps1` が使う。Windows 標準の PowerShell 5.1 で開くと、先頭の `#Requires` が版の違いを伝えて止める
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

**新しい版は 7 日待つ**: `pyproject.toml` の `[tool.uv]` の `exclude-newer` で、公開から 7 日たっていない版は lock に入れない（乗っ取られた版は、多くが数日のうちに取り下げられるため）。急ぎで要るときは、同じ欄に `exclude-newer-package = { <名前> = false }` を理由のコメントつきで足し、7 日たったら外す。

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
| `AIBYSS_SCHEMA_PATH` | *(自動探索)* | スキーマファイルの絶対パス（省略で兄弟 workspace を探索）。読めなければ C2 は起動時に止まる |
| `REDIS_URL` | `redis://127.0.0.1:6379` | Redis 接続 URL（空文字にすると Consumer 無効化） |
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

`REDIS_STREAM_KEY` が `aibyss:events-dev` か、設定されているのに空なら、uv を呼ばずに exit 1 で止まる（正史へ書くのは C2 だけで、dev のストリームを読むと過去の発話がまとめて本番 DB へ入るので）。未設定は既定の本番へ向くので通す。

### 開発プロファイル (port 8101, c2-dev.db, aibyss:events-dev)

```powershell
.\scripts\run_dev.ps1
```

> 本番と開発は並行起動可能。`.env` (base) + `.env.dev` (overlay) の 2 層構成。

本番と混ざる設定なら、uv を呼ばずに exit 1 で止まる。`C2_DB_PATH` が未設定か空、または `.env` の値か既定の `./data/c2.db` と同じ場所（書き方によらず、リポのルート基準の絶対パスで比べる）のとき。`C2_API_PORT` が 8100 のとき。`REDIS_STREAM_KEY` が未設定か空、または `aibyss:events` のとき。`REDIS_CONSUMER_GROUP` が `cg-c2` のとき（未設定は読むのが dev のストリームなら害がないので止めない）。

### 手動起動 (uvicorn 直接)

```bash
uv run uvicorn coral_chronicle.main:app --host 127.0.0.1 --port 8100
```

起動直後のログ:
```
INFO  coral_chronicle.db: Embedding 設定: model=voyage-4-large dim=1024
INFO  coral_chronicle.main: Bus consumer タスク起動
INFO  coral_chronicle.main: Embedding Deriver タスク起動
```

スキーマを読めない C2 は、DB を開く前に止まる（読めないまま動くと全イベントの記録に失敗し続けるので）。`Event Envelope スキーマを読めないので C2 を起動しません` と出たら、`AIBYSS_SCHEMA_PATH` にスキーマファイルの絶対パスを設定するか、`aibyss-workspace` を兄弟ディレクトリに clone する。

書けない DB でも同じ理由で止まる。`DB に書けないので C2 を起動しません` と出たら、ファイルの読み取り専用の属性と権限を確かめるか、`C2_DB_PATH` を直す。ロック中は一時的なことがあるので止めず、警告だけ出して起動する。

---

## REST API

### エンドポイント一覧

| メソッド | パス | 説明 |
|---------|------|------|
| `POST /events` | Event Envelope を 1 件 append (補助入口) |
| `GET /timeline` | stream_idx ASC でイベント一覧を返す |
| `GET /retrieve` | RAG 用の意味検索 (v0.2: sqlite-vec + voyage、fallback: LIKE) |
| `GET /retrieve/recent` | 会話履歴の時系列取得 (直近 N 件) |
| `GET /health` | consumer が記録を続けているか (起動確認・点検用) |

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

### GET /health (稼働確認)

歴史書が記録を続けているかを返す。ポートが listen しているかだけでは判定にならない（consumer のタスクが落ちても API は応答を続ける）ので、consumer タスクの生死、consumer が最後に進んでからの経過秒数（`XREADGROUP` の成功か、1 件の処理の完了）、`append_event` の連続失敗で判定する。新着なしの空応答（約 2 秒ごと）も成功に数えるので、発話がない間も `ok` のままになる。

どの状態でも、読むストリーム名を `stream` で返す。同じポートに別のモードの C2 が残っていても 200 だけでは見分けられないので、起動確認では `stream` が期待どおりかも比べる。接続元やパスは返さない。

```powershell
curl.exe -i http://127.0.0.1:8100/health   # 開発プロファイルは 8101
```

| 状態 | HTTP | 本文の例 |
|------|------|------|
| `REDIS_URL` が空（consumer を動かさない構成） | 200 | `{"status":"disabled","stream":"aibyss:events"}` |
| タスクが生きていて、consumer が最後に進んでから 10 秒以内で、`append_event` が失敗し続けていない | 200 | `{"status":"ok","stream":"aibyss:events","last_read_age_sec":0.842}` |
| タスクが終了している、または起動していない | 503 | `{"status":"degraded","stream":"aibyss:events","reason":"consumer_stopped","last_read_age_sec":12.31}` |
| タスクは生きているが、consumer が 10 秒より長く進んでいない、またはまだ一度も読めていない | 503 | `{"status":"degraded","stream":"aibyss:events","reason":"consumer_stale","last_read_age_sec":null}` |
| 読めているが、`append_event` が 3 回続けて失敗した | 503 | `{"status":"degraded","stream":"aibyss:events","reason":"append_failing","last_read_age_sec":0.842}` |

`last_read_age_sec` は consumer が最後に進んでからの小数の秒数で、まだ一度も読めていなければ `null`（1 件の処理の完了でも進むが、キーの名前は `aibyss status` などが読む約束なので変えていない）。`reason` が複数当てはまるときは `consumer_stopped` > `consumer_stale` > `append_failing` の順で返す（consumer が止まっていれば、書き込みを直しても記録は再開しないので）。

**503 のとき**:

- **`consumer_stale`**: タスクは動いているが読めていない。Redis が動いているかを確かめる（`aibyss-workspace` で `docker compose ps redis`）。consumer は Redis の切断やタイムアウトでは終わらず、待ってからつなぎ直すので、Redis が戻れば再起動なしで 200 に戻る。Redis のデータごと Consumer Group が消えていたときも、作り直して先頭から読み直す（保存済みの分は重複として片付く）。Redis がない状態で C2 を起動したときもここで待ち、Redis が来れば追いつく。読み取りだけでなく 1 件の処理の完了でも鮮度は進み、保存の再試行の待ちも最長 5 秒なので、DB の失敗の最中にここへ入ることはない。
- **`consumer_stopped`**: タスクが想定外の例外で終わっていて、自動では戻らない。C2 のログの critical の行（`Bus consumer が例外で止まりました`）で原因を確かめ、C2 を再起動する。
- **`append_failing`**: 読めているのに正史へ書けていない。C2 のログの `append_event 失敗` で原因（DB が読み取り専用、ディスク不足、別プロセスのロックなど）を確かめて取り除く。保存に失敗した分は ack せずに残し、待ってから同じ 1 件を読み直すので、**原因を取り除けば C2 を再起動しなくても続きから追いつき、200 に戻る**（失敗の間に届いた分は Redis に未配信のまま残り、順番も入れ替わらない）。新しいイベントを書けたときだけ 503 が消え、重複は書ける証明にならないので数えない。同じ 1 件だけが 5 回失敗し、失敗が DB 全体の故障の型（ロック、ディスク不足、I/O、読み取り専用、破損などの `sqlite3.OperationalError` と `OSError`）でなく、DB には書けるときは、その 1 件の問題とみなして隔離し（`隔離:` のエラーログを出して ack する。元のメッセージは Redis のストリームに残る）、後ろを進める。DB 全体の故障の型では、何回失敗しても隔離しない（書けるかの確認は 0 行の UPDATE で、ディスク不足などでは「書ける」と答えてしまうため）。L2 の起動確認（検索に使う設定）とスモークは 503 の間は発話を流さない。スキーマ不正のイベントは 1 件の問題なので数えない。

> 起動直後は、最初の読み取りが返るまで（新着がなければ約 2 秒）`consumer_stale` になる。起動確認に使うときは 1 回の 503 で失敗と決めず、数秒リトライする。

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

# モデル / バッチサイズを明示
uv run python -m scripts.reindex --model voyage-3-lite --batch-size 16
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

## DB のバックアップ・リストア・削除 (c2_db)

入口は `scripts/c2-db.ps1` で、実体は `scripts/c2_db.py`。モードの既定は dev で、本番 DB を触るときは `prod` を指定する。

```powershell
.\scripts\c2-db.ps1 backup prod                     # 本番 DB のスナップショット (C2 起動中でも安全)
.\scripts\c2-db.ps1 restore dev -From <backup.db>   # 復元 (要 C2 停止、上書き前に自動退避)
.\scripts\c2-db.ps1 delete dev                      # アーカイブして再初期化 (要 C2 停止)
```

Python を直接流すときは、`--env` をサブコマンドの前に書く（後ろに書くと argparse が拒否する）。

```bash
uv run python -m scripts.c2_db --env .env.dev delete --yes
```

### backup / restore / delete が止まるとき

dev のつもりの操作で本番を書き換えず、本番のつもりの操作で別の DB を触らないよう、次のどれかなら DB に触らず exit 1 で止まる。エラーには実際の宛先が出る。

| 止まる操作 | 止まる条件 | よくある原因 |
|------|------|------|
| restore / delete | `--env` のファイルがない | `.env.dev` をまだ作っていない（`cp .env.dev.example .env.dev`） |
| restore / delete | `--env` が `.env` 以外で、そのファイルの `C2_DB_PATH` が空か無い | 空のファイル、キーなし、コメントアウト、1 行目が `C2_DB_PATH` の BOM 付きファイル |
| restore / delete | `--env` が `.env` 以外で、読み込んだ後の宛先がその値と違う | `PYTHON_DOTENV_DISABLED` が立っている |
| restore / delete | `--env` が `.env` 以外で、その値が `.env` の値か既定の `./data/c2.db` と同じ DB を指す | `.env` の写し（相対と絶対、Windows の大文字小文字の違いは同じパスとして比べ、ハードリンクも両方のファイルがあれば同じ DB と見なす） |
| 全部 | `--env` が `.env` で、宛先かポートが `.env` のとおり（行がなければ `./data/c2.db` と 8100）でない | `run_dev.ps1` を流した同じシェルに `C2_DB_PATH` と `C2_API_PORT` が残っている。シェルの値は `.env` に勝つので、`Remove-Item Env:C2_DB_PATH, Env:C2_API_PORT` で外して流し直す |
| restore / delete | C2 が動いている（ポートが listen している） | 先に `aibyss-workspace/scripts/aibyss.ps1 stop` で止める |
| restore | `--from` が宛先そのもの、DB でない、壊れている、`raw_events` がない | `data/backups/` の書き忘れ、途中までしか写せていない控え |

本番を触るときは `--env .env`（`c2-db.ps1` なら `prod`）を指定する。別の DB を触るときは、シェルに `C2_DB_PATH` を立てるのではなく、`--env` に別のファイルを渡す。`backup` は env ファイルがなくても警告のみで進む（読むだけなので）。

`restore` は宛先の隣の一時ファイルへ写して確かめてから置き換えるので、途中で失敗しても宛先は元のまま残る。宛先が壊れていて退避を取れないときは、`--no-safety-backup` を付けて戻す。

`delete --hard-delete` は退避を作らず、戻せない。フィルタなしの全削除は `--yes` でも `DELETE ALL` の入力を求める（`--yes` が飛ばすのはフィルタつきの確認だけ。`--dry-run` は任意）。`--dry-run`, `--before`, `--stream-id`, `--type` は `--hard-delete` でしか効かないので、`--hard-delete` のない `delete` に付けると exit 2 で拒否する（書き忘れたまま全部をアーカイブしない）。

---

## テスト

```bash
uv run pytest -v
# 420 passed, 13 skipped (2026-12-25 時点。skip は redis-test を使う統合テスト 10 件と、BOM の場面の 3 件)
```

統合テスト（`tests/test_bus_integration.py`）は、テスト専用の Redis（aibyss-workspace の compose の `redis-test`、127.0.0.1:16379）でだけ流れる。aibyss-workspace の `scripts/check-all.ps1` は、起動から片付けまでを自動で行う。手で流すときは次のとおり（宛先が 127.0.0.1:16379 でなければ、テストは失敗にして止まる。本番の Redis へ CLIENT KILL などを向けないため）。

```powershell
# aibyss-workspace で
docker compose --profile test up -d --wait redis-test
# このリポで
$env:REDIS_TEST_URL = "redis://127.0.0.1:16379/0"; uv run --frozen pytest tests/test_bus_integration.py
# aibyss-workspace で片付ける（全体を止める操作は本番の redis まで止めるので使わない）
docker compose --profile test rm -sf redis-test
```

`test_run_scripts.py` はスクリプトの写しを `pwsh` で流す（一時ディレクトリの中で、uv は呼び出しを記録するだけの偽物なので、実の env ファイルは読まず C2 も起動しない）。このぶん全体で 1 分弱かかる。`pwsh` がなければその場面は skip する。

GitHub では、`main` と `ci/` で始まる枝への push、pull request、手動の実行で、`.github/workflows/ci.yml` が Windows で `uv lock --check` と pytest を流す（`aibyss-workspace` は既定の枝を隣に置く）。Redis の統合テストは GitHub では流れず skip になるので、手元の `check-all.ps1` で流す。

テスト内訳:

| ファイル | テスト数 | 内容 |
|---------|-------:|------|
| test_api.py | 59 | HTTP エンドポイント (POST/GET + semantic/LIKE fallback + /health) + 起動時のスキーマと書き込みの確認 + 終了処理 |
| test_bus.py | 56 | Redis Consumer + embedding enqueue hook + consumer が進んだ時刻 + append_event の連続失敗 + ack の方針と consumer 名 |
| test_bus_integration.py | 10 | 実の Redis（redis-test）での障害からの復帰（Redis 不在、XACK 失敗、ack 前の再起動、保存失敗の再試行と順番、DB 全体の故障、毒の隔離、group の消失、接続断）。`REDIS_TEST_URL` がなければ skip |
| test_c2_db.py | 170 | c2_db CLI (backup / restore / delete の止まり方、実物の形の DB、`--from` の確認、C2 が動いているとき、同じファイルの別名、env loaded の表示、docstring の例) |
| test_db.py | 29 | SQLite 操作 + embeddings + semantic 検索 + dim 動的解決 |
| test_embedder.py | 16 | Deriver queue + batch 処理 + JSON 抽出 |
| test_embedder_client.py | 16 | Voyage API httpx ラッパー |
| test_log_setup.py | 13 | ログ設定 |
| test_reindex.py | 6 | reindex CLI (skip/force/since/JSON 抽出) |
| test_run_scripts.py | 58 | run スクリプトの分離の確認 (写しを偽の uv で流す)、uv の行、--frozen と env の優先順のコメント、PowerShell の版、`[ ]` を含むパス |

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
    c2_db.py / c2-db.ps1     # DB のバックアップ・リストア・削除 CLI
  data/
    .gitkeep                 # c2.db / c2-dev.db はここに生成 (.gitignore)
  logs/
    .gitkeep                 # ログファイル (.gitignore)
  src/
    coral_chronicle/
      __init__.py
      db.py                  # SQLite 操作・append_event・search (LIKE/semantic)・embedding
      api.py                 # FastAPI ルーター (events/timeline/retrieve/retrieve/recent/health)
      bus.py                 # Redis Streams Consumer + embedding enqueue hook
      main.py                # エントリポイント (lifespan: consumer + deriver 管理)
      embedder.py            # Embedding Deriver (asyncio.Queue + background task)
      embedder_client.py     # Voyage AI httpx async ラッパー
      log_setup.py           # ログ設定
  tests/
    conftest.py
    test_db.py / test_api.py / test_bus.py
    test_embedder.py / test_embedder_client.py
    test_reindex.py / test_log_setup.py / test_c2_db.py / test_run_scripts.py
```

---

## 主要概念

- **`stream_idx` は C2 の専権フィールド** — RAW 保存時に C2 が stream_id ごとに 0 始まりで採番する、タイムラインの全体順序キー。L2/V2 は Event Envelope に含めない（Guardrail G-1）。`seq` は publisher ローカルな補助番号で全体順序には使わない。
- **2 層データモデル** — Layer 1 = `raw_events`（append-only / 不変 / 唯一の真実源）、Layer 2 = `embeddings` + `raw_events_vec`（再生成可能な派生）。embedding は常に `reindex.py --force` で作り直せる。
- **fail-open な検索** — `/retrieve` は意味検索を試み、Voyage API 不通・sqlite-vec 不在・0 件時は自動的に LIKE 検索へフォールバックする（`search_mode` で判別可能）。例外で落とさず、必ず応答を返す。
- **`extract_response_text`** — `llm.final` の payload が `{"response": ...}` 形式の JSON の場合、excerpt 生成時に `response` フィールドだけを抽出する（検索結果に JSON 全文が出ないようにする）。
- **Embedding Deriver のライフサイクル** — FastAPI の lifespan で Bus Consumer と Deriver（`asyncio.Queue` のバックグラウンドタスク）が起動する。`C2_EMBED_ENABLED=false` で Deriver を止め、`reindex.py` の手動生成のみに切り替えられる。
- **検索対象** — embedding/検索の対象は `utterance.final` と `llm.final` のみ（他 type は RAW 保存のみ）。

---

## アーキテクチャ

内部構造の編集可能な詳細図（ingest → raw_events → Deriver → Voyage → vec、retrieve/timeline 経路、2 層モデル）:
[`../aibyss-workspace/docs/diagrams/coral-chronicle-internals.drawio`](../aibyss-workspace/docs/diagrams/coral-chronicle-internals.drawio)

```mermaid
flowchart TD
    LV["L2 / V2"] -->|Redis Streams| BUS["bus.py（Consumer / cg-c2）"]
    BUS --> AE["append_event() → raw_events（SQLite）"]
    BUS --> EQ["enqueue_for_embedding() → asyncio.Queue"]
    EQ --> DER["embedder.py（Deriver）"]
    DER -->|httpx| VOY["Voyage API"]
    DER --> EMB["embeddings + raw_events_vec"]
    L2C["L2"] -->|HTTP GET| API["api.py"]
    API --> R1["/retrieve → embed query → sqlite-vec K-NN →（fallback: LIKE）"]
    API --> R2["/retrieve/recent → raw_events ORDER BY ts DESC"]
    API --> R3["/timeline → raw_events ORDER BY stream_idx ASC"]
    R1 -.->|KNN 照合| EMB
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
| システム連携全体図 / イベントライフサイクル | [`../aibyss-workspace/docs/diagrams/`](../aibyss-workspace/docs/diagrams/) |
| システム全体設計（アーキテクチャ） | [`../aibyss-workspace/docs/architecture.md`](../aibyss-workspace/docs/architecture.md) |
| システム設計契約 | `../aibyss-workspace/docs/design/system.md` |
| C2 詳細設計 | `../aibyss-workspace/docs/design/coral-chronicle.md` |
| L2 retriever 設計 | `../aibyss-workspace/docs/design/lab-lounge-retriever.md` |
| Event Envelope スキーマ | [`../aibyss-workspace/specs/event-envelope-0.1.schema.json`](../aibyss-workspace/specs/event-envelope-0.1.schema.json) |

**設計契約上の重要事項**:
- `POST /events` は補助入口（デバッグ/リプレイ用）。通常の永続化は Event Bus 経由。
- タイムラインのソートは `stream_idx`（`seq` は使わない）。
- `stream_idx` は C2 の専権フィールド。L2/V2 は Event Envelope に含めない。
- L2 側は C2 の内部実装を知らない純粋な HTTP クライアント。C2 が LIKE → sqlite-vec → 将来の pgvector に切り替えても L2 は無変更。
