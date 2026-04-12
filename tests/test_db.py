"""
tests/test_db.py — db.py の単体テスト
"""

import copy
import uuid

import pytest

from coral_chronicle.db import (
    VecExtensionNotAvailable,
    _ensure_vec_extension,
    append_event,
    extract_response_text,
    get_embedding_dim,
    get_embedding_model,
    get_timeline,
    init_db,
    insert_embedding,
    search_events_semantic,
)


@pytest.fixture(autouse=True)
async def setup_db():
    await init_db()


async def test_append_event_insert(base_event):
    """1件 insert が成功し inserted=True / stream_idx が返る"""
    result = await append_event(base_event)
    assert result["inserted"] is True
    assert result["event_id"] == base_event["event_id"]
    assert result["stream_id"] == base_event["stream_id"]
    assert result["stream_idx"] == 0


async def test_append_event_duplicate(base_event):
    """同一 event_id を2回 append すると2回目は inserted=False"""
    await append_event(base_event)
    result = await append_event(base_event)
    assert result["inserted"] is False
    assert result["stream_idx"] is None


async def test_stream_idx_increments(base_event):
    """同一 stream_id の複数 append で stream_idx が 0, 1, 2, ... になる"""
    import uuid

    events = []
    for i in range(3):
        ev = copy.deepcopy(base_event)
        ev["event_id"] = str(uuid.uuid4())
        ev["seq"] = i
        events.append(ev)

    results = []
    for ev in events:
        results.append(await append_event(ev))

    idxs = [r["stream_idx"] for r in results]
    assert idxs == [0, 1, 2]


async def test_stream_idx_independent_per_stream(base_event):
    """異なる stream_id では stream_idx がそれぞれ独立して 0 から始まる"""
    import uuid

    ev_a = copy.deepcopy(base_event)
    ev_a["event_id"] = str(uuid.uuid4())
    ev_a["stream_id"] = "stream-a"
    res_a = await append_event(ev_a)

    ev_b = copy.deepcopy(base_event)
    ev_b["event_id"] = str(uuid.uuid4())
    ev_b["stream_id"] = "stream-b"
    res_b = await append_event(ev_b)

    assert res_a["stream_idx"] == 0
    assert res_b["stream_idx"] == 0


async def test_timeline_order(base_event):
    """get_timeline は stream_idx ASC で返る（seq でソートしない）"""
    import uuid

    # 意図的に seq を逆順で付与して、stream_idx 順に返ることを確認する
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["seq"] = 99
    ev1["type"] = "utterance.final"

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["seq"] = 1
    ev2["type"] = "llm.final"

    await append_event(ev1)
    await append_event(ev2)

    events = await get_timeline(base_event["stream_id"])
    assert len(events) == 2
    assert events[0]["stream_idx"] < events[1]["stream_idx"]
    assert events[0]["type"] == "utterance.final"
    assert events[1]["type"] == "llm.final"


async def test_timeline_type_filter(base_event):
    """types フィルタが正しく動作する"""
    import uuid

    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "llm.final"

    await append_event(ev1)
    await append_event(ev2)

    events = await get_timeline(base_event["stream_id"], types=["llm.final"])
    assert len(events) == 1
    assert events[0]["type"] == "llm.final"


async def test_schema_validation_rejects_invalid(base_event):
    """スキーマ違反（ver が不正）は ValidationError を raise する"""
    import jsonschema

    bad = copy.deepcopy(base_event)
    bad["ver"] = "9.9"  # const "0.1" に違反

    with pytest.raises(jsonschema.ValidationError):
        await append_event(bad)


# ═══════════════════════════════════════════════════════════════════
# Sprint Axis C (v0.2): embeddings + semantic search
# ═══════════════════════════════════════════════════════════════════


def _zero_vec() -> list[float]:
    """テスト用の全 0 ベクトル。"""
    return [0.0] * get_embedding_dim()


def _random_like_vec(seed: int) -> list[float]:
    """テスト用の確定的な「ランダムっぽい」ベクトル (実際は seed ベースのパターン)。"""
    dim = get_embedding_dim()
    return [(i + seed) % 100 / 100.0 for i in range(dim)]


async def test_ensure_vec_extension_loads():
    """_ensure_vec_extension が sqlite-vec を正しくロードできる。"""
    import aiosqlite
    dim = get_embedding_dim()
    async with aiosqlite.connect(":memory:") as db:
        # 例外を投げないことを確認
        await _ensure_vec_extension(db)
        # vec0 仮想テーブルを作れることで動作確認
        await db.execute(
            f"CREATE VIRTUAL TABLE v USING vec0(id TEXT PRIMARY KEY, e FLOAT[{dim}])"
        )
        # 1 件 insert → 成功すれば OK
        import numpy as np
        vec_blob = np.array([0.1] * dim, dtype=np.float32).tobytes()
        await db.execute("INSERT INTO v(id, e) VALUES (?, ?)", ("a", vec_blob))


async def test_init_db_creates_embeddings_table():
    """init_db 後に embeddings テーブルと raw_events_vec 仮想テーブルが存在する。"""
    import aiosqlite
    await init_db()

    from coral_chronicle.db import _db_path
    async with aiosqlite.connect(_db_path()) as db:
        # embeddings テーブル存在確認
        cursor = await db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='embeddings'"
        )
        row = await cursor.fetchone()
        assert row is not None

        # raw_events_vec 仮想テーブル存在確認
        cursor = await db.execute(
            "SELECT name FROM sqlite_master WHERE name='raw_events_vec'"
        )
        row = await cursor.fetchone()
        assert row is not None


async def test_insert_embedding_stores_vector(base_event):
    """insert_embedding が embeddings と raw_events_vec の両方に書き込む。"""
    import aiosqlite

    # 前提: raw_events に 1 件入れる (FK のため)
    await append_event(base_event)

    vec = _random_like_vec(42)
    await insert_embedding(base_event["event_id"], vec, model="voyage-4-large")

    from coral_chronicle.db import _db_path
    async with aiosqlite.connect(_db_path()) as db:
        # embeddings テーブル
        cursor = await db.execute(
            "SELECT event_id, model, dim FROM embeddings WHERE event_id = ?",
            (base_event["event_id"],),
        )
        row = await cursor.fetchone()
        assert row is not None
        assert row[0] == base_event["event_id"]
        assert row[1] == "voyage-4-large"
        assert row[2] == get_embedding_dim()


async def test_insert_embedding_wrong_dim_raises(base_event):
    """次元が合わない vector を渡すと ValueError。"""
    await append_event(base_event)
    short_vec = [0.1] * 64  # get_embedding_dim() != 64
    with pytest.raises(ValueError, match="expected"):
        await insert_embedding(base_event["event_id"], short_vec)


async def test_search_events_semantic_returns_nearest(base_event):
    """
    2 件の utterance.final を異なる vector で insert し、
    クエリベクトルに近い方が上位に返ることを検証。
    """
    # イベント 1 (vec A)
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"
    ev1["payload"] = {"text": "今日の東京の天気"}
    await append_event(ev1)

    # イベント 2 (vec B, vec A と異なる)
    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "llm.final"
    ev2["payload"] = {"text": "ウミエラの生態について"}
    await append_event(ev2)

    # vector 生成: ev1 は [1.0, 0.0, 0.0, ...]、ev2 は [0.0, 1.0, 0.0, ...]
    dim = get_embedding_dim()
    vec_a = [1.0] + [0.0] * (dim - 1)
    vec_b = [0.0, 1.0] + [0.0] * (dim - 2)
    await insert_embedding(ev1["event_id"], vec_a)
    await insert_embedding(ev2["event_id"], vec_b)

    # クエリ = vec_a に近い → ev1 が上位
    results = await search_events_semantic(vec_a, k=2)
    assert len(results) == 2
    assert results[0]["event_id"] == ev1["event_id"]  # 一番近い
    assert results[1]["event_id"] == ev2["event_id"]
    # score: 最も近いのは 1.0、それ以外はより低い
    assert results[0]["score"] > results[1]["score"]


async def test_search_events_semantic_exclude_event_ids(base_event):
    """exclude_event_ids で指定した event_id は結果から除外される。"""
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"
    await append_event(ev1)

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "llm.final"
    await append_event(ev2)

    vec_a = _random_like_vec(1)
    vec_b = _random_like_vec(2)
    await insert_embedding(ev1["event_id"], vec_a)
    await insert_embedding(ev2["event_id"], vec_b)

    # ev1 を除外
    results = await search_events_semantic(
        vec_a, k=5, exclude_event_ids=[ev1["event_id"]]
    )
    event_ids = [r["event_id"] for r in results]
    assert ev1["event_id"] not in event_ids
    assert ev2["event_id"] in event_ids


async def test_search_events_semantic_filters_by_type(base_event):
    """type フィルタで utterance.final / llm.final のみ返る (tts.done は除外)。"""
    # utterance.final
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"
    await append_event(ev1)

    # tts.done (embedding は入れるが検索対象外のはず)
    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "tts.done"
    await append_event(ev2)

    vec = _random_like_vec(1)
    await insert_embedding(ev1["event_id"], vec)
    await insert_embedding(ev2["event_id"], vec)  # 同じ vector

    results = await search_events_semantic(vec, k=5)
    # tts.done は除外される
    returned_types = {r["type"] for r in results}
    assert "tts.done" not in returned_types
    assert "utterance.final" in returned_types


async def test_search_events_semantic_stream_id_filter(base_event):
    """stream_id 指定時はそのストリームのイベントのみ返る。"""
    # stream A
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["stream_id"] = "stream-A"
    ev1["type"] = "utterance.final"
    await append_event(ev1)

    # stream B
    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["stream_id"] = "stream-B"
    ev2["type"] = "utterance.final"
    await append_event(ev2)

    vec = _random_like_vec(1)
    await insert_embedding(ev1["event_id"], vec)
    await insert_embedding(ev2["event_id"], vec)

    results = await search_events_semantic(vec, k=5, stream_id="stream-A")
    assert len(results) == 1
    assert results[0]["stream_id"] == "stream-A"
    assert results[0]["event_id"] == ev1["event_id"]


async def test_search_events_semantic_dim_mismatch_raises():
    """query_embedding の次元が合わないと ValueError。"""
    short_vec = [0.1] * 64
    with pytest.raises(ValueError, match="expected"):
        await search_events_semantic(short_vec, k=5)


# ═══════════════════════════════════════════════════════════════════
# Follow-up: Embedding モデル切替を .env だけで完結させる
# ═══════════════════════════════════════════════════════════════════


def test_get_embedding_model_default(monkeypatch):
    """C2_EMBEDDING_MODEL 未設定のとき default 'voyage-4-large' を返す。"""
    monkeypatch.delenv("C2_EMBEDDING_MODEL", raising=False)
    assert get_embedding_model() == "voyage-4-large"


def test_get_embedding_model_env_override(monkeypatch):
    """env C2_EMBEDDING_MODEL で上書きできる。"""
    monkeypatch.setenv("C2_EMBEDDING_MODEL", "voyage-3-lite")
    assert get_embedding_model() == "voyage-3-lite"


def test_get_embedding_dim_from_known_model(monkeypatch):
    """既知モデル名から自動的に次元を解決する (env C2_EMBEDDING_DIM なし)。"""
    monkeypatch.delenv("C2_EMBEDDING_DIM", raising=False)
    monkeypatch.setenv("C2_EMBEDDING_MODEL", "voyage-3-lite")
    assert get_embedding_dim() == 512

    monkeypatch.setenv("C2_EMBEDDING_MODEL", "voyage-large-2")
    assert get_embedding_dim() == 1536

    monkeypatch.setenv("C2_EMBEDDING_MODEL", "voyage-4-large")
    assert get_embedding_dim() == 1024


def test_get_embedding_dim_env_override_wins(monkeypatch):
    """C2_EMBEDDING_DIM が明示されていれば model マッピングより優先される。"""
    # 本来 voyage-4-large は 1024 だが env で上書き
    monkeypatch.setenv("C2_EMBEDDING_MODEL", "voyage-4-large")
    monkeypatch.setenv("C2_EMBEDDING_DIM", "256")
    assert get_embedding_dim() == 256

    # 不正な値 (マイナス) は無視されて model マッピングに戻る
    monkeypatch.setenv("C2_EMBEDDING_DIM", "-1")
    assert get_embedding_dim() == 1024

    # int パース失敗も同様
    monkeypatch.setenv("C2_EMBEDDING_DIM", "abc")
    assert get_embedding_dim() == 1024


def test_get_embedding_dim_unknown_model_defaults_to_1024(monkeypatch, caplog):
    """未知モデルを指定した場合は default 1024 + WARNING ログ。"""
    import logging
    monkeypatch.setenv("C2_EMBEDDING_MODEL", "my-custom-model")
    monkeypatch.delenv("C2_EMBEDDING_DIM", raising=False)

    with caplog.at_level(logging.WARNING, logger="coral_chronicle.db"):
        assert get_embedding_dim() == 1024

    warning_msgs = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert any("未知の embedding モデル" in m and "my-custom-model" in m for m in warning_msgs)


async def test_init_db_rebuilds_vec_table_on_dim_change(monkeypatch, caplog):
    """
    .env で C2_EMBEDDING_MODEL を別モデルに変えて init_db を再実行すると、
    raw_events_vec が自動的に DROP + CREATE される (dim が変わるため)。
    """
    import aiosqlite
    import logging
    import re

    from coral_chronicle.db import _db_path

    # 1. 初回: voyage-4-large (1024)
    monkeypatch.setenv("C2_EMBEDDING_MODEL", "voyage-4-large")
    monkeypatch.delenv("C2_EMBEDDING_DIM", raising=False)
    await init_db()

    async with aiosqlite.connect(_db_path()) as db:
        cursor = await db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='raw_events_vec'"
        )
        row = await cursor.fetchone()
        assert row is not None
        m = re.search(r"FLOAT\s*\[\s*(\d+)\s*\]", row[0], re.IGNORECASE)
        assert m is not None and int(m.group(1)) == 1024

    # 2. .env 変更シミュレーション: voyage-3-lite (512)
    monkeypatch.setenv("C2_EMBEDDING_MODEL", "voyage-3-lite")

    with caplog.at_level(logging.WARNING, logger="coral_chronicle.db"):
        await init_db()

    # WARNING ログが出ている
    warning_msgs = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert any("dim 不一致" in m and "1024" in m and "512" in m for m in warning_msgs)

    # テーブルが 512 で再作成されている
    async with aiosqlite.connect(_db_path()) as db:
        cursor = await db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='raw_events_vec'"
        )
        row = await cursor.fetchone()
        assert row is not None
        m = re.search(r"FLOAT\s*\[\s*(\d+)\s*\]", row[0], re.IGNORECASE)
        assert m is not None and int(m.group(1)) == 512

    # 3. 同じ設定で再度 init_db → no-op (再ビルドしない)
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="coral_chronicle.db"):
        await init_db()
    warning_msgs = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    assert not any("dim 不一致" in m for m in warning_msgs), (
        "同じ dim のまま再実行した場合は再ビルドすべきではない"
    )


# ═══════════════════════════════════════════════════════════════════
# TD-5: extract_response_text (llm.final JSON payload 抽出)
# ═══════════════════════════════════════════════════════════════════


class TestExtractResponseText:
    """extract_response_text のユニットテスト。"""

    def test_plain_text_passthrough(self):
        """プレーンテキスト (utterance.final 等) はそのまま通る。"""
        assert extract_response_text("Hello world") == "Hello world"
        assert extract_response_text("ミミ様、今日の天気を教えて") == "ミミ様、今日の天気を教えて"

    def test_json_with_response_field(self):
        """llm.final の典型的な JSON payload から response を抽出する。"""
        import json
        payload = json.dumps({
            "emotion": {"happy": 72, "fun": 28},
            "speed": 96,
            "pose": "happy",
            "response": "今日は晴れですわ。",
        })
        assert extract_response_text(payload) == "今日は晴れですわ。"

    def test_json_dict_without_response(self):
        """response キーが無い dict は raw text をそのまま返す (データ損失防止)。"""
        raw = '{"text": "something", "other": "data"}'
        assert extract_response_text(raw) == raw

    def test_json_array(self):
        """JSON 配列はそのまま返す (dict でないため)。"""
        raw = "[1, 2, 3]"
        assert extract_response_text(raw) == raw

    def test_empty_string(self):
        """空文字列は空文字列を返す。"""
        assert extract_response_text("") == ""

    def test_response_non_string(self):
        """response の値が非文字列なら str() で変換。"""
        import json
        assert extract_response_text(json.dumps({"response": 42})) == "42"

    def test_none_input(self):
        """None を渡しても例外にならない。"""
        assert extract_response_text(None) == ""
