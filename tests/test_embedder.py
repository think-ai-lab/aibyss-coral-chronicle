"""
test_embedder.py — Embedding Deriver の単体テスト

モック方針:
  - embed_batch_voyage を AsyncMock で差し替え (外部 API 不要)
  - raw_events は実 DB (conftest の temp DB フィクスチャ)
  - Queue mechanics と バッチ払い出しロジックを検証
"""

import asyncio
import copy
import uuid

import pytest

from coral_chronicle import embedder
from coral_chronicle.db import append_event, get_embedding_dim, init_db
from coral_chronicle.embedder import (
    _drain_batch,
    _fetch_texts_for_batch,
    _process_batch,
    enqueue_for_embedding,
    get_queue,
    reset_queue,
)


@pytest.fixture(autouse=True)
async def setup_and_reset_queue(monkeypatch):
    """各テストの前に DB 初期化 + queue をリセット + Deriver を enable。"""
    # conftest.py が C2_EMBED_ENABLED=false を autouse で設定するが、
    # embedder のユニットテストでは enqueue が動く必要があるので個別に true に戻す。
    # disabled をテストするケースは各テスト内で明示的に再度 setenv する。
    monkeypatch.setenv("C2_EMBED_ENABLED", "true")
    await init_db()
    reset_queue()
    yield
    reset_queue()


# ─── enqueue_for_embedding ───────────────────────────────────────


class TestEnqueueForEmbedding:
    def test_utterance_final_enqueued(self):
        """utterance.final は queue に入る。"""
        enqueue_for_embedding("event-1", "utterance.final")
        q = get_queue()
        assert q.qsize() == 1
        assert q.get_nowait() == "event-1"

    def test_llm_final_enqueued(self):
        """llm.final も queue に入る。"""
        enqueue_for_embedding("event-2", "llm.final")
        q = get_queue()
        assert q.qsize() == 1

    def test_tts_done_skipped(self):
        """tts.done は検索対象外なので無視される。"""
        enqueue_for_embedding("event-3", "tts.done")
        q = get_queue()
        assert q.qsize() == 0

    def test_bubble_update_skipped(self):
        """bubble.update も無視される。"""
        enqueue_for_embedding("event-4", "bubble.update")
        q = get_queue()
        assert q.qsize() == 0

    def test_disabled_by_env(self, monkeypatch):
        """C2_EMBED_ENABLED=false で enqueue が無効化される。"""
        monkeypatch.setenv("C2_EMBED_ENABLED", "false")
        enqueue_for_embedding("event-5", "utterance.final")
        q = get_queue()
        assert q.qsize() == 0

    def test_queue_full_handled_gracefully(self, monkeypatch, caplog):
        """queue が満杯でも例外にならず warning ログだけ出る。"""
        import logging
        monkeypatch.setenv("C2_EMBED_QUEUE_MAX", "2")
        # 2 件 enqueue (上限ぴったり)
        enqueue_for_embedding("a", "utterance.final")
        enqueue_for_embedding("b", "utterance.final")
        # 3 件目は握り潰される
        with caplog.at_level(logging.WARNING, logger="coral_chronicle.embedder"):
            enqueue_for_embedding("c", "utterance.final")

        # queue は 2 件のまま
        q = get_queue()
        assert q.qsize() == 2
        # warning が出ている
        assert any("queue full" in r.getMessage() for r in caplog.records)


# ─── _drain_batch ─────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_drain_batch_full_batch():
    """キューにたっぷりあれば batch_size 分まとめて払い出す。"""
    queue: asyncio.Queue[str] = asyncio.Queue()
    for i in range(10):
        queue.put_nowait(f"event-{i}")

    batch = await _drain_batch(queue, batch_size=5, wait_ms=500)
    assert batch == [f"event-{i}" for i in range(5)]


@pytest.mark.asyncio
async def test_drain_batch_partial_after_wait():
    """キューに数件しかないとき、wait_ms 経過でそこまでの分を払い出す。"""
    queue: asyncio.Queue[str] = asyncio.Queue()
    queue.put_nowait("event-a")
    queue.put_nowait("event-b")

    # batch_size=5 だがキューには 2 件しかない → wait_ms 後に 2 件で返る
    batch = await _drain_batch(queue, batch_size=5, wait_ms=100)
    assert batch == ["event-a", "event-b"]


@pytest.mark.asyncio
async def test_drain_batch_blocks_on_empty_until_first():
    """空のキューから 1 件目は無限ブロッキングで待つ。"""
    queue: asyncio.Queue[str] = asyncio.Queue()

    async def producer():
        await asyncio.sleep(0.05)
        queue.put_nowait("late-event")

    asyncio.create_task(producer())
    batch = await _drain_batch(queue, batch_size=3, wait_ms=50)
    assert batch == ["late-event"]


# ─── _fetch_texts_for_batch ──────────────────────────────────────


@pytest.mark.asyncio
async def test_fetch_texts_returns_pairs(base_event):
    """raw_events から event_id と text のペアを取得する。"""
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"
    ev1["payload"] = {"text": "発話 1"}
    await append_event(ev1)

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "llm.final"
    ev2["payload"] = {"text": "応答 2"}
    await append_event(ev2)

    pairs = await _fetch_texts_for_batch([ev1["event_id"], ev2["event_id"]])
    assert len(pairs) == 2
    texts = {p[1] for p in pairs}
    assert texts == {"発話 1", "応答 2"}


@pytest.mark.asyncio
async def test_fetch_texts_skips_empty_text(base_event):
    """payload.text が空/無いイベントはスキップする。"""
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "bubble.update"
    ev1["payload"] = {"character": "mimi", "step": "done"}  # text なし
    await append_event(ev1)

    pairs = await _fetch_texts_for_batch([ev1["event_id"]])
    assert pairs == []


# ─── _process_batch (Voyage mock 前提) ───────────────────────────


@pytest.mark.asyncio
async def test_process_batch_happy_path(base_event, monkeypatch):
    """バッチ 1 件: embed → insert_embedding が呼ばれて embeddings テーブルに入る。"""
    from unittest.mock import AsyncMock

    # raw_events に 1 件追加
    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["type"] = "utterance.final"
    ev["payload"] = {"text": "テスト発話"}
    await append_event(ev)

    # Voyage API をモック: 1 件 → 1 件のベクトル返す
    fake_vec = [0.1] * get_embedding_dim()

    async def mock_embed(texts, **kwargs):
        return [fake_vec for _ in texts]

    monkeypatch.setattr("coral_chronicle.embedder.embed_batch_voyage", mock_embed)

    await _process_batch([ev["event_id"]])

    # embeddings テーブルに 1 行できている
    import aiosqlite
    from coral_chronicle.db import _db_path
    async with aiosqlite.connect(_db_path()) as db:
        cursor = await db.execute(
            "SELECT COUNT(*) FROM embeddings WHERE event_id = ?",
            (ev["event_id"],),
        )
        row = await cursor.fetchone()
        assert row[0] == 1


@pytest.mark.asyncio
async def test_process_batch_voyage_failure_logged(base_event, monkeypatch, caplog):
    """Voyage 呼び出しが失敗しても例外が外に漏れない (次バッチへ進む保証)。"""
    import logging
    from coral_chronicle.embedder_client import VoyageEmbeddingError

    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["type"] = "utterance.final"
    ev["payload"] = {"text": "テスト"}
    await append_event(ev)

    async def mock_embed(texts, **kwargs):
        raise VoyageEmbeddingError("mocked failure")

    monkeypatch.setattr("coral_chronicle.embedder.embed_batch_voyage", mock_embed)

    with caplog.at_level(logging.ERROR, logger="coral_chronicle.embedder"):
        # 例外が漏れない
        await _process_batch([ev["event_id"]])

    # ERROR ログが残る
    error_msgs = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert any("Voyage embedding failed" in m for m in error_msgs)

    # embeddings には書かれていない
    import aiosqlite
    from coral_chronicle.db import _db_path
    async with aiosqlite.connect(_db_path()) as db:
        cursor = await db.execute("SELECT COUNT(*) FROM embeddings")
        assert (await cursor.fetchone())[0] == 0


@pytest.mark.asyncio
async def test_process_batch_empty_input():
    """空 batch を渡しても例外にならない。"""
    await _process_batch([])  # 何もしないで抜ける


@pytest.mark.asyncio
async def test_process_batch_mixed_missing_text(base_event, monkeypatch):
    """batch 内に text 持ちと text 無しが混ざる → text 持ちだけ処理。"""
    ev_with_text = copy.deepcopy(base_event)
    ev_with_text["event_id"] = str(uuid.uuid4())
    ev_with_text["type"] = "utterance.final"
    ev_with_text["payload"] = {"text": "ある発話"}
    await append_event(ev_with_text)

    ev_no_text = copy.deepcopy(base_event)
    ev_no_text["event_id"] = str(uuid.uuid4())
    ev_no_text["type"] = "utterance.final"
    # 注: 正直なところ utterance.final は text を持つはずなので、
    # 現実的なデータ形状ではない。しかし防御的にテストする
    ev_no_text["payload"] = {"confidence": 0.9, "text": ""}
    await append_event(ev_no_text)

    fake_vec = [0.0] * get_embedding_dim()
    captured_texts: list[list[str]] = []

    async def mock_embed(texts, **kwargs):
        captured_texts.append(texts)
        return [fake_vec for _ in texts]

    monkeypatch.setattr("coral_chronicle.embedder.embed_batch_voyage", mock_embed)

    await _process_batch([ev_with_text["event_id"], ev_no_text["event_id"]])

    # ev_with_text のテキストだけが Voyage に渡っている
    assert len(captured_texts) == 1
    assert captured_texts[0] == ["ある発話"]


# ═══════════════════════════════════════════════════════════════════
# TD-5: _fetch_texts_for_batch が llm.final JSON から response を抽出
# ═══════════════════════════════════════════════════════════════════


@pytest.mark.asyncio
async def test_process_batch_extracts_json_response(base_event, monkeypatch):
    """llm.final の payload.text が JSON なら response フィールドだけを embed に渡す。"""
    import json as _json

    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["type"] = "llm.final"
    ev["payload"] = {
        "text": _json.dumps({
            "emotion": {"happy": 72},
            "speed": 96,
            "response": "抽出されるべきテキスト",
        }),
        "model": "dummy-1.0",
    }
    await append_event(ev)

    fake_vec = [0.1] * get_embedding_dim()
    captured_texts: list[list[str]] = []

    async def mock_embed(texts, **kwargs):
        captured_texts.append(texts)
        return [fake_vec for _ in texts]

    monkeypatch.setattr("coral_chronicle.embedder.embed_batch_voyage", mock_embed)

    await _process_batch([ev["event_id"]])

    assert len(captured_texts) == 1
    # JSON 全体ではなく response フィールドだけが渡される
    assert captured_texts[0] == ["抽出されるべきテキスト"]
