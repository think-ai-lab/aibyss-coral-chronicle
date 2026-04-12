"""
test_reindex.py — scripts/reindex.py のユニットテスト

Voyage API はモックする。実 DB を使って backfill 動作を検証する。
"""

import copy
import sys
import uuid
from pathlib import Path

import pytest

# scripts/ を import 可能にする
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from coral_chronicle.db import append_event, get_embedding_dim, init_db  # noqa: E402


@pytest.fixture(autouse=True)
async def setup_db():
    await init_db()


async def test_fetch_candidate_batch_skips_non_searchable(base_event):
    """_fetch_candidate_batch は utterance.final / llm.final 以外を返さない。"""
    from coral_chronicle.db import _db_path
    from scripts.reindex import _fetch_candidate_batch

    # utterance.final (対象)
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"
    ev1["payload"] = {"text": "対象の発話"}
    await append_event(ev1)

    # tts.done (非対象)
    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "tts.done"
    ev2["payload"] = {"text": "非対象の TTS"}
    await append_event(ev2)

    batch = await _fetch_candidate_batch(
        db_path=_db_path(),
        model="voyage-4-large",
        force=False,
        since=None,
        batch_size=10,
        last_ts=None,
    )
    event_ids = [b[0] for b in batch]
    assert ev1["event_id"] in event_ids
    assert ev2["event_id"] not in event_ids


async def test_fetch_candidate_batch_skips_empty_text(base_event):
    """payload.text が空のイベントは対象外 (text IS NULL / ''はスキップ)。"""
    from coral_chronicle.db import _db_path
    from scripts.reindex import _fetch_candidate_batch

    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["type"] = "utterance.final"
    ev["payload"] = {"text": ""}  # 空文字
    await append_event(ev)

    batch = await _fetch_candidate_batch(
        db_path=_db_path(),
        model="voyage-4-large",
        force=False,
        since=None,
        batch_size=10,
        last_ts=None,
    )
    assert all(b[0] != ev["event_id"] for b in batch)


async def test_fetch_candidate_batch_skips_already_embedded(base_event):
    """force=False のとき、embeddings に既に model の行がある event は skip。"""
    from coral_chronicle.db import _db_path, insert_embedding
    from scripts.reindex import _fetch_candidate_batch

    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["type"] = "utterance.final"
    ev["payload"] = {"text": "埋め込み済み発話"}
    await append_event(ev)

    # 事前に embedding を入れておく
    vec = [0.1] * get_embedding_dim()
    await insert_embedding(ev["event_id"], vec, model="voyage-4-large")

    # force=False なら返らない
    batch_no_force = await _fetch_candidate_batch(
        db_path=_db_path(),
        model="voyage-4-large",
        force=False,
        since=None,
        batch_size=10,
        last_ts=None,
    )
    assert all(b[0] != ev["event_id"] for b in batch_no_force)

    # force=True なら返る
    batch_force = await _fetch_candidate_batch(
        db_path=_db_path(),
        model="voyage-4-large",
        force=True,
        since=None,
        batch_size=10,
        last_ts=None,
    )
    ids_force = [b[0] for b in batch_force]
    assert ev["event_id"] in ids_force


async def test_fetch_candidate_batch_since_filter(base_event):
    """--since 指定時、指定時刻より前の event は除外される。"""
    from coral_chronicle.db import _db_path
    from scripts.reindex import _fetch_candidate_batch

    old_ev = copy.deepcopy(base_event)
    old_ev["event_id"] = str(uuid.uuid4())
    old_ev["type"] = "utterance.final"
    old_ev["ts"] = "2026-01-01T00:00:00.000Z"
    old_ev["payload"] = {"text": "古い発話"}
    await append_event(old_ev)

    new_ev = copy.deepcopy(base_event)
    new_ev["event_id"] = str(uuid.uuid4())
    new_ev["type"] = "utterance.final"
    new_ev["ts"] = "2026-05-01T00:00:00.000Z"
    new_ev["payload"] = {"text": "新しい発話"}
    await append_event(new_ev)

    batch = await _fetch_candidate_batch(
        db_path=_db_path(),
        model="voyage-4-large",
        force=False,
        since="2026-03-01",
        batch_size=10,
        last_ts=None,
    )
    ids = [b[0] for b in batch]
    assert new_ev["event_id"] in ids
    assert old_ev["event_id"] not in ids


async def test_process_batch_stores_embeddings(base_event, monkeypatch):
    """_process_batch が Voyage モックを経由して embeddings を書き込む。"""
    import aiosqlite

    from coral_chronicle.db import _db_path
    from scripts import reindex as reindex_mod

    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["type"] = "utterance.final"
    ev["payload"] = {"text": "バックフィル発話"}
    await append_event(ev)

    fake_vec = [0.5] * get_embedding_dim()

    async def mock_embed(texts, **kwargs):
        return [fake_vec for _ in texts]

    monkeypatch.setattr(reindex_mod, "embed_batch_voyage", mock_embed)

    stored, failed = await reindex_mod._process_batch(
        batch=[(ev["event_id"], "バックフィル発話", ev["ts"])],
        model="voyage-4-large",
    )
    assert stored == 1
    assert failed == 0

    async with aiosqlite.connect(_db_path()) as db:
        cursor = await db.execute(
            "SELECT event_id FROM embeddings WHERE event_id = ?",
            (ev["event_id"],),
        )
        row = await cursor.fetchone()
        assert row is not None


async def test_fetch_candidate_batch_extracts_json_response(base_event):
    """TD-5: llm.final の JSON payload は _fetch_candidate_batch で response 抽出される。"""
    import json as _json

    from coral_chronicle.db import _db_path
    from scripts.reindex import _fetch_candidate_batch

    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["type"] = "llm.final"
    ev["payload"] = {
        "text": _json.dumps({
            "emotion": {"happy": 50},
            "response": "抽出テスト応答",
        }),
        "model": "dummy-1.0",
    }
    await append_event(ev)

    batch = await _fetch_candidate_batch(
        db_path=_db_path(),
        model="voyage-4-large",
        force=False,
        since=None,
        batch_size=10,
        last_ts=None,
    )
    # ev の text が JSON 全体ではなく response フィールドだけになっている
    matched = [b for b in batch if b[0] == ev["event_id"]]
    assert len(matched) == 1
    assert matched[0][1] == "抽出テスト応答"
