"""
tests/test_db.py — db.py の単体テスト
"""

import copy
import pytest
from coral_chronicle.db import append_event, get_timeline, init_db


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
