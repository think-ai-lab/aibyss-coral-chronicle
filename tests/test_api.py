"""
tests/test_api.py — HTTP エンドポイントの結合テスト
"""

import copy
import uuid


async def test_post_event_201(client, base_event):
    """POST /events で新規イベントが 201 で返る"""
    resp = await client.post("/events", json=base_event)
    assert resp.status_code == 201
    body = resp.json()
    assert body["inserted"] is True
    assert body["event_id"] == base_event["event_id"]
    assert body["stream_idx"] == 0


async def test_post_event_409_duplicate(client, base_event):
    """同一 event_id を2回送ると2回目は 409"""
    await client.post("/events", json=base_event)
    resp = await client.post("/events", json=base_event)
    assert resp.status_code == 409
    assert resp.json()["error"] == "duplicate_event_id"


async def test_post_event_400_invalid_schema(client, base_event):
    """スキーマ違反のリクエストは 400"""
    bad = copy.deepcopy(base_event)
    bad["ver"] = "9.9"
    resp = await client.post("/events", json=bad)
    assert resp.status_code == 400
    assert resp.json()["error"] == "schema_validation_failed"


async def test_get_timeline_stream_idx_asc(client, base_event):
    """GET /timeline は stream_idx ASC で返る"""
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "llm.final"

    await client.post("/events", json=ev1)
    await client.post("/events", json=ev2)

    resp = await client.get("/timeline", params={"stream_id": base_event["stream_id"]})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 2
    events = body["events"]
    assert events[0]["stream_idx"] == 0
    assert events[1]["stream_idx"] == 1
    assert events[0]["type"] == "utterance.final"
    assert events[1]["type"] == "llm.final"


async def test_get_timeline_types_filter(client, base_event):
    """GET /timeline?types= でフィルタできる"""
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "tts.done"

    await client.post("/events", json=ev1)
    await client.post("/events", json=ev2)

    resp = await client.get(
        "/timeline",
        params={"stream_id": base_event["stream_id"], "types": "tts.done"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 1
    assert body["events"][0]["type"] == "tts.done"


async def test_get_timeline_missing_stream_id(client):
    """stream_id を省略すると 422"""
    resp = await client.get("/timeline")
    assert resp.status_code == 422


async def test_timeline_payload_is_dict(client, base_event):
    """timeline の payload は JSON 文字列ではなく dict で返る"""
    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    await client.post("/events", json=ev)

    resp = await client.get("/timeline", params={"stream_id": base_event["stream_id"]})
    assert resp.status_code == 200
    payload = resp.json()["events"][0]["payload"]
    assert isinstance(payload, dict)


async def test_non_ascii_roundtrip(client, base_event):
    """日本語テキストが POST → GET /timeline で文字化けせずに返る"""
    japanese_text = "今日の天気を教えてください。晴れですか？"
    ev = copy.deepcopy(base_event)
    ev["event_id"] = str(uuid.uuid4())
    ev["payload"]["text"] = japanese_text

    resp_post = await client.post("/events", json=ev)
    assert resp_post.status_code == 201

    resp_get = await client.get("/timeline", params={"stream_id": base_event["stream_id"]})
    assert resp_get.status_code == 200
    returned_text = resp_get.json()["events"][0]["payload"]["text"]
    assert returned_text == japanese_text
