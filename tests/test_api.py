"""
tests/test_api.py — HTTP エンドポイントの結合テスト
"""

import asyncio
import contextlib
import copy
import json
import logging
import os
import sqlite3
import stat
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
import pytest_asyncio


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


# ═══════════════════════════════════════════════════════════════════
# L2 全 4 イベント型の保存検証 (Sprint Axis B Block 4 / CR-A)
# ═══════════════════════════════════════════════════════════════════


async def test_bubble_update_appears_in_timeline(client, base_event):
    """bubble.update 型イベントが保存され、GET /timeline で取得できる。"""
    bubble_event = copy.deepcopy(base_event)
    bubble_event["event_id"] = str(uuid.uuid4())
    bubble_event["type"] = "bubble.update"
    bubble_event["payload"] = {
        "character": "chisame",
        "step": "thinking",
        "text": "考え中……",
    }

    resp_post = await client.post("/events", json=bubble_event)
    assert resp_post.status_code == 201

    resp_get = await client.get(
        "/timeline",
        params={"stream_id": base_event["stream_id"], "types": "bubble.update"},
    )
    assert resp_get.status_code == 200
    body = resp_get.json()
    assert body["total"] == 1
    evt = body["events"][0]
    assert evt["type"] == "bubble.update"
    assert evt["payload"]["character"] == "chisame"
    assert evt["payload"]["step"] == "thinking"
    assert evt["payload"]["text"] == "考え中……"


async def test_all_l2_event_types_persisted(client, base_event):
    """L2 が発行する 4 型 (utterance.final / llm.final / tts.done / bubble.update)
    が連続して保存され、stream_idx 0/1/2/3 の順に取得できる。"""
    event_types_and_payloads = [
        ("utterance.final", {"text": "ミミ様、今日の天気は？", "lang": "ja-JP", "confidence": 0.95, "duration_ms": 2000}),
        ("llm.final", {"text": "東京は晴れですわ。", "model": "gpt-5.4", "latency_ms": 1200}),
        ("tts.done", {"text": "東京は晴れですわ。", "duration_ms": 1800, "voice": "Asumi Ririse", "speaker": "mimi"}),
        ("bubble.update", {"character": "mimi", "step": "done", "text": "お答えしました！"}),
    ]

    for event_type, payload in event_types_and_payloads:
        ev = copy.deepcopy(base_event)
        ev["event_id"] = str(uuid.uuid4())
        ev["type"] = event_type
        ev["payload"] = payload
        resp = await client.post("/events", json=ev)
        assert resp.status_code == 201, f"{event_type} の保存に失敗: {resp.json()}"

    resp = await client.get("/timeline", params={"stream_id": base_event["stream_id"]})
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 4
    events = body["events"]

    # stream_idx が 0/1/2/3 の順
    for i, evt in enumerate(events):
        assert evt["stream_idx"] == i

    # type が投入順に一致
    assert events[0]["type"] == "utterance.final"
    assert events[1]["type"] == "llm.final"
    assert events[2]["type"] == "tts.done"
    assert events[3]["type"] == "bubble.update"


# ═══════════════════════════════════════════════════════════════════
# GET /retrieve (Sprint Axis B Block 4 / CR-D)
# ═══════════════════════════════════════════════════════════════════


async def _post_l2_like_events(client, base_event):
    """/retrieve テスト用: L2 相当の 4 型イベントを 2 セッション分投入する。

    - utterance/llm が各 2 件、tts/bubble が各 2 件 → 計 8 件。
    - payload.text の内容で LIKE 検索の効きを検証できるようにする。
    """
    events_to_post = [
        ("utterance.final", "ミミ様、今日の東京の天気を教えてください"),
        ("llm.final", "東京は晴れですわ、ミミにお任せくださいませ"),
        ("tts.done", "東京は晴れですわ、ミミにお任せくださいませ"),
        ("bubble.update", None),  # payload が text を持たない
        ("utterance.final", "ちさめさん、大阪の天気はどう？"),
        ("llm.final", "大阪は雨が降っていますね"),
        ("tts.done", "大阪は雨が降っていますね"),
        ("bubble.update", None),
    ]

    for i, (event_type, text) in enumerate(events_to_post):
        ev = copy.deepcopy(base_event)
        ev["event_id"] = str(uuid.uuid4())
        ev["type"] = event_type
        if event_type == "bubble.update":
            ev["payload"] = {"character": "mimi", "step": "thinking", "text": "考え中"}
        else:
            ev["payload"] = {"text": text, "lang": "ja-JP"}
        resp = await client.post("/events", json=ev)
        assert resp.status_code == 201, f"投入失敗 {i}: {resp.json()}"


async def test_retrieve_returns_matching_events(client, base_event):
    """基本検索: '東京' を含む utterance/llm がヒットする。"""
    await _post_l2_like_events(client, base_event)

    resp = await client.get("/retrieve", params={"q": "東京"})
    assert resp.status_code == 200
    body = resp.json()

    assert "results" in body
    assert "elapsed_ms" in body
    assert body["timed_out"] is False
    # 東京 は utterance (1 件) + llm (1 件) = 2 件
    assert len(body["results"]) == 2
    for result in body["results"]:
        assert "東京" in result["excerpt"]
        assert result["type"] in ("utterance.final", "llm.final")
        assert result["score"] == 1.0


async def test_retrieve_filters_by_type(client, base_event):
    """utterance.final と llm.final のみが対象。tts.done/bubble.update は返らない。"""
    await _post_l2_like_events(client, base_event)

    # tts.done の payload には '東京は晴れですわ...' が含まれるが /retrieve は返さない
    resp = await client.get("/retrieve", params={"q": "晴れですわ"})
    assert resp.status_code == 200
    results = resp.json()["results"]

    # llm.final のみヒットする (tts.done は同じテキストを持つが対象外)
    assert len(results) == 1
    assert results[0]["type"] == "llm.final"

    # bubble.update の payload.text='考え中' は対象外
    resp2 = await client.get("/retrieve", params={"q": "考え中"})
    assert resp2.status_code == 200
    assert resp2.json()["results"] == []


async def test_retrieve_stream_id_filter(client, base_event):
    """stream_id で絞り込むと、他ストリームのイベントは返らない。"""
    await _post_l2_like_events(client, base_event)

    # 別ストリームのイベントを投入
    other_ev = copy.deepcopy(base_event)
    other_ev["event_id"] = str(uuid.uuid4())
    other_ev["stream_id"] = "other-stream"
    other_ev["type"] = "utterance.final"
    other_ev["payload"] = {"text": "東京タワーはどこ？", "lang": "ja-JP"}
    await client.post("/events", json=other_ev)

    # stream_id 指定なしだと両方ヒット
    resp_no_filter = await client.get("/retrieve", params={"q": "東京"})
    assert len(resp_no_filter.json()["results"]) == 3

    # stream_id=base でフィルタ
    resp_filter = await client.get(
        "/retrieve",
        params={"q": "東京", "stream_id": base_event["stream_id"]},
    )
    results = resp_filter.json()["results"]
    assert len(results) == 2
    for r in results:
        assert r["stream_id"] == base_event["stream_id"]


async def test_retrieve_k_limit(client, base_event):
    """k パラメータで件数を絞れる。"""
    await _post_l2_like_events(client, base_event)

    # '天気' は utterance 2 件 + llm 0 件 = 2 件ヒットのはず
    resp_all = await client.get("/retrieve", params={"q": "天気"})
    assert len(resp_all.json()["results"]) == 2

    # k=1 で 1 件に絞る
    resp_limit = await client.get("/retrieve", params={"q": "天気", "k": 1})
    assert len(resp_limit.json()["results"]) == 1


async def test_retrieve_empty_q_returns_422(client, base_event):
    """空クエリは FastAPI のバリデーションで 422。"""
    # FastAPI の Query(min_length=1) が 422 を返す
    resp = await client.get("/retrieve", params={"q": ""})
    assert resp.status_code == 422


async def test_retrieve_no_q_returns_422(client, base_event):
    """q パラメータ未指定は 422。"""
    resp = await client.get("/retrieve")
    assert resp.status_code == 422


# ═══════════════════════════════════════════════════════════════════
# GET /retrieve exclude_event_ids (Block 5 / Phase 1)
# ═══════════════════════════════════════════════════════════════════


async def test_retrieve_excludes_specified_event_ids(client, base_event):
    """exclude_event_ids で指定した event_id は結果に含まれない。"""
    # 同じクエリにヒットする 2 件を投入
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["type"] = "utterance.final"
    ev1["payload"] = {"text": "ミミ様、今日の天気を教えて", "lang": "ja-JP"}
    await client.post("/events", json=ev1)

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["type"] = "llm.final"
    ev2["payload"] = {"text": "ミミより: 今日の天気は晴れです", "lang": "ja-JP"}
    await client.post("/events", json=ev2)

    # まず exclude なしで 2 件返ることを確認
    resp_all = await client.get("/retrieve", params={"q": "天気"})
    assert len(resp_all.json()["results"]) == 2

    # ev1 を exclude すると 1 件だけ
    resp_ex = await client.get(
        "/retrieve",
        params={"q": "天気", "exclude_event_ids": ev1["event_id"]},
    )
    results = resp_ex.json()["results"]
    assert len(results) == 1
    assert results[0]["event_id"] == ev2["event_id"]


async def test_retrieve_exclude_empty_string_ignored(client, base_event):
    """exclude_event_ids='' (空文字列) は exclude 無しと同等。"""
    await _post_l2_like_events(client, base_event)

    resp_no_exclude = await client.get("/retrieve", params={"q": "東京"})
    resp_empty = await client.get(
        "/retrieve", params={"q": "東京", "exclude_event_ids": ""}
    )
    resp_whitespace = await client.get(
        "/retrieve", params={"q": "東京", "exclude_event_ids": "  , ,  "}
    )

    assert resp_no_exclude.status_code == 200
    assert resp_empty.status_code == 200
    assert resp_whitespace.status_code == 200

    assert (
        len(resp_no_exclude.json()["results"])
        == len(resp_empty.json()["results"])
        == len(resp_whitespace.json()["results"])
    )


# ═══════════════════════════════════════════════════════════════════
# GET /retrieve/recent (Block 5 / Phase 1)
# ═══════════════════════════════════════════════════════════════════


async def test_retrieve_recent_returns_stream_events(client, base_event):
    """基本動作: 同一 stream の utterance/llm を stream_idx DESC で返す。"""
    await _post_l2_like_events(client, base_event)

    resp = await client.get(
        "/retrieve/recent",
        params={"stream_id": base_event["stream_id"]},
    )
    assert resp.status_code == 200
    body = resp.json()

    assert "results" in body
    assert "elapsed_ms" in body
    assert body["timed_out"] is False

    # _post_l2_like_events で投入したのは utterance 2, llm 2, tts 2, bubble 2 = 8 件
    # そのうち utterance + llm = 4 件が recent の対象
    results = body["results"]
    assert len(results) == 4
    for r in results:
        assert r["type"] in ("utterance.final", "llm.final")
        assert r["stream_id"] == base_event["stream_id"]
        assert r["score"] == 1.0

    # 新しい順 (stream_idx DESC) で並んでいる
    # _post_l2_like_events の投入順:
    #   utterance(0) → llm(1) → tts(2) → bubble(3) → utterance(4) → llm(5) → tts(6) → bubble(7)
    # recent 対象は index 0, 1, 4, 5 なので DESC 順は 5, 4, 1, 0
    # つまり 「大阪 の llm → 大阪 の utterance → 東京 の llm → 東京 の utterance」 が返る
    assert "大阪は雨" in results[0]["excerpt"]  # llm #5
    assert "大阪の天気" in results[1]["excerpt"]  # utterance #4
    assert "東京は晴れ" in results[2]["excerpt"]  # llm #1
    assert "東京の天気" in results[3]["excerpt"]  # utterance #0


async def test_retrieve_recent_filters_by_type(client, base_event):
    """tts.done と bubble.update は返らない (utterance.final + llm.final のみ)。"""
    await _post_l2_like_events(client, base_event)

    resp = await client.get(
        "/retrieve/recent",
        params={"stream_id": base_event["stream_id"], "k": 20},
    )
    results = resp.json()["results"]

    types = {r["type"] for r in results}
    assert types == {"utterance.final", "llm.final"}
    assert "tts.done" not in types
    assert "bubble.update" not in types


async def test_retrieve_recent_without_stream_id_returns_global(client, base_event):
    """
    stream_id 未指定時: 全ストリーム横断で直近 N 件を返す (セッションまたぎメモリ)。

    Block 5 で stream_id を任意化。新しい run_loop セッションでも過去セッションの
    会話を参照できるようにするため、global scope をサポートする。
    """
    # 2 つの異なる stream_id にイベントを投入
    ev1 = copy.deepcopy(base_event)
    ev1["event_id"] = str(uuid.uuid4())
    ev1["stream_id"] = "stream-A"
    ev1["type"] = "utterance.final"
    ev1["ts"] = "2026-04-11T10:00:00Z"
    ev1["payload"] = {"text": "stream A の発話", "lang": "ja-JP"}
    await client.post("/events", json=ev1)

    ev2 = copy.deepcopy(base_event)
    ev2["event_id"] = str(uuid.uuid4())
    ev2["stream_id"] = "stream-B"
    ev2["type"] = "llm.final"
    ev2["ts"] = "2026-04-11T11:00:00Z"  # ev1 より新しい
    ev2["payload"] = {"text": "stream B の応答", "model": "test"}
    await client.post("/events", json=ev2)

    # stream_id 未指定で /retrieve/recent を呼ぶ
    resp = await client.get("/retrieve/recent", params={"k": 10})
    assert resp.status_code == 200
    body = resp.json()

    # 両ストリームのイベントが取得できる
    assert len(body["results"]) == 2
    stream_ids = {r["stream_id"] for r in body["results"]}
    assert stream_ids == {"stream-A", "stream-B"}

    # ts DESC 順: ev2 (11:00) が ev1 (10:00) より先に来る
    assert body["results"][0]["stream_id"] == "stream-B"
    assert body["results"][1]["stream_id"] == "stream-A"


async def test_retrieve_recent_global_scope_respects_type_filter(client, base_event):
    """stream_id 未指定 (global) でも type フィルタは有効 (utterance.final/llm.final のみ)。"""
    events_to_post = [
        ("utterance.final", {"text": "発話 1", "lang": "ja-JP"}),
        ("llm.final", {"text": "応答 1", "model": "test"}),
        ("tts.done", {"text": "発話 1", "duration_ms": 1000}),
        ("bubble.update", {"character": "mimi", "step": "done", "text": "..."}),
    ]

    # 全て違う stream_id で投入
    for i, (event_type, payload) in enumerate(events_to_post):
        ev = copy.deepcopy(base_event)
        ev["event_id"] = str(uuid.uuid4())
        ev["stream_id"] = f"global-test-stream-{i}"
        ev["type"] = event_type
        ev["payload"] = payload
        resp = await client.post("/events", json=ev)
        assert resp.status_code == 201

    # global scope で retrieve
    resp = await client.get("/retrieve/recent", params={"k": 10})
    assert resp.status_code == 200
    results = resp.json()["results"]

    types = {r["type"] for r in results}
    # utterance.final + llm.final のみ (tts.done / bubble.update は除外)
    assert types == {"utterance.final", "llm.final"}


async def test_retrieve_recent_empty_stream_returns_empty_list(client, base_event):
    """該当 stream が空なら空配列を返す (200)。"""
    resp = await client.get(
        "/retrieve/recent",
        params={"stream_id": "nonexistent-stream"},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["results"] == []
    assert body["timed_out"] is False


async def test_retrieve_recent_exclude_event_ids(client, base_event):
    """exclude_event_ids で現ターンの event_id を除外できる (ナルシシスティック RAG 防止)。"""
    await _post_l2_like_events(client, base_event)

    # まず exclude なしで 4 件返ることを確認
    resp_all = await client.get(
        "/retrieve/recent",
        params={"stream_id": base_event["stream_id"], "k": 20},
    )
    all_ids = [r["event_id"] for r in resp_all.json()["results"]]
    assert len(all_ids) == 4

    # 最新の 2 件 (llm #5 と utterance #4) を exclude
    exclude_ids = all_ids[:2]
    resp_ex = await client.get(
        "/retrieve/recent",
        params={
            "stream_id": base_event["stream_id"],
            "k": 20,
            "exclude_event_ids": ",".join(exclude_ids),
        },
    )
    remaining = [r["event_id"] for r in resp_ex.json()["results"]]
    assert len(remaining) == 2
    assert all(eid not in exclude_ids for eid in remaining)


async def test_retrieve_recent_k_limit(client, base_event):
    """k パラメータで件数を絞れる。"""
    await _post_l2_like_events(client, base_event)

    # k=2 で 2 件 (最新 2 件のみ)
    resp = await client.get(
        "/retrieve/recent",
        params={"stream_id": base_event["stream_id"], "k": 2},
    )
    results = resp.json()["results"]
    assert len(results) == 2
    # 最新の 2 件は大阪の llm と utterance
    assert "大阪" in results[0]["excerpt"]
    assert "大阪" in results[1]["excerpt"]


# ═══════════════════════════════════════════════════════════════════
# GET /retrieve — Sprint Axis C (v0.2) semantic search + LIKE fallback
# ═══════════════════════════════════════════════════════════════════


async def test_retrieve_fallback_to_like_when_voyage_unset(client, base_event):
    """
    conftest の autouse で VOYAGE_API_KEY="" が設定されているため、
    /retrieve は自動的に LIKE fallback に降格する (既存テストもこの経路で pass している)。
    search_mode="like" が返ることを確認する。
    """
    await _post_l2_like_events(client, base_event)

    resp = await client.get("/retrieve", params={"q": "東京"})
    assert resp.status_code == 200
    body = resp.json()

    # fallback 経路であることを確認
    assert body["search_mode"] == "like"
    # LIKE 検索の結果 (既存テストと同じ)
    assert len(body["results"]) == 2
    for r in body["results"]:
        assert "東京" in r["excerpt"]
        assert r["score"] == 1.0


async def test_retrieve_semantic_path_uses_embeddings(
    client, base_event, monkeypatch
):
    """
    Voyage API をモックし、embeddings テーブルに事前投入したベクトルで
    semantic 検索が通ることを検証する。
    """
    from coral_chronicle import api as api_module
    from coral_chronicle.db import get_embedding_dim, insert_embedding

    # 1) raw_events に 2 件投入
    ev_close = copy.deepcopy(base_event)
    ev_close["event_id"] = str(uuid.uuid4())
    ev_close["type"] = "utterance.final"
    ev_close["payload"] = {"text": "近いほうの発話", "lang": "ja-JP"}
    await client.post("/events", json=ev_close)

    ev_far = copy.deepcopy(base_event)
    ev_far["event_id"] = str(uuid.uuid4())
    ev_far["type"] = "llm.final"
    ev_far["payload"] = {"text": "遠いほうの応答", "lang": "ja-JP"}
    await client.post("/events", json=ev_far)

    # 2) 事前に embeddings を入れる (Voyage を通さず直接)
    dim = get_embedding_dim()
    vec_close = [1.0] + [0.0] * (dim - 1)
    vec_far = [0.0, 1.0] + [0.0] * (dim - 2)
    await insert_embedding(ev_close["event_id"], vec_close)
    await insert_embedding(ev_far["event_id"], vec_far)

    # 3) Voyage をモック: クエリは vec_close に近い方向へ
    async def mock_embed(texts, **kwargs):
        return [vec_close for _ in texts]

    monkeypatch.setattr(api_module, "embed_batch_voyage", mock_embed)

    # 4) /retrieve 呼び出し
    resp = await client.get("/retrieve", params={"q": "近い発話を探して", "k": 2})
    assert resp.status_code == 200
    body = resp.json()

    # semantic 経路が通っている
    assert body["search_mode"] == "semantic"
    assert len(body["results"]) == 2

    # vec_close に近い ev_close が先頭
    assert body["results"][0]["event_id"] == ev_close["event_id"]
    assert body["results"][1]["event_id"] == ev_far["event_id"]
    # スコアが 1.0 ではない (距離ベース)
    assert body["results"][0]["score"] > body["results"][1]["score"]


async def test_retrieve_semantic_zero_falls_back_to_like(
    client, base_event, monkeypatch
):
    """
    semantic 検索が 0 件を返した場合 (embeddings 未生成など) は LIKE fallback に
    切り替わる。バックフィル未完了の実運用シナリオを再現する。
    """
    from coral_chronicle import api as api_module
    from coral_chronicle.db import get_embedding_dim

    await _post_l2_like_events(client, base_event)

    # embeddings テーブルは空のまま (insert_embedding を呼ばない)
    # semantic は 0 件 → fallback
    async def mock_embed(texts, **kwargs):
        return [[0.5] * get_embedding_dim() for _ in texts]

    monkeypatch.setattr(api_module, "embed_batch_voyage", mock_embed)

    resp = await client.get("/retrieve", params={"q": "東京"})
    assert resp.status_code == 200
    body = resp.json()

    # semantic が 0 件だったので LIKE に fallback
    assert body["search_mode"] == "like"
    assert len(body["results"]) == 2  # LIKE がヒットする
    for r in body["results"]:
        assert r["score"] == 1.0
        assert "東京" in r["excerpt"]


async def test_retrieve_voyage_error_falls_back_to_like(
    client, base_event, monkeypatch
):
    """Voyage API が VoyageEmbeddingError を投げたら LIKE fallback に降格する。"""
    from coral_chronicle import api as api_module
    from coral_chronicle.embedder_client import VoyageEmbeddingError

    await _post_l2_like_events(client, base_event)

    async def mock_embed(texts, **kwargs):
        raise VoyageEmbeddingError("simulated Voyage outage")

    monkeypatch.setattr(api_module, "embed_batch_voyage", mock_embed)

    resp = await client.get("/retrieve", params={"q": "東京"})
    assert resp.status_code == 200
    body = resp.json()

    # fallback 経路
    assert body["search_mode"] == "like"
    assert len(body["results"]) == 2
    for r in body["results"]:
        assert "東京" in r["excerpt"]


async def test_retrieve_recent_search_mode_field(client, base_event):
    """/retrieve/recent は search_mode='recent' を返す (v0.2 契約で追加)。"""
    await _post_l2_like_events(client, base_event)

    resp = await client.get(
        "/retrieve/recent",
        params={"stream_id": base_event["stream_id"]},
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body.get("search_mode") == "recent"


# ═══════════════════════════════════════════════════════════════════
# GET /health
# ═══════════════════════════════════════════════════════════════════
#
# consumer のタスクと時計をテストから置く。lifespan を通さないので consume_loop は動かず、
# Redis へは接続しない。時計を差し替えるので、sleep せずに「10 秒経った」状態を作れる。

_HEALTH_NOW = 1000.0
# 親シェルの REDIS_STREAM_KEY に左右されないよう、テストの値を立てて比べる
_HEALTH_STREAM = "aibyss:events-health-test"


@pytest.fixture
def health_state(monkeypatch):
    """consumer を動かす構成にして、タスクと最後の読み取りを置く関数を返す。

    REDIS_URL は閉じたポートを指す文字列で、ここでは接続に使わない。
    関数を呼ばなければ、タスクが起動せず一度も読めていない状態のままになる。
    """
    from coral_chronicle import bus
    from coral_chronicle.main import app

    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6")
    monkeypatch.setenv("REDIS_STREAM_KEY", _HEALTH_STREAM)
    monkeypatch.setattr(bus, "_monotonic", lambda: _HEALTH_NOW)
    monkeypatch.setattr(bus, "_last_progress_at", None)
    monkeypatch.setattr(bus, "_append_failures", 0)

    def place(task: asyncio.Task, last_read_age: float | None) -> None:
        """task を consumer として置き、last_read_age 秒前に読めたことにする（None は未読）。"""
        monkeypatch.setattr(app.state, "consumer_task", task, raising=False)
        if last_read_age is not None:
            monkeypatch.setattr(bus, "_last_progress_at", _HEALTH_NOW - last_read_age)

    return place


@pytest_asyncio.fixture
async def alive_consumer_task():
    """生きている consumer の代役。cancel されるまで待ち続ける。"""
    task = asyncio.create_task(asyncio.Event().wait())
    yield task
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def _finished_task(exc: Exception | None) -> asyncio.Task:
    """終了済みのタスクを返す。exc を渡すと、その例外で落ちたタスクになる。"""

    async def body() -> None:
        if exc is not None:
            raise exc

    task = asyncio.create_task(body())
    await asyncio.wait([task])
    if exc is not None:
        task.exception()  # 取り出し済みにして、GC 時の "never retrieved" 警告を防ぐ
    return task


async def test_health_disabled_when_redis_url_empty(client, monkeypatch):
    """REDIS_URL が空なら consumer を動かさない構成なので、タスクがなくても 200 disabled。"""
    # conftest が REDIS_URL を空にしている
    monkeypatch.setenv("REDIS_STREAM_KEY", _HEALTH_STREAM)

    resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {"status": "disabled", "stream": _HEALTH_STREAM}


async def test_health_reports_default_stream_when_key_is_unset(client, monkeypatch):
    """REDIS_STREAM_KEY がなければ、consumer が読む既定のストリーム名を返す。"""
    monkeypatch.delenv("REDIS_STREAM_KEY", raising=False)

    resp = await client.get("/health")

    assert resp.json()["stream"] == "aibyss:events"


async def test_health_ok_when_task_alive_and_read_is_fresh(
    client, health_state, alive_consumer_task
):
    """タスクが生きていて読み取りが新しければ 200 ok と経過秒数を返す。"""
    health_state(alive_consumer_task, last_read_age=3.5)

    resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "stream": _HEALTH_STREAM, "last_read_age_sec": 3.5}


async def test_health_ok_at_exactly_stale_limit(client, health_state, alive_consumer_task):
    """ちょうど 10 秒はまだ ok（10 秒を超えたら古いとみなす）。"""
    health_state(alive_consumer_task, last_read_age=10.0)

    resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json() == {"status": "ok", "stream": _HEALTH_STREAM, "last_read_age_sec": 10.0}


async def test_health_503_when_task_alive_but_read_is_stale(
    client, health_state, alive_consumer_task
):
    """タスクが生きていても Redis 不通で読めなければ（時刻が古ければ）503 consumer_stale。"""
    health_state(alive_consumer_task, last_read_age=10.5)

    resp = await client.get("/health")

    assert resp.status_code == 503
    assert resp.json() == {
        "status": "degraded",
        "stream": _HEALTH_STREAM,
        "reason": "consumer_stale",
        "last_read_age_sec": 10.5,
    }


async def test_health_503_when_task_alive_but_never_read(
    client, health_state, alive_consumer_task
):
    """一度も読めていなければ 503 consumer_stale で、経過秒数は null。"""
    health_state(alive_consumer_task, last_read_age=None)

    resp = await client.get("/health")

    assert resp.status_code == 503
    assert resp.json() == {
        "status": "degraded",
        "stream": _HEALTH_STREAM,
        "reason": "consumer_stale",
        "last_read_age_sec": None,
    }


@pytest.mark.parametrize(
    "exc",
    [pytest.param(None, id="returned"), pytest.param(RuntimeError("simulated"), id="crashed")],
)
async def test_health_503_when_task_finished(client, health_state, exc):
    """タスクが終わっていれば、読み取りが新しくても 503 consumer_stopped。

    鮮度だけを見ると、落ちた直後の 10 秒間は ok と答えてしまう。
    """
    health_state(await _finished_task(exc), last_read_age=1.0)

    resp = await client.get("/health")

    assert resp.status_code == 503
    assert resp.json() == {
        "status": "degraded",
        "stream": _HEALTH_STREAM,
        "reason": "consumer_stopped",
        "last_read_age_sec": 1.0,
    }


async def test_health_503_when_task_never_started(client, health_state):
    """タスクが一度も起動していなければ 503 consumer_stopped で、経過秒数は null。"""
    resp = await client.get("/health")

    assert resp.status_code == 503
    assert resp.json() == {
        "status": "degraded",
        "stream": _HEALTH_STREAM,
        "reason": "consumer_stopped",
        "last_read_age_sec": None,
    }


async def test_health_503_when_append_keeps_failing(
    client, health_state, alive_consumer_task, monkeypatch
):
    """読み取りが新しくても、append_event が失敗し続けていれば 503 append_failing。"""
    from coral_chronicle import bus

    health_state(alive_consumer_task, last_read_age=1.0)
    monkeypatch.setattr(bus, "_append_failures", bus.APPEND_FAILING_AFTER)

    resp = await client.get("/health")

    assert resp.status_code == 503
    assert resp.json() == {
        "status": "degraded",
        "stream": _HEALTH_STREAM,
        "reason": "append_failing",
        "last_read_age_sec": 1.0,
    }


async def test_health_ok_below_append_failing_threshold(
    client, health_state, alive_consumer_task, monkeypatch
):
    """失敗がしきい値に届くまでは、一時的な揺れとみなして 200 のまま。"""
    from coral_chronicle import bus

    health_state(alive_consumer_task, last_read_age=1.0)
    monkeypatch.setattr(bus, "_append_failures", bus.APPEND_FAILING_AFTER - 1)

    resp = await client.get("/health")

    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


@pytest.mark.parametrize(
    ("finished", "last_read_age", "reason"),
    [
        pytest.param(True, 1.0, "consumer_stopped", id="stopped_over_append_failing"),
        pytest.param(True, 10.5, "consumer_stopped", id="stopped_over_stale"),
        pytest.param(False, 10.5, "consumer_stale", id="stale_over_append_failing"),
        pytest.param(False, None, "consumer_stale", id="never_read_over_append_failing"),
    ],
)
async def test_health_reason_prefers_consumer_state_over_append_failing(
    client, health_state, alive_consumer_task, monkeypatch, finished, last_read_age, reason
):
    """順序は consumer_stopped > consumer_stale > append_failing。

    WHY: consumer が止まっているなら、書き込みの失敗を直しても記録は再開しない。
    先に直すべき原因を reason で返す。
    """
    from coral_chronicle import bus

    task = await _finished_task(None) if finished else alive_consumer_task
    health_state(task, last_read_age=last_read_age)
    monkeypatch.setattr(bus, "_append_failures", bus.APPEND_FAILING_AFTER)

    resp = await client.get("/health")

    assert resp.status_code == 503
    assert resp.json()["reason"] == reason


async def test_health_follows_append_failures_through_process_message(
    client, health_state, alive_consumer_task, base_event
):
    """本物の _process_message が数えた失敗で 503 になり、consumer が次に処理した append が返るまで残る。

    カウンタの置き場と /health のつなぎ込みが切れると、値を直接置く上のテストは緑のままになる。
    """
    from coral_chronicle import bus

    health_state(alive_consumer_task, last_read_age=1.0)

    async def process_one(append: AsyncMock) -> None:
        """append_event を append に差し替えて 1 件処理する。"""
        with patch.object(bus, "append_event", new=append):
            await bus._process_message(
                client=AsyncMock(),
                stream=_HEALTH_STREAM,
                group="cg-c2",
                consumer="test-consumer",
                msg_id=b"1-0",
                fields={b"event": json.dumps(base_event).encode("utf-8")},
            )

    for _ in range(3):
        await process_one(AsyncMock(side_effect=OSError("disk full")))

    resp_failing = await client.get("/health")
    # 新着がないあいだは、失敗の原因が消えていても戻らない
    resp_no_new_event = await client.get("/health")

    await process_one(
        AsyncMock(
            return_value={
                "inserted": True,
                "event_id": base_event["event_id"],
                "stream_id": base_event["stream_id"],
                "stream_idx": 0,
            }
        )
    )
    resp_recovered = await client.get("/health")

    assert resp_failing.status_code == 503
    assert resp_failing.json()["reason"] == "append_failing"
    assert resp_no_new_event.status_code == 503
    assert resp_recovered.status_code == 200
    assert resp_recovered.json()["status"] == "ok"


async def test_post_event_does_not_clear_append_failing(
    client, health_state, alive_consumer_task, readable_schema, monkeypatch, base_event
):
    """POST /events の成功では append_failing は消えない（README の説明どおり）。

    WHY: 消すと、確かめるために正史へイベントを入れることを勧める形になる。consumer が書けることの証明でもない。
    """
    from coral_chronicle import bus

    health_state(alive_consumer_task, last_read_age=1.0)
    monkeypatch.setattr(bus, "_append_failures", bus.APPEND_FAILING_AFTER)

    resp_post = await client.post("/events", json=base_event)
    resp_health = await client.get("/health")

    assert resp_post.status_code == 201
    assert resp_health.status_code == 503
    assert resp_health.json()["reason"] == "append_failing"


async def test_health_does_not_say_stale_while_a_failing_append_is_retried(
    client, health_state, alive_consumer_task, monkeypatch, base_event
):
    """保存が DB のロックで長引き、同じ 1 件を読み直し続けても、consumer_stale とは言わず append_failing を返す。

    WHY: 失敗する append は 1 件に数秒かかり、その後も ack せずに同じ先頭を読み直す。読み取りの時刻だけを見ると
    10 秒を超えて consumer_stale になり、案内に従って Redis を確かめることになるが、原因は DB。
    本物の consume_loop を時計の差し替えで流して確かめる。
    """
    from coral_chronicle import bus
    from coral_chronicle.db import WriteProbe

    health_state(alive_consumer_task, last_read_age=None)
    now = _HEALTH_NOW
    monkeypatch.setattr(bus, "_monotonic", lambda: now)
    # 読み直しの前の待ちは時計を進めないので、実際にも待たない
    monkeypatch.setattr(bus, "_RETRY_INITIAL_SEC", 0.0)
    monkeypatch.setattr(bus, "_RETRY_MAX_SEC", 0.0)

    async def slow_failing_append(_event: dict) -> None:
        nonlocal now
        now += 8.0
        raise OSError("database is locked")

    async def probe_locked(*_args, **_kwargs):
        # ロック中なので、5 回目でも「この 1 件の問題」とは決めつけない（隔離しない）
        return WriteProbe("locked", OSError("database is locked"))

    monkeypatch.setattr(bus, "probe_db_writable", probe_locked)

    reasons: list[str] = []
    fields = {b"event": json.dumps(base_event).encode("utf-8")}
    messages = [(f"{index}-0".encode(), fields) for index in range(5)]
    reads = 0

    async def pending_batch(**_kwargs):
        """ack していないので、読むたびに失敗した先頭からの同じ分が返る。2 回目からは、読む前の /health を控える。"""
        nonlocal reads
        reads += 1
        if reads > 1:
            body = (await client.get("/health")).json()
            reasons.append(body.get("reason", body["status"]))
        if reads > 6:
            raise asyncio.CancelledError()
        return [(_HEALTH_STREAM.encode(), messages)]

    fake_client = AsyncMock()
    fake_client.xreadgroup = pending_batch
    fake_client.xautoclaim = AsyncMock(return_value=[b"0-0", [], []])
    monkeypatch.setattr(bus.aioredis, "from_url", lambda *_args, **_kwargs: fake_client)

    with patch.object(bus, "append_event", new=slow_failing_append):
        await bus.consume_loop()

    # 失敗が 1 回、2 回のうちは ok、3 回目からは append_failing。8 秒ずつ進んでも stale にはならない
    assert reasons == ["ok", "ok", "append_failing", "append_failing", "append_failing", "append_failing"]
    # 失敗した分は ack しない（PEL に残して読み直す）
    fake_client.xack.assert_not_awaited()


@pytest.fixture
def readable_schema(tmp_path, monkeypatch):
    """lifespan の確認を通る小さなスキーマを置く。

    WHY: このテストの関心は配線で、スキーマの中身ではない。aibyss-workspace が兄弟にない
    clone でも同じ結果になるよう、実物のスキーマに頼らない。
    """
    from coral_chronicle import db

    schema_file = tmp_path / "schema.json"
    schema_file.write_text('{"type": "object"}', encoding="utf-8")
    monkeypatch.setenv("AIBYSS_SCHEMA_PATH", str(schema_file))
    # 読み直させる。読んだ小さなスキーマが他のテストへ残らないよう、monkeypatch に戻してもらう
    monkeypatch.setattr(db, "_VALIDATOR", None)
    monkeypatch.setattr(db, "_SCHEMA", None)


async def test_health_follows_consume_loop_through_lifespan(client, monkeypatch, readable_schema):
    """lifespan が起動した本物の consume_loop の読み取りで 200 になり、停止で 503 へ戻る。

    タスクの登録や時刻の更新のつなぎ込みが切れると、上のテストは緑のまま実際の /health だけが
    503 を返し続ける。Redis クライアントだけを偽物にして、起動から停止まで通しで確かめる。
    """
    from coral_chronicle import bus
    from coral_chronicle.main import app, lifespan

    second_read_started = asyncio.Event()
    read_count = 0

    async def fake_xreadgroup(**_kwargs):
        nonlocal read_count
        read_count += 1
        if read_count == 1:
            return []  # BLOCK がタイムアウトした空応答
        second_read_started.set()
        await asyncio.Event().wait()  # 2 回目は新着待ちのまま、lifespan の終了で cancel される

    fake_client = AsyncMock()
    fake_client.xreadgroup = fake_xreadgroup

    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6")
    monkeypatch.setenv("REDIS_STREAM_KEY", _HEALTH_STREAM)
    monkeypatch.setattr(bus.aioredis, "from_url", lambda *_args, **_kwargs: fake_client)
    monkeypatch.setattr(bus, "_last_progress_at", None)
    # lifespan が置くタスクを、テストの後で消してもらうための登録
    monkeypatch.setattr(app.state, "consumer_task", None, raising=False)
    # setup_logging はルートロガーを書き換えるので、他のテストへ持ち越さない
    monkeypatch.setattr("coral_chronicle.main.setup_logging", lambda: None)

    async with lifespan(app):
        await asyncio.wait_for(second_read_started.wait(), timeout=5)
        resp_running = await client.get("/health")

    resp_stopped = await client.get("/health")

    assert resp_running.status_code == 200
    assert resp_running.json()["status"] == "ok"
    assert resp_running.json()["stream"] == _HEALTH_STREAM
    assert resp_stopped.status_code == 503
    assert resp_stopped.json()["reason"] == "consumer_stopped"
    assert resp_stopped.json()["stream"] == _HEALTH_STREAM


# ═══════════════════════════════════════════════════════════════════
# lifespan: スキーマを読めない C2 は起動しない
# ═══════════════════════════════════════════════════════════════════


@pytest.fixture
def stoppable_lifespan(monkeypatch):
    """スキーマを読み直す状態で lifespan を流す準備をして、(app, lifespan) を返す。"""
    from coral_chronicle import db
    from coral_chronicle.main import app, lifespan

    # キャッシュが残っていると読み直さないので空にする。テストの後は monkeypatch が元へ戻す
    monkeypatch.setattr(db, "_VALIDATOR", None)
    monkeypatch.setattr(db, "_SCHEMA", None)
    # 起動しなかったことを確かめる目印。テストの後で元へ戻してもらう登録も兼ねる
    monkeypatch.setattr(app.state, "consumer_task", None, raising=False)
    # setup_logging はルートロガーを書き換えるので、他のテストへ持ち越さない
    monkeypatch.setattr("coral_chronicle.main.setup_logging", lambda: None)
    return app, lifespan


async def _assert_lifespan_refuses_to_start(app, lifespan) -> None:
    """lifespan が案内付きのエラーで止まり、DB も consumer も起動していないことを確かめる。"""
    with pytest.raises(RuntimeError, match="AIBYSS_SCHEMA_PATH"):
        async with lifespan(app):
            pytest.fail("スキーマが読めないのに起動した")

    assert app.state.consumer_task is None
    assert not Path(os.environ["C2_DB_PATH"]).exists()


@pytest.mark.parametrize(
    "schema_text",
    [
        pytest.param(None, id="file_missing"),
        pytest.param("{not json", id="broken_json"),
        pytest.param('{"type": 123}', id="invalid_schema"),
    ],
)
async def test_lifespan_stops_when_schema_is_unreadable(
    stoppable_lifespan, monkeypatch, tmp_path, schema_text
):
    """指定のスキーマを読めなければ、init_db の前に止まる（全件を捨てながら 200 を返さない）。"""
    schema_file = tmp_path / "schema.json"
    if schema_text is not None:
        schema_file.write_text(schema_text, encoding="utf-8")
    monkeypatch.setenv("AIBYSS_SCHEMA_PATH", str(schema_file))

    await _assert_lifespan_refuses_to_start(*stoppable_lifespan)


async def test_lifespan_stops_when_workspace_is_not_a_sibling(
    stoppable_lifespan, monkeypatch, tmp_path
):
    """AIBYSS_SCHEMA_PATH がなく兄弟に aibyss-workspace もない clone でも、案内付きで止まる。"""
    from coral_chronicle import db

    monkeypatch.delenv("AIBYSS_SCHEMA_PATH", raising=False)
    # 探索の起点を一時ディレクトリの下へ移す（parents[3] が tmp_path になる）
    monkeypatch.setattr(db, "__file__", str(tmp_path / "repo" / "src" / "pkg" / "db.py"))

    await _assert_lifespan_refuses_to_start(*stoppable_lifespan)


# ═══════════════════════════════════════════════════════════════════
# lifespan: 書けない DB の C2 は起動しない
# ═══════════════════════════════════════════════════════════════════


@pytest_asyncio.fixture
async def existing_db(stoppable_lifespan, readable_schema) -> Path:
    """スキーマを読める状態で、C2_DB_PATH に init_db 済みの DB を置いて、そのパスを返す。"""
    from coral_chronicle.db import init_db

    await init_db()
    return Path(os.environ["C2_DB_PATH"])


@pytest.fixture
def read_only_db(existing_db):
    """existing_db に読み取り専用の属性を立てて返す。テストの後は掃除で消せるように戻す。"""
    existing_db.chmod(stat.S_IREAD)
    if os.access(existing_db, os.W_OK):
        existing_db.chmod(stat.S_IWRITE | stat.S_IREAD)
        pytest.skip("読み取り専用の属性が効かない環境（root など）")
    yield existing_db
    existing_db.chmod(stat.S_IWRITE | stat.S_IREAD)


async def test_lifespan_stops_when_db_is_read_only(stoppable_lifespan, read_only_db):
    """読み取り専用の DB は動き出す前に止める。

    WHY: init_db は既存のテーブルに書かないので通る。動かすと 200 ok のまま次の 3 件を ack で失い、連続失敗の数は
    プロセスの中にしかないので、再起動すると原因が残ったまま 200 へ戻る。
    """
    app, lifespan = stoppable_lifespan
    before = read_only_db.read_bytes()

    with pytest.raises(RuntimeError, match="読み取り専用") as excinfo:
        async with lifespan(app):
            pytest.fail("読み取り専用の DB で起動した")

    assert str(read_only_db) in str(excinfo.value)
    assert app.state.consumer_task is None
    assert read_only_db.read_bytes() == before


async def test_lifespan_starts_with_a_writable_db_and_does_not_change_it(stoppable_lifespan, existing_db):
    """書ける DB は起動する。確かめる文は 0 行の更新なので、ファイルは変えない。"""
    app, lifespan = stoppable_lifespan
    before = existing_db.read_bytes()

    async with lifespan(app):
        assert app.state.consumer_task is not None

    assert existing_db.read_bytes() == before


async def test_lifespan_creates_a_new_db_and_starts(stoppable_lifespan, readable_schema):
    """DB がまだない最初の起動は、作ってから確かめるので止まらない。"""
    app, lifespan = stoppable_lifespan

    async with lifespan(app):
        assert app.state.consumer_task is not None

    assert Path(os.environ["C2_DB_PATH"]).exists()


async def test_lifespan_starts_with_a_warning_when_db_is_locked(stoppable_lifespan, existing_db, caplog):
    """ロック中は止めず、警告だけ出す。別プロセスの保守などで一時的なことがあり、続けば append_failing が知らせる。"""
    app, lifespan = stoppable_lifespan
    holder = sqlite3.connect(existing_db, isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    try:
        with caplog.at_level(logging.WARNING, logger="coral_chronicle.main"):
            async with lifespan(app):
                assert app.state.consumer_task is not None
    finally:
        holder.execute("ROLLBACK")
        holder.close()

    assert "ロック" in caplog.text
    assert str(existing_db) in caplog.text


async def test_lifespan_stops_when_db_path_is_empty(stoppable_lifespan, readable_schema, monkeypatch):
    """C2_DB_PATH= は接続ごとに別の一時 DB になり、全イベントの記録に失敗する。これも動き出す前に止める。"""
    app, lifespan = stoppable_lifespan
    monkeypatch.setenv("C2_DB_PATH", "")

    with pytest.raises(RuntimeError, match="DB に書けない"):
        async with lifespan(app):
            pytest.fail("空の C2_DB_PATH で起動した")

    assert app.state.consumer_task is None


async def test_shutdown_stops_the_deriver_even_when_the_consumer_crashed(
    stoppable_lifespan, readable_schema, monkeypatch, caplog
):
    """consumer が例外で終わっていても、終了時に deriver を止め、終了処理そのものは失敗させない。

    WHY: consumer の例外を await で受けたところで終了処理が抜けると、deriver の cancel が飛ばされ、
    uvicorn に Application shutdown failed が出る。consumer が終わったこと自体は、その時点で critical のログに残す。
    """
    import coral_chronicle.embedder as embedder_module
    import coral_chronicle.main as main_module

    app, lifespan = stoppable_lifespan

    async def crashing_consumer():
        raise RuntimeError("injected: consumer crashed")

    deriver_cancelled = asyncio.Event()

    async def endless_deriver():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            deriver_cancelled.set()
            raise

    monkeypatch.setattr(main_module, "consume_loop", crashing_consumer)
    monkeypatch.setattr(embedder_module, "deriver_loop", endless_deriver)
    monkeypatch.setenv("C2_EMBED_ENABLED", "true")

    with caplog.at_level(logging.CRITICAL, logger="coral_chronicle.main"):
        async with lifespan(app):
            # consumer が先に終わるのを待つ
            for _ in range(100):
                if app.state.consumer_task.done():
                    break
                await asyncio.sleep(0.01)

    assert deriver_cancelled.is_set(), "consumer の例外で deriver の cancel が飛ばされた"
    assert any(record.levelno == logging.CRITICAL and "consumer" in record.getMessage().lower() for record in caplog.records)
