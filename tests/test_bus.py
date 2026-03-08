"""
tests/test_bus.py — bus.py の単体テスト（Redis 本体不要、fake client で検証）

テスト方針:
  - Redis クライアントをモックして _process_message を直接呼び出す
  - append_event は monkeypatch で差し替え（DB 操作を回避）
  - XACK が呼ばれているかを検証する
"""

import json
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest


# ─── フィクスチャ ────────────────────────────────────────────────

@pytest.fixture
def valid_event() -> dict:
    return {
        "ver": "0.1",
        "event_id": str(uuid.uuid4()),
        "ts": "2026-03-08T10:00:00.000Z",
        "stream_id": "stream-bus-test",
        "session_id": "sess-bus-001",
        "trace_id": "trace-bus-001",
        "type": "utterance.final",
        "source": "lab-lounge",
        "payload": {"text": "bus test", "lang": "ja-JP", "confidence": 0.9, "duration_ms": 500},
    }


@pytest.fixture
def fake_redis_client():
    """xack のみを持つ最小 fake Redis クライアント"""
    client = AsyncMock()
    client.xack = AsyncMock(return_value=1)
    return client


def _make_fields(event: dict) -> dict[bytes, bytes]:
    """Redis Streams 規約: フィールド名 'event'、値は JSON 文字列"""
    return {b"event": json.dumps(event, ensure_ascii=False).encode("utf-8")}


# ─── テスト ───────────────────────────────────────────────────────

async def test_process_message_valid_insert(fake_redis_client, valid_event):
    """valid メッセージを処理すると append_event が呼ばれ XACK される"""
    from coral_chronicle import bus

    inserted_result = {
        "inserted": True,
        "event_id": valid_event["event_id"],
        "stream_id": valid_event["stream_id"],
        "stream_idx": 0,
    }

    with patch.object(bus, "append_event", new=AsyncMock(return_value=inserted_result)) as mock_append:
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"1-0",
            fields=_make_fields(valid_event),
        )

    mock_append.assert_awaited_once()
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"1-0")


async def test_process_message_duplicate_also_xack(fake_redis_client, valid_event):
    """duplicate event でも XACK が呼ばれる"""
    from coral_chronicle import bus

    dup_result = {
        "inserted": False,
        "event_id": valid_event["event_id"],
        "stream_id": valid_event["stream_id"],
        "stream_idx": None,
    }

    with patch.object(bus, "append_event", new=AsyncMock(return_value=dup_result)):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"2-0",
            fields=_make_fields(valid_event),
        )

    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"2-0")


async def test_process_message_invalid_json_xack(fake_redis_client):
    """JSON decode 失敗でも XACK される（poison pill 回避）"""
    from coral_chronicle import bus

    with patch.object(bus, "append_event", new=AsyncMock()) as mock_append:
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"3-0",
            fields={b"event": b"not-valid-json{{{"},
        )

    mock_append.assert_not_awaited()
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"3-0")


async def test_process_message_schema_invalid_xack(fake_redis_client, valid_event):
    """schema 不正は error log + XACK（poison pill 回避）"""
    import jsonschema
    from coral_chronicle import bus

    with patch.object(
        bus,
        "append_event",
        new=AsyncMock(side_effect=jsonschema.ValidationError("invalid")),
    ):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"4-0",
            fields=_make_fields(valid_event),
        )

    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"4-0")


async def test_process_message_missing_event_field_xack(fake_redis_client):
    """'event' フィールドがないメッセージも XACK される"""
    from coral_chronicle import bus

    with patch.object(bus, "append_event", new=AsyncMock()) as mock_append:
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"5-0",
            fields={b"other_field": b"some_value"},
        )

    mock_append.assert_not_awaited()
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"5-0")


async def test_process_message_japanese_text_roundtrip(fake_redis_client, valid_event):
    """日本語 payload を含む Redis メッセージが _process_message → append_event に正しく渡される。

    L2 → Redis → C2 の Unicode 文字化けがないことを検証する。
    _make_fields() は json.dumps(..., ensure_ascii=False).encode("utf-8") で組み立てるため、
    これが C2 側の decode("utf-8") + json.loads 経路と正しく対応していることを確認する。
    """
    from coral_chronicle import bus

    japanese_text = "今日の天気を教えて"
    japanese_llm_text = "ダミー応答: 今日の天気を教えて"

    japanese_event = {
        **valid_event,
        "payload": {"text": japanese_text, "lang": "ja-JP", "confidence": 0.95},
    }

    captured_events: list[dict] = []

    async def capture_append(event: dict):
        captured_events.append(event)
        return {
            "inserted": True,
            "event_id": event["event_id"],
            "stream_id": event["stream_id"],
            "stream_idx": 0,
        }

    with patch.object(bus, "append_event", new=AsyncMock(side_effect=capture_append)):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"10-0",
            fields=_make_fields(japanese_event),
        )

    assert len(captured_events) == 1
    assert captured_events[0]["payload"]["text"] == japanese_text, \
        "append_event に渡された text が元の日本語と一致しない"
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"10-0")


async def test_process_message_llm_final_japanese(fake_redis_client, valid_event):
    """llm.final の日本語ダミー応答テキストも文字化けしない"""
    from coral_chronicle import bus

    llm_event = {
        **valid_event,
        "type": "llm.final",
        "payload": {"text": "ダミー応答: 今日の天気を教えて", "model": "dummy-1.0"},
        "links": [valid_event["event_id"]],
    }

    captured_events: list[dict] = []

    async def capture_append(event: dict):
        captured_events.append(event)
        return {
            "inserted": True,
            "event_id": event["event_id"],
            "stream_id": event["stream_id"],
            "stream_idx": 1,
        }

    with patch.object(bus, "append_event", new=AsyncMock(side_effect=capture_append)):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"11-0",
            fields=_make_fields(llm_event),
        )

    assert len(captured_events) == 1
    assert captured_events[0]["payload"]["text"] == "ダミー応答: 今日の天気を教えて"
