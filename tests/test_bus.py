"""
tests/test_bus.py — bus.py の単体テスト（Redis 本体不要、fake client で検証）

テスト方針:
  - Redis クライアントをモックして _process_message を直接呼び出す
  - append_event は monkeypatch で差し替え（DB 操作を回避）
  - XACK が呼ばれているかを検証する
"""

import asyncio
import itertools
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


# ═══════════════════════════════════════════════════════════════════
# bubble.update 保存検証 (Sprint Axis B Block 4 / CR-A)
# ═══════════════════════════════════════════════════════════════════


async def test_consume_loop_stores_bubble_update(fake_redis_client, valid_event):
    """bubble.update 型イベントが consumer 経由で append_event に渡されて保存される。

    L2 の lab_lounge.events.build_bubble_update と同じ payload 構造で検証する。
    """
    from coral_chronicle import bus

    bubble_event = {
        **valid_event,
        "event_id": str(uuid.uuid4()),
        "type": "bubble.update",
        "payload": {
            "character": "mimi",
            "step": "searching",
            "text": "今お調べ中ですわ…",
        },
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
            msg_id=b"20-0",
            fields=_make_fields(bubble_event),
        )

    assert len(captured_events) == 1
    assert captured_events[0]["type"] == "bubble.update"
    assert captured_events[0]["payload"]["character"] == "mimi"
    assert captured_events[0]["payload"]["step"] == "searching"
    assert captured_events[0]["payload"]["text"] == "今お調べ中ですわ…"
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"20-0")


# ═══════════════════════════════════════════════════════════════════
# Sprint Axis C: embedding enqueue hook
# ═══════════════════════════════════════════════════════════════════


async def test_process_message_calls_enqueue_on_insert(
    fake_redis_client, valid_event, monkeypatch
):
    """append_event で inserted=True が返ったら enqueue_for_embedding が呼ばれる。"""
    from coral_chronicle import bus, embedder

    # Deriver を明示的に有効化 (conftest で false にされている)
    monkeypatch.setenv("C2_EMBED_ENABLED", "true")
    embedder.reset_queue()

    inserted_result = {
        "inserted": True,
        "event_id": valid_event["event_id"],
        "stream_id": valid_event["stream_id"],
        "stream_idx": 0,
    }

    captured_calls: list[tuple[str, str]] = []

    def fake_enqueue(event_id: str, event_type: str) -> None:
        captured_calls.append((event_id, event_type))

    monkeypatch.setattr(embedder, "enqueue_for_embedding", fake_enqueue)

    with patch.object(bus, "append_event", new=AsyncMock(return_value=inserted_result)):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"30-0",
            fields=_make_fields(valid_event),
        )

    assert len(captured_calls) == 1
    assert captured_calls[0] == (valid_event["event_id"], "utterance.final")
    fake_redis_client.xack.assert_awaited_once()


async def test_process_message_skips_enqueue_on_duplicate(
    fake_redis_client, valid_event, monkeypatch
):
    """inserted=False (duplicate) のときは enqueue_for_embedding を呼ばない。"""
    from coral_chronicle import bus, embedder

    monkeypatch.setenv("C2_EMBED_ENABLED", "true")
    embedder.reset_queue()

    dup_result = {
        "inserted": False,
        "event_id": valid_event["event_id"],
        "stream_id": valid_event["stream_id"],
        "stream_idx": None,
    }

    captured_calls: list[tuple[str, str]] = []

    def fake_enqueue(event_id: str, event_type: str) -> None:
        captured_calls.append((event_id, event_type))

    monkeypatch.setattr(embedder, "enqueue_for_embedding", fake_enqueue)

    with patch.object(bus, "append_event", new=AsyncMock(return_value=dup_result)):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"31-0",
            fields=_make_fields(valid_event),
        )

    # duplicate なので enqueue は 1 度も呼ばれない
    assert captured_calls == []
    # XACK は通常通り行われる
    fake_redis_client.xack.assert_awaited_once()


async def test_process_message_enqueue_failure_does_not_stop_xack(
    fake_redis_client, valid_event, monkeypatch
):
    """enqueue_for_embedding で例外が出ても XACK を止めない (fail-open)。"""
    from coral_chronicle import bus, embedder

    monkeypatch.setenv("C2_EMBED_ENABLED", "true")
    embedder.reset_queue()

    inserted_result = {
        "inserted": True,
        "event_id": valid_event["event_id"],
        "stream_id": valid_event["stream_id"],
        "stream_idx": 0,
    }

    def broken_enqueue(event_id: str, event_type: str) -> None:
        raise RuntimeError("simulated enqueue failure")

    monkeypatch.setattr(embedder, "enqueue_for_embedding", broken_enqueue)

    with patch.object(bus, "append_event", new=AsyncMock(return_value=inserted_result)):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"32-0",
            fields=_make_fields(valid_event),
        )

    # 例外は握り潰されて XACK は必ず実行される
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"32-0")


# ═══════════════════════════════════════════════════════════════════
# consume_loop: 読み取り成功の時刻 (GET /health の材料)
# ═══════════════════════════════════════════════════════════════════


async def _run_consume_loop(monkeypatch, read_results: list) -> None:
    """Redis に接続せず、xreadgroup が read_results を順に返す consume_loop を流す。

    read_results の中の例外は raise される。最後に CancelledError を置くとループが正常に抜ける。
    """
    from coral_chronicle import bus

    fake_client = AsyncMock()
    fake_client.xreadgroup = AsyncMock(side_effect=read_results)

    # conftest は REDIS_URL を空にして consumer を止めているので、ここだけ有効にする。
    # from_url を差し替えるので接続はしない。
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6")
    monkeypatch.setattr(bus.aioredis, "from_url", lambda *_args, **_kwargs: fake_client)

    await bus.consume_loop()


@pytest.mark.parametrize(
    "response",
    [
        pytest.param(None, id="block_timeout_none"),
        pytest.param([], id="block_timeout_empty"),
        pytest.param([(b"aibyss:events", [(b"1-0", {b"event": b"{}"})])], id="with_message"),
    ],
)
async def test_consume_loop_records_read_time_on_success(monkeypatch, response):
    """新着なしの空応答も含めて、XREADGROUP が成功したら時刻を記録する。"""
    from coral_chronicle import bus

    monkeypatch.setattr(bus, "_monotonic", lambda: 1000.0)
    monkeypatch.setattr(bus, "_last_read_at", None)

    with patch.object(bus, "_process_message", new=AsyncMock()):
        await _run_consume_loop(monkeypatch, [response, asyncio.CancelledError()])

    assert bus._last_read_at == 1000.0


async def test_consume_loop_keeps_read_time_on_redis_error(monkeypatch):
    """XREADGROUP が RedisError のときは時刻を進めない（/health が古さに気づくための前提）。"""
    from coral_chronicle import bus

    # 呼ばれるたびに進む時計。失敗でも記録してしまうと 1001.0 になる
    ticks = itertools.count(1000.0)
    monkeypatch.setattr(bus, "_monotonic", lambda: next(ticks))
    monkeypatch.setattr(bus, "_last_read_at", None)

    # リトライ待ちの 1 秒を実際には待たない
    with patch.object(bus.asyncio, "sleep", new=AsyncMock()):
        await _run_consume_loop(
            monkeypatch,
            [[], bus.aioredis.RedisError("connection lost"), asyncio.CancelledError()],
        )

    assert bus._last_read_at == 1000.0
