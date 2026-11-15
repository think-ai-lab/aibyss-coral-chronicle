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
import sqlite3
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
# consume_loop: consumer が進んだ時刻 (GET /health の材料)
# ═══════════════════════════════════════════════════════════════════


async def _run_consume_loop(monkeypatch, read_results: list) -> None:
    """Redis に接続せず、xreadgroup が read_results を順に返す consume_loop を流す。

    read_results の中の例外は raise される。最後に CancelledError を置くとループが正常に抜ける。
    """
    from coral_chronicle import bus

    fake_client = AsyncMock()
    fake_client.xreadgroup = AsyncMock(side_effect=read_results)
    fake_client.xautoclaim = AsyncMock(return_value=[b"0-0", [], []])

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
    monkeypatch.setattr(bus, "_last_progress_at", None)

    with patch.object(bus, "_process_message", new=AsyncMock()):
        await _run_consume_loop(monkeypatch, [response, asyncio.CancelledError()])

    assert bus._last_progress_at == 1000.0


async def test_consume_loop_records_time_after_each_processed_message(monkeypatch):
    """1 回の読み取りで届いた分は、1 件の処理が終わるたびに時刻を進める（長引く処理を止まったと誤解しない）。"""
    from coral_chronicle import bus

    now = 1000.0
    monkeypatch.setattr(bus, "_monotonic", lambda: now)
    monkeypatch.setattr(bus, "_last_progress_at", None)
    ages_at_start: list[float | None] = []

    async def slow_process(*_args, **_kwargs) -> bool:
        nonlocal now
        ages_at_start.append(bus.consumer_progress_age_sec())
        now += 8.0
        return True

    messages = [(f"{index}-0".encode(), {b"event": b"{}"}) for index in range(3)]
    with patch.object(bus, "_process_message", new=slow_process):
        await _run_consume_loop(monkeypatch, [[(b"aibyss:events", messages)], asyncio.CancelledError()])

    assert ages_at_start == [0.0, 0.0, 0.0]
    assert bus._last_progress_at == 1024.0


async def test_consume_loop_keeps_read_time_on_redis_error(monkeypatch):
    """XREADGROUP が RedisError のときは時刻を進めない（/health が古さに気づくための前提）。"""
    from coral_chronicle import bus

    # 呼ばれるたびに進む時計。失敗でも記録してしまうと 1001.0 になる
    ticks = itertools.count(1000.0)
    monkeypatch.setattr(bus, "_monotonic", lambda: next(ticks))
    monkeypatch.setattr(bus, "_last_progress_at", None)

    # リトライ待ちの 1 秒を実際には待たない
    with patch.object(bus.asyncio, "sleep", new=AsyncMock()):
        await _run_consume_loop(
            monkeypatch,
            [[], bus.aioredis.RedisError("connection lost"), asyncio.CancelledError()],
        )

    assert bus._last_progress_at == 1000.0


# ═══════════════════════════════════════════════════════════════════
# append_event の連続失敗 (GET /health の材料)
# ═══════════════════════════════════════════════════════════════════


@pytest.fixture
def no_append_failures(monkeypatch):
    """連続失敗数を 0 から始め、テストの後で元へ戻す（モジュール変数なので他のテストへ漏らさない）。"""
    from coral_chronicle import bus

    monkeypatch.setattr(bus, "_append_failures", 0)


async def _process_with_append(client, event: dict, outcome) -> None:
    """append_event が outcome を返す（例外なら raise する）状態で、1 件を処理する。"""
    from coral_chronicle import bus

    if isinstance(outcome, Exception):
        append = AsyncMock(side_effect=outcome)
    else:
        append = AsyncMock(return_value=outcome)
    with patch.object(bus, "append_event", new=append):
        await bus._process_message(
            client=client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"40-0",
            fields=_make_fields(event),
        )


def _append_returned(event: dict, *, inserted: bool) -> dict:
    """append_event が返す結果を作る。inserted=False は重複のとき。"""
    return {
        "inserted": inserted,
        "event_id": event["event_id"],
        "stream_id": event["stream_id"],
        "stream_idx": 0 if inserted else None,
    }


async def test_append_failing_turns_true_at_third_consecutive_failure(
    fake_redis_client, valid_event, no_append_failures
):
    """書き込みの失敗が 3 回続くと真になる。2 回までは一時的な揺れとみなして偽のまま。"""
    from coral_chronicle import bus

    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    assert bus.append_failing() is False

    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    assert bus.append_failing() is True


async def test_append_failing_clears_when_a_new_event_is_written(
    fake_redis_client, valid_event, no_append_failures
):
    """新しいイベントを書けたら偽へ戻る。その後は 3 回続くまで真にならない。"""
    from coral_chronicle import bus

    for _ in range(bus.APPEND_FAILING_AFTER):
        await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    assert bus.append_failing() is True

    await _process_with_append(
        fake_redis_client, valid_event, _append_returned(valid_event, inserted=True)
    )
    assert bus.append_failing() is False

    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    assert bus.append_failing() is False


async def test_duplicate_does_not_end_the_failure_run(
    fake_redis_client, valid_event, no_append_failures
):
    """重複は読み取りだけで返るので、書ける証明にならない。連続失敗を途切れさせない。

    WHY: 失敗した分を ack せずに読み直すと、保存済みの分も重複として届く。重複で途切れると、
    書けないままでも 503 が消えてしまう。
    """
    from coral_chronicle import bus

    for _ in range(bus.APPEND_FAILING_AFTER):
        await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    assert bus.append_failing() is True

    await _process_with_append(
        fake_redis_client, valid_event, _append_returned(valid_event, inserted=False)
    )
    assert bus.append_failing() is True


async def test_append_failing_ignores_schema_invalid_events(
    fake_redis_client, valid_event, no_append_failures
):
    """スキーマ不正はイベント 1 件の問題で C2 の故障ではないので、何件続いても数えない。"""
    import jsonschema

    from coral_chronicle import bus

    for _ in range(bus.APPEND_FAILING_AFTER + 2):
        await _process_with_append(
            fake_redis_client, valid_event, jsonschema.ValidationError("invalid")
        )

    assert bus.append_failing() is False


async def test_schema_invalid_event_does_not_break_the_failure_run(
    fake_redis_client, valid_event, no_append_failures
):
    """スキーマ不正は書き込みの成否を語らないので、連続失敗も途切れさせない。"""
    import jsonschema

    from coral_chronicle import bus

    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    await _process_with_append(
        fake_redis_client, valid_event, jsonschema.ValidationError("invalid")
    )
    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))

    assert bus.append_failing() is True


async def test_append_failing_ignores_undecodable_messages(
    fake_redis_client, valid_event, no_append_failures
):
    """壊れた JSON と event フィールドなしは append まで届かないので、数えない。"""
    from coral_chronicle import bus

    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))
    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))

    for fields in ({b"event": b"not-valid-json{{{"}, {b"other_field": b"some_value"}):
        await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"41-0",
            fields=fields,
        )

    assert bus.append_failing() is False


async def test_failed_append_is_not_acked(fake_redis_client, valid_event, no_append_failures):
    """保存に失敗した分は ack しない（G-5）。PEL に残し、直ってから読み直して保存する。

    WHY: ack すると Redis の側で「処理済み」になり、DB を直しても C2 は読み直さない。
    """
    await _process_with_append(fake_redis_client, valid_event, OSError("disk full"))

    fake_redis_client.xack.assert_not_awaited()


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(b"[1, 2, 3]", id="array"),
        pytest.param(b'"just a string"', id="string"),
        pytest.param(b"42", id="number"),
        pytest.param(b"null", id="null"),
    ],
)
async def test_non_object_json_is_acked_without_stopping_the_consumer(fake_redis_client, no_append_failures, raw):
    """JSON として読めてもオブジェクトでなければ、直しようがないので ack して捨てる。例外で consumer を止めない。"""
    from coral_chronicle import bus

    await bus._process_message(
        client=fake_redis_client,
        stream="aibyss:events",
        group="cg-c2",
        consumer="test-consumer",
        msg_id=b"42-0",
        fields={b"event": raw},
    )

    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"42-0")
    assert bus.append_failing() is False


def test_default_consumer_name_is_the_same_after_a_restart(monkeypatch):
    """既定の consumer 名にプロセス ID を入れない。

    WHY: 名前が変わると、前のプロセスが ack しないまま残した分（PEL）を、再起動後の C2 が自分の分として読み直せない。
    """
    import socket

    from coral_chronicle import bus

    monkeypatch.delenv("REDIS_CONSUMER_NAME", raising=False)

    assert bus._consumer_name() == f"c2-{socket.gethostname()}"


async def test_consumer_pins_the_protocol_and_the_timeouts(monkeypatch):
    """Redis への接続は RESP2 と、接続と読み書きの上限を明示する。

    WHY: RESP3 では XREADGROUP の戻りの形が変わり、今の読み方が黙って壊れる。上限がないと、Redis が答えなくなった
    ときに読み取りが返らず、つなぎ直しも始まらない。
    """
    from coral_chronicle import bus

    captured: dict = {}

    class _Stop(Exception):
        pass

    def fake_from_url(*_args, **kwargs):
        captured.update(kwargs)
        raise _Stop()

    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6")
    monkeypatch.setattr(bus.aioredis, "from_url", fake_from_url)

    with pytest.raises(_Stop):
        await bus.consume_loop()

    assert captured.get("protocol") == 2
    assert captured.get("socket_connect_timeout") == 5
    assert captured.get("socket_timeout") == 5
    assert captured.get("decode_responses") is False


# ═══════════════════════════════════════════════════════════════════
# 査読で見つかった、consumer を止める入力と、正史を捨てる隔離
# ═══════════════════════════════════════════════════════════════════


@pytest.mark.parametrize(
    "raw",
    [
        pytest.param(b'{"a": ' + b"9" * 5000 + b"}", id="integer-over-4300-digits"),
        pytest.param(b"[" * 100000, id="deeply-nested"),
        pytest.param(b"\xff\xfe", id="not-utf8"),
    ],
)
async def test_json_that_python_cannot_decode_is_acked(fake_redis_client, no_append_failures, raw):
    """JSONDecodeError でない ValueError と RecursionError も JSON 不正として ack する。

    WHY: 握らないと例外が consume_loop を抜けて consumer が止まる。その 1 件は PEL の先頭に残るので、
    再起動しても同じ 1 件で止まり続け、後ろの正史が永久に入らない。
    """
    from coral_chronicle import bus

    with patch.object(bus, "append_event", new=AsyncMock()) as mock_append:
        handled = await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"50-0",
            fields={b"event": raw},
        )

    assert handled is True
    mock_append.assert_not_awaited()
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"50-0")
    assert bus.append_failing() is False


async def test_entry_deleted_from_the_stream_is_acked_as_deleted(fake_redis_client, caplog):
    """redis-py は、PEL に残ったままストリームから消された entry を空の fields で返す。消えたものとして ack する。"""
    import logging

    from coral_chronicle import bus

    caplog.set_level(logging.ERROR, logger="coral_chronicle.bus")
    handled = await bus._process_message(
        client=fake_redis_client,
        stream="aibyss:events",
        group="cg-c2",
        consumer="test-consumer",
        msg_id=b"51-0",
        fields={},
    )

    assert handled is True
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"51-0")
    assert any("消えています" in record.getMessage() for record in caplog.records)


def _probe(status: str):
    """書き込み確認の偽物と、呼ばれた回数の控えを返す。"""
    from coral_chronicle.db import WriteProbe

    calls = {"n": 0}

    async def probe(*_args, **_kwargs):
        calls["n"] += 1
        return WriteProbe(status)

    return probe, calls


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(sqlite3.OperationalError("database or disk is full"), id="disk-full"),
        pytest.param(sqlite3.OperationalError("database is locked"), id="locked"),
        pytest.param(sqlite3.OperationalError("disk I/O error"), id="io-error"),
        pytest.param(sqlite3.OperationalError("attempt to write a readonly database"), id="readonly"),
        pytest.param(sqlite3.DatabaseError("database disk image is malformed"), id="corrupt"),
        pytest.param(OSError("disk full"), id="os-error"),
    ],
)
@pytest.mark.parametrize("attempt", [5, 6, 50])
async def test_database_side_failure_is_never_quarantined(
    monkeypatch, fake_redis_client, valid_event, no_append_failures, error, attempt
):
    """DB 全体の故障の型なら、書き込み確認が「書ける」と答えても隔離しない（正史を捨てない）。

    WHY: 書き込み確認は 0 行の UPDATE でページを書かないので、ディスク不足や書き込みの I/O の失敗では「書ける」と
    答える。ロックが 5 回目の失敗の直後に解けたときも同じ。そこで隔離すると、DB が直るまで後ろの event も
    1 件ずつ捨てる。
    """
    from coral_chronicle import bus

    probe, calls = _probe("ok")
    monkeypatch.setattr(bus, "probe_db_writable", probe)
    with patch.object(bus, "append_event", new=AsyncMock(side_effect=error)):
        handled = await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"52-0",
            fields=_make_fields(valid_event),
            attempt=attempt,
        )

    assert handled is False
    fake_redis_client.xack.assert_not_awaited()
    assert calls["n"] == 0, "DB 側の故障では書き込み確認も呼ばない"


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(TypeError("a bug that only this event hits"), id="type-error"),
        pytest.param(OverflowError("Python int too large to convert to SQLite INTEGER"), id="huge-seq"),
        pytest.param(sqlite3.IntegrityError("NOT NULL constraint failed: raw_events.ts"), id="constraint"),
        pytest.param(sqlite3.DataError("string or blob too big"), id="too-big"),
    ],
)
async def test_event_side_failure_is_quarantined_when_the_db_is_writable(
    monkeypatch, fake_redis_client, valid_event, no_append_failures, error
):
    """その 1 件の中身が原因になりうる例外は、5 回目に書き込み確認が通れば今までどおり隔離する。"""
    from coral_chronicle import bus

    probe, calls = _probe("ok")
    monkeypatch.setattr(bus, "probe_db_writable", probe)
    with patch.object(bus, "append_event", new=AsyncMock(side_effect=error)):
        handled = await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"53-0",
            fields=_make_fields(valid_event),
            attempt=bus.MAX_APPEND_ATTEMPTS,
        )

    assert handled is True
    fake_redis_client.xack.assert_awaited_once_with("aibyss:events", "cg-c2", b"53-0")
    assert calls["n"] == 1


async def test_event_side_failure_waits_while_the_db_is_not_writable(
    monkeypatch, fake_redis_client, valid_event, no_append_failures
):
    """中身が原因に見える例外でも、書き込み確認が「書けない」なら隔離しない（今までどおり）。"""
    from coral_chronicle import bus

    probe, calls = _probe("unwritable")
    monkeypatch.setattr(bus, "probe_db_writable", probe)
    with patch.object(bus, "append_event", new=AsyncMock(side_effect=TypeError("x"))):
        handled = await bus._process_message(
            client=fake_redis_client,
            stream="aibyss:events",
            group="cg-c2",
            consumer="test-consumer",
            msg_id=b"54-0",
            fields=_make_fields(valid_event),
            attempt=bus.MAX_APPEND_ATTEMPTS,
        )

    assert handled is False
    fake_redis_client.xack.assert_not_awaited()
    assert calls["n"] == 1
