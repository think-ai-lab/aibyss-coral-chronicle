"""
tests/test_bus_integration.py — consumer を実の Redis（redis-test）へつなぎ、障害から戻れるかを確かめる

check-all が compose の redis-test（127.0.0.1:16379、tmpfs）を起動し、REDIS_TEST_URL を渡したときだけ流れる。
REDIS_TEST_URL がなければ skip する（AIBYSS_REQUIRE_REDIS_TEST=1 なら失敗にする）。

単体で流すとき（aibyss-workspace で起動し、このリポで流す）:
    docker compose --profile test up -d --wait redis-test
    $env:REDIS_TEST_URL = "redis://127.0.0.1:16379/0"; uv run --frozen pytest tests/test_bus_integration.py
    docker compose --profile test rm -sf redis-test

Redis の断は、テストの中の TCP 中継（_TcpRelay）を止めたり切ったりして作る。
WHY: redis-test 自体を止めると、同じ回の他のテストまで巻き込む。中継なら 1 つのテストの中で閉じる。

宛先は 127.0.0.1:16379 のときだけ受け付ける。
WHY: テストは CLIENT KILL や XGROUP DESTROY を流す。本番の Redis（6379）へ向くと、正史を読む consumer を切り、
group を消してしまう。
"""

import asyncio
import contextlib
import json
import logging
import os
import sqlite3
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from urllib.parse import urlparse

import pytest
import pytest_asyncio
import redis.asyncio as aioredis
import redis.exceptions

from coral_chronicle import bus
from coral_chronicle.db import get_timeline

# docker-compose.yml の redis-test と同じポート。
_REDIS_TEST_PORT = 16379

# 1 つの待ちの上限。直った実装なら 1〜2 秒で満たすので、旧実装の赤を待ちすぎない長さにする。
_WAIT_SEC = 10.0

# P3 の修正の前の挙動を記録する印。修正の commit で外す。
# WHY: 先にテストを commit して、直す前は赤（落ちる）ことを記録に残す。strict なので、直る前に通れば印の外し忘れとして赤になる。
_BEFORE_P3_FIX = pytest.mark.xfail(strict=True, reason="P3 の C2 の修正の前（旧コードはこの障害から戻れない）")


# ─── 宛先と後片付け ──────────────────────────────────────────────


@pytest.fixture(scope="session")
def redis_test_url() -> str:
    """redis-test の URL を返す。なければ skip、宛先が違えば失敗にする。"""
    url = os.environ.get("REDIS_TEST_URL", "")
    if not url:
        if os.environ.get("AIBYSS_REQUIRE_REDIS_TEST") == "1":
            pytest.fail("AIBYSS_REQUIRE_REDIS_TEST=1 なのに REDIS_TEST_URL がありません")
        pytest.skip("REDIS_TEST_URL がないので流しません（check-all が redis-test を起動して渡します）")
    parsed = urlparse(url)
    if parsed.hostname != "127.0.0.1" or parsed.port != _REDIS_TEST_PORT:
        # 宛先の値は出さない（パスワードを含む URL を誤って渡したときに、ログへ残さないため）。
        pytest.fail(f"統合テストは 127.0.0.1:{_REDIS_TEST_PORT} の redis-test でしか流しません")
    return url


@pytest_asyncio.fixture
async def redis_client(redis_test_url):
    """テストが XADD や XPENDING を流すための、redis-test への直の接続。"""
    client = aioredis.from_url(redis_test_url, decode_responses=False, protocol=2)
    yield client
    await client.aclose()


@pytest.fixture
def names() -> SimpleNamespace:
    """テストごとに別のストリームを使う（前の回や他のテストの残りを読まないため）。"""
    suffix = uuid.uuid4().hex[:12]
    return SimpleNamespace(
        stream=f"it:c2:{suffix}",
        group="cg-c2-it",
        consumer="c2-it",
        stream_id=f"it-{suffix}",
    )


@pytest_asyncio.fixture
async def fresh_db():
    """conftest が用意した一時 DB を初期化する。"""
    import coral_chronicle.db as db_module

    db_module._VALIDATOR = None
    db_module._idx_lock = None
    await db_module.init_db()


@pytest.fixture(autouse=True)
def fresh_bus_state(monkeypatch):
    """モジュール変数の状態をテストごとに初期化し、再試行の待ちを縮める。"""
    monkeypatch.setattr(bus, "_last_progress_at", None)
    monkeypatch.setattr(bus, "_append_failures", 0)
    # 再試行の待ち（P3 の実装の名前）。旧実装にはないので raising=False。
    monkeypatch.setattr(bus, "_RETRY_INITIAL_SEC", 0.05, raising=False)
    monkeypatch.setattr(bus, "_RETRY_MAX_SEC", 0.2, raising=False)


# ─── TCP 中継 ────────────────────────────────────────────────────


class _TcpRelay:
    """
    redis-test の手前に置く TCP 中継。

    - go_down(): 今の接続を切り、新しい接続は受けてすぐ閉じる（Redis が落ちている状態）
    - drop():    今の接続だけを切る（接続が途中で切れた状態）
    - come_up(): 新しい接続を通す
    """

    def __init__(self, target_host: str, target_port: int) -> None:
        self._target_host = target_host
        self._target_port = target_port
        self._accepting = True
        self._pairs: set[tuple[asyncio.StreamWriter, asyncio.StreamWriter]] = set()
        self._server: asyncio.base_events.Server | None = None
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    @property
    def url(self) -> str:
        return f"redis://127.0.0.1:{self.port}/0"

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if not self._accepting:
            writer.transport.abort()
            return
        try:
            up_reader, up_writer = await asyncio.open_connection(self._target_host, self._target_port)
        except OSError:
            writer.transport.abort()
            return
        pair = (writer, up_writer)
        self._pairs.add(pair)

        async def pipe(source: asyncio.StreamReader, sink: asyncio.StreamWriter) -> None:
            try:
                while data := await source.read(65536):
                    sink.write(data)
                    await sink.drain()
            except (ConnectionError, OSError):
                pass
            finally:
                sink.transport.abort()

        try:
            await asyncio.gather(pipe(reader, up_writer), pipe(up_reader, writer))
        finally:
            self._pairs.discard(pair)

    def drop(self) -> None:
        for client_side, server_side in list(self._pairs):
            client_side.transport.abort()
            server_side.transport.abort()

    def go_down(self) -> None:
        self._accepting = False
        self.drop()

    def come_up(self) -> None:
        self._accepting = True

    async def close(self) -> None:
        self.go_down()
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()


@pytest_asyncio.fixture
async def relay(redis_test_url):
    parsed = urlparse(redis_test_url)
    relay = _TcpRelay(parsed.hostname, parsed.port)
    await relay.start()
    yield relay
    await relay.close()


# ─── 補助 ────────────────────────────────────────────────────────


def _point_consumer_at(monkeypatch, url: str, names: SimpleNamespace) -> None:
    """consume_loop が読む設定を、このテストのストリームと中継へ向ける。"""
    monkeypatch.setenv("REDIS_URL", url)
    monkeypatch.setenv("REDIS_STREAM_KEY", names.stream)
    monkeypatch.setenv("REDIS_CONSUMER_GROUP", names.group)
    monkeypatch.setenv("REDIS_CONSUMER_NAME", names.consumer)


@contextlib.asynccontextmanager
async def _running_consumer():
    """consume_loop をタスクで動かし、抜けるときに止める。"""
    task = asyncio.create_task(bus.consume_loop())
    try:
        yield task
    finally:
        task.cancel()
        # 旧実装は例外で終わっていることがある。後片付けでは問わない（判定は各テストの assert で行う）。
        with contextlib.suppress(asyncio.CancelledError, asyncio.TimeoutError, Exception):
            await asyncio.wait_for(task, timeout=5)


def _event(names: SimpleNamespace, text: str = "統合テストの発話") -> dict:
    return {
        "ver": "0.1",
        "event_id": str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "stream_id": names.stream_id,
        "session_id": "it-session",
        "trace_id": "it-trace",
        "type": "utterance.final",
        "source": "lab-lounge",
        "payload": {"text": text, "lang": "ja-JP", "confidence": 0.9, "duration_ms": 500},
    }


async def _xadd(client, names: SimpleNamespace, event: dict) -> None:
    await client.xadd(names.stream, {"event": json.dumps(event, ensure_ascii=False).encode("utf-8")})


async def _stored_ids(names: SimpleNamespace) -> list[str]:
    """DB に保存された event_id を stream_idx の順に返す。"""
    return [row["event_id"] for row in await get_timeline(names.stream_id)]


async def _pending(client, names: SimpleNamespace) -> int | None:
    """group の未 ack の件数。group がなければ None。"""
    try:
        info = await client.xpending(names.stream, names.group)
    except redis.exceptions.ResponseError:
        return None
    return info["pending"]


async def _wait_for(predicate, timeout: float = _WAIT_SEC) -> bool:
    """predicate()（コルーチンを返す）が真になるまで待つ。上限までに真にならなければ False。"""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        if await predicate():
            return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(0.05)


def _ids_become(names: SimpleNamespace, expected: list[str]):
    async def check() -> bool:
        return await _stored_ids(names) == expected

    return check


def _pending_becomes(client, names: SimpleNamespace, expected: int):
    async def check() -> bool:
        return await _pending(client, names) == expected

    return check


# ─── テスト ───────────────────────────────────────────────────────


@_BEFORE_P3_FIX
async def test_catches_up_when_redis_comes_back_after_c2_started(monkeypatch, redis_client, relay, names, fresh_db):
    """起動時に Redis へ届かなくても consumer は終わらず、届くようになったら追いつく。"""
    relay.go_down()
    _point_consumer_at(monkeypatch, relay.url, names)
    events = [_event(names) for _ in range(3)]
    for event in events:
        await _xadd(redis_client, names, event)

    async with _running_consumer() as task:
        await asyncio.sleep(1.0)
        assert not task.done(), "Redis に届かないだけで consumer が終わった"
        relay.come_up()
        expected = [event["event_id"] for event in events]
        assert await _wait_for(_ids_become(names, expected)), await _stored_ids(names)
        assert await _wait_for(_pending_becomes(redis_client, names, 0))


@_BEFORE_P3_FIX
async def test_survives_a_failed_xack_and_processes_the_rest(monkeypatch, redis_client, relay, names, fresh_db):
    """XACK が 1 回失敗しても consumer は終わらず、同じ読み取りで届いた残りも保存する。"""
    original_xack = aioredis.Redis.xack
    calls = {"n": 0}

    async def flaky_xack(self, *args, **kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise redis.exceptions.ConnectionError("injected: XACK failed")
        return await original_xack(self, *args, **kwargs)

    monkeypatch.setattr(aioredis.Redis, "xack", flaky_xack)
    _point_consumer_at(monkeypatch, relay.url, names)
    events = [_event(names) for _ in range(3)]
    for event in events:
        await _xadd(redis_client, names, event)

    async with _running_consumer() as task:
        expected = [event["event_id"] for event in events]
        assert await _wait_for(_ids_become(names, expected)), await _stored_ids(names)
        assert await _wait_for(_pending_becomes(redis_client, names, 0))
        assert not task.done()


@_BEFORE_P3_FIX
async def test_restart_between_append_and_ack_stores_the_event_once(monkeypatch, redis_client, relay, names, fresh_db):
    """保存した後、ack の前に落ちても、再起動で未 ack を拾い直し、保存は 1 回だけになる。"""
    original_xack = aioredis.Redis.xack

    async def broken_xack(self, *args, **kwargs):
        raise redis.exceptions.ConnectionError("injected: the process ends before XACK")

    monkeypatch.setattr(aioredis.Redis, "xack", broken_xack)
    _point_consumer_at(monkeypatch, relay.url, names)
    event = _event(names)
    await _xadd(redis_client, names, event)

    async with _running_consumer():
        assert await _wait_for(_ids_become(names, [event["event_id"]]))
    assert await _pending(redis_client, names) == 1

    monkeypatch.setattr(aioredis.Redis, "xack", original_xack)
    async with _running_consumer() as task:
        assert await _wait_for(_pending_becomes(redis_client, names, 0)), "再起動しても未 ack を拾い直さない"
        assert await _stored_ids(names) == [event["event_id"]]
        assert not task.done()


@_BEFORE_P3_FIX
async def test_failed_append_is_retried_and_keeps_the_order(monkeypatch, redis_client, relay, names, fresh_db):
    """1 件の保存が一時的に失敗しても捨てず、やり直して、stream_idx の順も Redis の順のまま保つ。"""
    real_append = bus.append_event
    events = [_event(names, text=f"順番 {index}") for index in range(3)]
    failed = {"done": False}

    async def flaky_append(event, *args, **kwargs):
        if event["event_id"] == events[1]["event_id"] and not failed["done"]:
            failed["done"] = True
            raise sqlite3.OperationalError("database is locked")
        return await real_append(event, *args, **kwargs)

    monkeypatch.setattr(bus, "append_event", flaky_append)
    _point_consumer_at(monkeypatch, relay.url, names)
    for event in events:
        await _xadd(redis_client, names, event)

    async with _running_consumer():
        expected = [event["event_id"] for event in events]
        assert await _wait_for(_ids_become(names, expected)), await _stored_ids(names)
        assert await _wait_for(_pending_becomes(redis_client, names, 0))


@_BEFORE_P3_FIX
async def test_db_outage_keeps_the_events_and_catches_up_in_order(monkeypatch, redis_client, relay, names, fresh_db):
    """DB 全体が書けない間は ack せずに待ち、直れば C2 を再起動しなくても順番どおりに追いつく。"""
    real_append = bus.append_event
    outage = {"on": True}

    async def outage_append(event, *args, **kwargs):
        if outage["on"]:
            raise sqlite3.OperationalError("disk I/O error")
        return await real_append(event, *args, **kwargs)

    async def probe_unwritable(*_args, **_kwargs):
        return "readonly"

    monkeypatch.setattr(bus, "append_event", outage_append)
    monkeypatch.setattr(bus, "probe_db_writable", probe_unwritable, raising=False)
    _point_consumer_at(monkeypatch, relay.url, names)
    events = [_event(names, text=f"障害中 {index}") for index in range(3)]
    for event in events:
        await _xadd(redis_client, names, event)

    async with _running_consumer() as task:
        await asyncio.sleep(1.5)
        assert await _stored_ids(names) == []
        assert bus.append_failing() is True
        # 読めてはいるので「Redis が止まっている」と取り違えない
        age = bus.consumer_progress_age_sec()
        assert age is not None and age < bus.CONSUMER_STALE_AFTER_SEC
        # 捨てていない（少なくとも先頭は未 ack のまま残っている）
        assert (await _pending(redis_client, names) or 0) >= 1

        outage["on"] = False
        expected = [event["event_id"] for event in events]
        assert await _wait_for(_ids_become(names, expected)), await _stored_ids(names)
        assert await _wait_for(_pending_becomes(redis_client, names, 0))
        assert bus.append_failing() is False
        assert not task.done()


@_BEFORE_P3_FIX
async def test_poison_event_is_quarantined_after_five_attempts(monkeypatch, redis_client, relay, names, fresh_db, caplog):
    """DB に書けるのに同じ 1 件だけが失敗し続けるなら、5 回で隔離して ack し、後ろを進める。"""
    caplog.set_level(logging.ERROR, logger="coral_chronicle.bus")
    real_append = bus.append_event
    events = [_event(names) for _ in range(3)]
    poison_id = events[1]["event_id"]
    attempts = {"n": 0}

    async def poison_append(event, *args, **kwargs):
        if event["event_id"] == poison_id:
            attempts["n"] += 1
            raise TypeError("injected: a bug that only this event hits")
        return await real_append(event, *args, **kwargs)

    async def probe_writable(*_args, **_kwargs):
        return "ok"

    monkeypatch.setattr(bus, "append_event", poison_append)
    monkeypatch.setattr(bus, "probe_db_writable", probe_writable, raising=False)
    _point_consumer_at(monkeypatch, relay.url, names)
    for event in events:
        await _xadd(redis_client, names, event)

    async with _running_consumer():
        expected = [events[0]["event_id"], events[2]["event_id"]]
        assert await _wait_for(_ids_become(names, expected)), await _stored_ids(names)
        assert await _wait_for(_pending_becomes(redis_client, names, 0))

    assert attempts["n"] == 5
    assert any("隔離" in record.getMessage() and poison_id in record.getMessage() for record in caplog.records)


@_BEFORE_P3_FIX
async def test_recreates_the_group_when_it_disappears(monkeypatch, redis_client, relay, names, fresh_db):
    """Redis のデータごと group が消えても（NOGROUP）、作り直して読み続ける。"""
    _point_consumer_at(monkeypatch, relay.url, names)
    first = _event(names)
    await _xadd(redis_client, names, first)

    async with _running_consumer() as task:
        assert await _wait_for(_ids_become(names, [first["event_id"]]))
        await redis_client.xgroup_destroy(names.stream, names.group)
        second = _event(names)
        await _xadd(redis_client, names, second)
        assert await _wait_for(_ids_become(names, [first["event_id"], second["event_id"]])), await _stored_ids(names)
        assert not task.done()


async def test_recovers_from_a_killed_connection(monkeypatch, redis_client, relay, names, fresh_db):
    """接続を Redis 側から切られても（CLIENT KILL）、つなぎ直して読み続ける。"""
    _point_consumer_at(monkeypatch, relay.url, names)
    first = _event(names)
    await _xadd(redis_client, names, first)

    async with _running_consumer() as task:
        assert await _wait_for(_ids_become(names, [first["event_id"]]))
        killed = await redis_client.execute_command("CLIENT", "KILL", "TYPE", "normal", "SKIPME", "yes")
        assert killed >= 1
        second = _event(names)
        await _xadd(redis_client, names, second)
        assert await _wait_for(_ids_become(names, [first["event_id"], second["event_id"]])), await _stored_ids(names)
        assert not task.done()


async def test_recovers_when_the_connection_drops_mid_read(monkeypatch, redis_client, relay, names, fresh_db):
    """読み取りの途中で接続が切れても、つなぎ直して読み続ける。"""
    _point_consumer_at(monkeypatch, relay.url, names)

    async with _running_consumer() as task:
        await asyncio.sleep(0.5)
        relay.drop()
        event = _event(names)
        await _xadd(redis_client, names, event)
        assert await _wait_for(_ids_become(names, [event["event_id"]])), await _stored_ids(names)
        assert not task.done()


async def test_japanese_text_round_trips(monkeypatch, redis_client, relay, names, fresh_db):
    """日本語と絵文字が Redis を通っても化けずに保存される。"""
    _point_consumer_at(monkeypatch, relay.url, names)
    text = "深海の静けさ、生体発光のゆらぎ 🐙"
    event = _event(names, text=text)
    await _xadd(redis_client, names, event)

    async with _running_consumer():
        assert await _wait_for(_ids_become(names, [event["event_id"]]))

    rows = await get_timeline(names.stream_id)
    assert rows[0]["payload"]["text"] == text
