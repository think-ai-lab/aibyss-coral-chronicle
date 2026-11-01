"""
bus.py — Redis Streams Consumer

責務:
  - Consumer Group を起動時に作成する（BUSYGROUP は正常として無視）
  - XREADGROUP でブロッキング読み取りし、Event Envelope を append_event() に渡す
  - inserted / duplicate のいずれでも処理完了とみなし XACK する
  - JSON decode 失敗・schema 不正は error ログ + XACK（poison pill 回避）
  - consumer が進んだ時刻（XREADGROUP の成功、1 件の処理の完了）を記録する（GET /health が鮮度を判定する材料）
  - append_event の連続失敗数を数える（GET /health が「記録できていない」を判定する材料）

【Redis Streams メッセージ規約 (v0.1)】
  XADD <stream_key> * event '<Event Envelope JSON 文字列>'
  フィールドは "event" の 1 つのみ。値は Event Envelope の JSON 文字列。
  例:
    XADD aibyss:events * event '{"ver":"0.1","event_id":"...","type":"utterance.final",...}'

【将来注意】
  poison pill 的なメッセージは現在 XACK して捨てる。
  将来は dead-letter / quarantine ストリームへ XADD してから XACK する方式を検討すること。
  XCLAIM による pending entry の回収（長時間 unacked メッセージの再処理）も未実装。
"""

import asyncio
import json
import logging
import os
import socket
import time

import jsonschema
import redis.asyncio as aioredis

from .db import append_event

logger = logging.getLogger(__name__)

# ─── 設定 ──────────────────────────────────────────────────────────

def _redis_url() -> str:
    # WHY: Windows の localhost は ::1 を先に試すので、IPv4 だけで待ち受ける Redis だと
    #      接続ごとに約 2 秒失う。loopback の IPv4 を直接指す。
    return os.environ.get("REDIS_URL", "redis://127.0.0.1:6379")

def _stream_key() -> str:
    return os.environ.get("REDIS_STREAM_KEY", "aibyss:events")

def _group_name() -> str:
    return os.environ.get("REDIS_CONSUMER_GROUP", "cg-c2")

def _consumer_name() -> str:
    default = f"{socket.gethostname()}-{os.getpid()}"
    return os.environ.get("REDIS_CONSUMER_NAME", default)


# ─── consumer の鮮度（GET /health の材料） ─────────────────────────

# consumer が最後に進んでからこの秒数を超えたら、consumer は止まっているとみなす。
# WHY: 健全な consumer は新着がなくても BLOCK の 2 秒ごとに応答を受け取り、新着があれば 1 件ずつ処理が進む。
#      10 秒の空白は一時的な揺れではなく、Redis 不通やグループの消失を指す。
CONSUMER_STALE_AFTER_SEC = 10.0

# WHY: テストが時計を差し替えて、sleep せずに「10 秒経った」状態を作れるようにする。
#      壁時計は時刻合わせで飛ぶので monotonic を使う。
_monotonic = time.monotonic

# consumer が最後に進んだ時刻（XREADGROUP の成功か、1 件の処理の完了）。まだ一度も読めていなければ None。
# consume_loop だけが書き、/health が読む。同じイベントループで動くのでロックは要らない。
_last_progress_at: float | None = None


def consumer_enabled() -> bool:
    """consumer を動かす構成か（REDIS_URL が空でないか）を返す。"""
    return bool(_redis_url())


def _record_consumer_progress() -> None:
    """
    consumer が進んだ時刻を記録する。XREADGROUP の成功と、1 件の処理の完了で呼ぶ。

    WHY: DB のロックで append_event が 1 件ごとに数秒待つと、1 回の読み取りで届いた分を処理するだけで 10 秒を超える。
    読み取りの時刻だけを見ると Redis が止まっているように見え、原因が DB なのに Redis を確かめる案内になる。
    Redis が落ちていれば読み取りも処理も進まないので、consumer_stale は今までどおり出る。
    """
    global _last_progress_at
    _last_progress_at = _monotonic()


def consumer_progress_age_sec() -> float | None:
    """
    consumer が最後に進んでからの経過秒数を返す。

    Returns:
        経過秒数（小数第 3 位まで）。まだ一度も読めていなければ None。
    """
    if _last_progress_at is None:
        return None
    return round(_monotonic() - _last_progress_at, 3)


# ─── append_event の連続失敗（GET /health の材料） ─────────────────

# append_event がこの回数続けて失敗したら、記録できていないとみなす。
# WHY: 読み取りが続いていても記録できていなければ「記録している」と言ってはいけない。
#      1 回の失敗（一時的なロックなど）で赤くすると揺れるので、続いたときだけ赤くする。
APPEND_FAILING_AFTER = 3

# 連続失敗数。_process_message だけが書き、/health が読む。同じイベントループで動くのでロックは要らない。
_append_failures = 0


def _record_append_returned() -> None:
    """
    append_event が返ったことを記録する。連続失敗はここで途切れる。

    重複も含む。重複は読み取りだけで返るので書けることの証明にはならないが、DB には届いている。
    """
    global _append_failures
    _append_failures = 0


def _record_append_failure() -> None:
    """append_event がスキーマ不正以外の例外で失敗したことを記録する。"""
    global _append_failures
    _append_failures += 1


def append_failing() -> bool:
    """
    append_event が失敗し続けているかを返す。

    consumer が次に処理したイベントの append_event が返るまで True のまま。新着が来なければ、原因が消えていても
    False に戻らない（実際に書けることを確かめるまでは「記録している」と言わないため）。
    POST /events の append_event は数えない（確かめのイベントを正史へ入れることを勧める形になるため）。
    出口は C2 の再起動か、consumer への新着。
    """
    return _append_failures >= APPEND_FAILING_AFTER


# ─── Consumer Group 作成 ───────────────────────────────────────────

async def _ensure_consumer_group(client: aioredis.Redis) -> None:
    """
    Consumer Group が存在しなければ作成する。
    MKSTREAM: ストリーム自体も存在しなければ作成する。
    BUSYGROUP: 既存グループは正常動作なので無視する。
    """
    stream = _stream_key()
    group = _group_name()
    try:
        await client.xgroup_create(name=stream, groupname=group, id="0", mkstream=True)
        logger.info("Consumer Group 作成: stream=%s group=%s", stream, group)
    except aioredis.ResponseError as exc:
        if "BUSYGROUP" in str(exc):
            logger.info("Consumer Group 既存のためスキップ: stream=%s group=%s", stream, group)
        else:
            raise


# ─── 1 メッセージの処理 ───────────────────────────────────────────

async def _process_message(
    client: aioredis.Redis,
    stream: str,
    group: str,
    consumer: str,
    msg_id: bytes,
    fields: dict[bytes, bytes],
) -> None:
    """
    1 件のメッセージを処理し、成功・失敗問わず XACK する。

    異常系の方針:
      - JSON decode 失敗  → error log + XACK（poison pill 回避）
      - schema 不正        → error log + XACK（poison pill 回避）。連続失敗には数えない
      - append_event 失敗  → error log + XACK（同上）+ 連続失敗に数える
      TODO: 将来は dead-letter ストリームへ退避してから XACK する。
    """
    raw_value = fields.get(b"event")
    if raw_value is None:
        logger.error(
            "メッセージに 'event' フィールドがありません: msg_id=%s fields=%s",
            msg_id,
            list(fields.keys()),
        )
        await client.xack(stream, group, msg_id)
        return

    # JSON decode
    try:
        event = json.loads(raw_value.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        logger.error(
            "JSON decode 失敗（破棄）: msg_id=%s error=%s",
            msg_id,
            exc,
        )
        await client.xack(stream, group, msg_id)
        return

    # append_event（内部でスキーマ検証 + insert）
    try:
        result = await append_event(event)
    except jsonschema.ValidationError as exc:
        # WHY: 1 件の不正なイベントは C2 の故障ではないので数えない。書き込みまで届いていないので、
        #      書けるかどうかも分からない。連続失敗を途切れさせることもしない。
        logger.error(
            "schema 不正（破棄）: msg_id=%s event_id=%s error=%s",
            msg_id,
            event.get("event_id", "?"),
            exc.message,
        )
        await client.xack(stream, group, msg_id)
        return
    except Exception as exc:
        _record_append_failure()
        logger.error(
            "append_event 失敗（破棄）: msg_id=%s event_id=%s error=%s",
            msg_id,
            event.get("event_id", "?"),
            exc,
        )
        await client.xack(stream, group, msg_id)
        return

    _record_append_returned()

    if result["inserted"]:
        logger.info(
            "appended: event_id=%s type=%s stream_id=%s stream_idx=%s",
            result["event_id"],
            event.get("type"),
            result["stream_id"],
            result["stream_idx"],
        )
        # Sprint Axis C: append 成功時のみ embedding Deriver にキュー投入
        # enqueue 内部で event_type フィルタ (utterance.final/llm.final のみ)
        # + C2_EMBED_ENABLED チェックが行われるのでここでは無条件で呼ぶ
        try:
            from .embedder import enqueue_for_embedding
            enqueue_for_embedding(result["event_id"], event.get("type", ""))
        except Exception as exc:
            # キュー操作失敗は XACK を止めてはならない (fail-open)
            logger.warning(
                "embedding enqueue failed (XACK 継続): event_id=%s error=%s",
                result["event_id"], exc,
            )
    else:
        logger.info(
            "duplicate skipped: event_id=%s stream_id=%s",
            result["event_id"],
            result["stream_id"],
        )

    await client.xack(stream, group, msg_id)
    logger.debug("XACK: msg_id=%s", msg_id)


# ─── Consumer ループ ────────────────────────────────────────────────

async def consume_loop() -> None:
    """
    Redis Streams を XREADGROUP でブロッキング読み取りし続けるループ。
    CancelledError を受けたらクリーンアップして終了する。

    REDIS_URL が空文字の場合は Consumer を起動せずに即座に終了する
    （テスト環境 / Redis 未使用時の無害スキップ）。

    XREADGROUP が成功するたびと、1 件の処理が終わるたびに時刻を記録する。読めない間は時刻が進まないので、
    タスクが生きたまま読めなくなった状態を GET /health が見つけられる。
    """
    redis_url = _redis_url()
    if not redis_url:
        logger.info("REDIS_URL 未設定のため Bus consumer をスキップします")
        return

    stream = _stream_key()
    group = _group_name()
    consumer = _consumer_name()

    client: aioredis.Redis = aioredis.from_url(
        _redis_url(),
        decode_responses=False,  # bytes のまま受け取る（JSON decode は自前で行う）
    )

    try:
        await _ensure_consumer_group(client)
        logger.info(
            "Consumer ループ開始: stream=%s group=%s consumer=%s",
            stream,
            group,
            consumer,
        )

        while True:
            # block=2000 ms で最大 10 件ずつ読み取る
            # タイムアウト時は None が返るので continue する
            try:
                response = await client.xreadgroup(
                    groupname=group,
                    consumername=consumer,
                    streams={stream: ">"},
                    count=10,
                    block=2000,
                )
            except aioredis.RedisError as exc:
                logger.error("XREADGROUP エラー（リトライ待機 1s）: %s", exc)
                await asyncio.sleep(1)
                continue

            # 新着なしの空応答も「Redis と話せている」証拠なので成功に数える
            _record_consumer_progress()

            if not response:
                # block タイムアウト: 新着なし → ループ継続
                continue

            for _stream_name, messages in response:
                for msg_id, fields in messages:
                    await _process_message(client, stream, group, consumer, msg_id, fields)
                    _record_consumer_progress()

    except asyncio.CancelledError:
        logger.info("Consumer ループ停止: stream=%s group=%s consumer=%s", stream, group, consumer)
    finally:
        await client.aclose()
