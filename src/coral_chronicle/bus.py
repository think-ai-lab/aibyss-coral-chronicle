"""
bus.py — Redis Streams Consumer

責務:
  - Consumer Group を作成する（BUSYGROUP は正常として無視する。消えていたら作り直す）
  - XREADGROUP で読み取り、Event Envelope を append_event() に渡す
  - 保存できた（新規でも重複でも）ら XACK する。保存に失敗した分は XACK せず、PEL に残して読み直す（G-5）
  - 直しようがないメッセージ（event フィールドの欠落、JSON 不正、オブジェクトでない JSON、スキーマ不正）は、
    エラーログを出して XACK する（poison pill 回避）
  - 同じ 1 件の保存が何度も失敗し、しかも DB には書けるときだけ、その 1 件を隔離（エラーログ + XACK）して後ろを進める
  - Redis の切断、タイムアウト、group の消失では終わらず、待ってから group の作成からやり直す
  - 他の consumer 名（旧版のプロセス ID 入りの名前など）が残した未 ack を引き取る
  - consumer が進んだ時刻（XREADGROUP の成功、1 件の処理の完了）を記録する（GET /health が鮮度を判定する材料）
  - append_event の連続失敗数を数える（GET /health が「記録できていない」を判定する材料）

【読む順番】
  毎周、まず自分の PEL（id 0: 配信済みで未 ack の分）を読み、空になってから新着（>）を読む。
  PEL の先頭の保存が失敗したら、新着を読まずに待ち、同じ先頭からやり直す。
  WHY: stream_idx の順を Redis の順と揃える（G-3）。障害の間に届いた分は Redis に未配信のまま残るので、
  PEL も膨らまない。DB を直せば、C2 を再起動しなくても続きから追いつく。

【Redis Streams メッセージ規約 (v0.1)】
  XADD <stream_key> * event '<Event Envelope JSON 文字列>'
  フィールドは "event" の 1 つのみ。値は Event Envelope の JSON 文字列。
  例:
    XADD aibyss:events * event '{"ver":"0.1","event_id":"...","type":"utterance.final",...}'

【将来注意】
  隔離は今はエラーログと XACK だけで、元のメッセージは Redis のストリームに残る。
  dead-letter ストリームへ XADD してから XACK する方式は先送りしている（Notion の課題）。
"""

import asyncio
import json
import logging
import os
import socket
import sqlite3
import time

import jsonschema
import redis.asyncio as aioredis

from .db import append_event, probe_db_writable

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
    """
    consumer 名を返す。既定は c2-<ホスト名>。

    WHY: プロセス ID を入れない。名前が同じなら、再起動した C2 は前のプロセスが ack しないまま残した分
    （PEL）を、自分の分として読み直せる。名前は group ごとなので、dev と prod の C2 は混ざらない。
    """
    return os.environ.get("REDIS_CONSUMER_NAME") or f"c2-{socket.gethostname()}"


# 1 回の読み取りの上限件数と、新着を待つ時間。
_READ_COUNT = 10
_READ_BLOCK_MS = 2000

# 再試行の待ち（秒）。失敗が続くと 1 → 2 → 4 秒と延ばし、上限で止める。
# WHY: 上限を鮮度の判定（CONSUMER_STALE_AFTER_SEC）より短くする。待っている間は読み取りが進まないので、
#      上限が 10 秒を超えると、DB の失敗の最中に「Redis が止まっている（consumer_stale）」と取り違える。
_RETRY_INITIAL_SEC = 1.0
_RETRY_MAX_SEC = 5.0

# 同じ 1 件の保存がこの回数失敗し、しかも DB に書けるなら、その 1 件だけの問題（毒）とみなして隔離する。
# WHY: 隔離しないと、壊れた 1 件が先頭に居座って後ろが進まない。DB 全体が書けないときは隔離せず待つ
#      （長い障害でも正史を捨てない）。
MAX_APPEND_ATTEMPTS = 5

# sqlite3 の例外のうち、その 1 件の中身が原因になりうるもの（制約違反、大きすぎる値）。
# これ以外の sqlite3.DatabaseError（OperationalError、破損など）は DB 全体の故障とみなす（_is_database_side）。
_PER_EVENT_DB_ERRORS = (sqlite3.IntegrityError, sqlite3.DataError)

# 他の consumer 名の未 ack を引き取るまでの待ち（ミリ秒）。
# WHY: 動いている別の consumer が処理している最中の分を横取りしないよう、しばらく放置されたものだけを引き取る。
_ORPHAN_MIN_IDLE_MS = 30_000

# XAUTOCLAIM を何ページまで送るか。応答が想定外でも回り続けないための上限。
_ORPHAN_MAX_PAGES = 1000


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


def _clear_append_failures() -> None:
    """
    連続失敗を途切れさせる。新しいイベントを書けたとき、または DB に書けることを確かめたときに呼ぶ。

    重複では呼ばない。重複は読み取りだけで返るので、書ける証明にならない。保存に失敗した分は ack せずに
    読み直すので、保存済みの分も重複として届く。重複で途切れると、書けないままでも 503 が消えてしまう。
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

    consumer が次に新しいイベントを書けるまで True のまま。保存に失敗した分は ack せずに待って読み直すので、
    原因が消えれば読み直しの中で書けて、C2 を再起動しなくても False に戻る。
    POST /events の append_event は数えない（確かめのイベントを正史へ入れることを勧める形になるため）。
    """
    return _append_failures >= APPEND_FAILING_AFTER


# ─── Consumer Group 作成と、未 ack の引き取り ──────────────────────

async def _ensure_consumer_group(client: aioredis.Redis) -> None:
    """
    Consumer Group が存在しなければ作成する。

    MKSTREAM: ストリーム自体も存在しなければ作成する。
    BUSYGROUP: 既存グループは正常動作なので無視する（G-4）。
    つなぎ直すたびに呼ぶ。Redis のデータごと group が消えていたとき（NOGROUP）も、ここで作り直して先頭から読む
    （保存済みの分は重複として片付く）。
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


async def _claim_orphans(client: aioredis.Redis, stream: str, group: str, consumer: str) -> None:
    """
    他の consumer 名が ack しないまま残した分を、自分の PEL へ引き取る。

    旧版の C2 は consumer 名にプロセス ID を入れていたので、落ちたプロセスの未 ack は誰にも読み直されずに残る。
    引き取った分は、次に自分の PEL を読むときに処理される（保存済みなら重複として片付く）。

    WHY: justid を使わない。redis-py の justid は次の位置を捨てて ID だけを返すので、ページを送れない。
    """
    start: bytes | str = "0-0"
    claimed = 0
    for _ in range(_ORPHAN_MAX_PAGES):
        response = await client.xautoclaim(
            stream, group, consumer, min_idle_time=_ORPHAN_MIN_IDLE_MS, start_id=start, count=100,
        )
        if not isinstance(response, (list, tuple)) or len(response) < 2:
            break
        next_start, messages = response[0], response[1]
        claimed += len(messages or [])
        if next_start in (b"0-0", "0-0") or next_start == start:
            break
        start = next_start
    if claimed:
        logger.warning(
            "ack されないまま残っていた %d 件を引き取りました（処理済みなら重複として片付きます）: stream=%s group=%s consumer=%s",
            claimed, stream, group, consumer,
        )


# ─── 1 メッセージの処理 ───────────────────────────────────────────

def _is_database_side(exc: BaseException) -> bool:
    """
    append_event の例外が、DB 全体の故障（ロック、容量不足、I/O、読み取り専用、破損）に由来するなら True を返す。

    WHY: 毒の隔離の前の書き込み確認（db.probe_db_writable）は 0 行の UPDATE で、ページを書かない。
    容量不足や書き込みの I/O の失敗では「書ける」と答え、ロックが 5 回目の失敗の直後に解けたときも「書ける」と
    答える。その確認だけで隔離すると、DB が直るまで後ろの event も 1 件ずつ捨て、正史に穴が開く。
    例外の型でも分け、その 1 件の中身が原因になりうる例外（制約違反、大きすぎる値、型の誤りなど）だけを毒の候補にする。
    OSError は event の中身と関係がないので DB 側に数える。
    """
    if isinstance(exc, OSError):
        return True
    return isinstance(exc, sqlite3.DatabaseError) and not isinstance(exc, _PER_EVENT_DB_ERRORS)


async def _process_message(
    client: aioredis.Redis,
    stream: str,
    group: str,
    consumer: str,
    msg_id: bytes,
    fields: dict[bytes, bytes] | None,
    attempt: int = 1,
) -> bool:
    """
    1 件のメッセージを処理する。

    異常系の方針:
      - fields が空か None（PEL に残ったまま、ストリームからは消された）→ error log + XACK
      - event フィールドの欠落、JSON 不正、オブジェクトでない JSON → error log + XACK（直しようがない）
      - スキーマ不正 → error log + XACK。連続失敗には数えない（C2 の故障ではない）
      - append_event のそれ以外の例外 → error log。XACK しない。連続失敗に数える。
        同じ 1 件が MAX_APPEND_ATTEMPTS 回目も失敗し、例外が DB 全体の故障の型でなく（_is_database_side）、
        DB には書けるなら、隔離（error log + XACK）する

    Args:
        attempt: この 1 件を処理するのが何回目か（1 から）。

    Returns:
        True なら片付いた（保存した、重複だった、捨てた、隔離した）。XACK 済み。
        False なら保存に失敗した。XACK していないので PEL に残り、待ってから読み直す。

    Raises:
        redis.exceptions.RedisError: XACK に失敗したとき。呼び出し側が待ってから読み直す
            （保存済みなら重複として片付く）。
    """
    # WHY 空も見る: redis-py 7.3 は、PEL に残ったままストリームから消された entry を (id, {}) で返す（None ではない）。
    #     XADD はフィールドを 1 つ以上要るので、空は消されたものだけ。
    if not fields:
        logger.error("PEL に残っていたメッセージが、ストリームから消えています（破棄）: msg_id=%s", msg_id)
        await client.xack(stream, group, msg_id)
        return True

    raw_value = fields.get(b"event")
    if raw_value is None:
        logger.error(
            "メッセージに 'event' フィールドがありません（破棄）: msg_id=%s fields=%s",
            msg_id,
            list(fields.keys()),
        )
        await client.xack(stream, group, msg_id)
        return True

    # JSON decode
    # WHY ValueError と RecursionError: JSONDecodeError と UnicodeDecodeError は ValueError の子。4300 桁を超える整数は
    #     JSONDecodeError でない ValueError、深い入れ子は RecursionError になる。握らないと consumer が止まり、
    #     PEL の先頭に残るので、再起動しても同じ 1 件で止まり続ける。
    try:
        event = json.loads(raw_value.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        logger.error(
            "JSON decode 失敗（破棄）: msg_id=%s error=%s",
            msg_id,
            exc,
        )
        await client.xack(stream, group, msg_id)
        return True

    # WHY: スキーマ検証やログで event.get を呼ぶ前に分ける。配列などは get を持たず、例外で consumer が止まる。
    if not isinstance(event, dict):
        logger.error("JSON がオブジェクトではありません（破棄）: msg_id=%s type=%s", msg_id, type(event).__name__)
        await client.xack(stream, group, msg_id)
        return True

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
        return True
    except Exception as exc:
        _record_append_failure()
        # DB 全体の故障の型なら、何回目でも隔離しない（書き込み確認も呼ばない）。_is_database_side を参照。
        if attempt >= MAX_APPEND_ATTEMPTS and not _is_database_side(exc):
            probe = await probe_db_writable()
            if probe.status == "ok":
                logger.error(
                    "隔離: 同じイベントの保存が %d 回失敗し、DB には書けるので、この 1 件だけの問題とみなして ack します"
                    "（元のメッセージは Redis のストリームに残っています）: msg_id=%s event_id=%s type=%s error=%r",
                    attempt,
                    msg_id,
                    event.get("event_id", "?"),
                    event.get("type", "?"),
                    exc,
                )
                await client.xack(stream, group, msg_id)
                # 書けることは確かめたので、連続失敗を途切れさせる
                _clear_append_failures()
                return True
        logger.error(
            "append_event 失敗（ack せず、待ってから読み直す。%d 回目）: msg_id=%s event_id=%s error=%r",
            attempt,
            msg_id,
            event.get("event_id", "?"),
            exc,
        )
        return False

    if result["inserted"]:
        _clear_append_failures()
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
    return True


# ─── 読み取りと 1 周の処理 ─────────────────────────────────────────

def _messages_of(response) -> list:
    """
    XREADGROUP の戻り（RESP2: [[stream, [(id, fields), ...]], ...]）から、メッセージを順に取り出す。

    新着なしの None と空の一覧は、どちらも空として返す。
    """
    if not response:
        return []
    messages: list = []
    for _stream_name, entries in response:
        messages.extend(entries or [])
    return messages


async def _process_batch(
    client: aioredis.Redis,
    stream: str,
    group: str,
    consumer: str,
    messages: list,
    attempts: dict[bytes, int],
) -> bool:
    """
    読み取った分を順に処理する。保存に失敗した 1 件で止める。

    WHY: 失敗した 1 件を飛ばして後ろを保存すると、stream_idx の順が Redis の順と入れ替わる。止めた後ろの分は
    PEL に残り、次の周で自分の PEL を読むときに、失敗した 1 件から順に読み直される。

    Args:
        attempts: 保存に失敗した msg_id ごとの試行回数。片付いたら消す。

    Returns:
        保存に失敗した 1 件で止まったら True。
    """
    for msg_id, fields in messages:
        attempt = attempts.get(msg_id, 0) + 1
        handled = await _process_message(client, stream, group, consumer, msg_id, fields, attempt=attempt)
        _record_consumer_progress()
        if not handled:
            attempts[msg_id] = attempt
            return True
        attempts.pop(msg_id, None)
    return False


async def _read_and_process(
    client: aioredis.Redis,
    stream: str,
    group: str,
    consumer: str,
    attempts: dict[bytes, int],
) -> bool:
    """
    自分の PEL を先に読み、空なら新着を読んで処理する（1 周分）。

    Returns:
        保存に失敗した 1 件で止まったら True（呼び出し側が待ってから、同じ先頭を読み直す）。
    """
    pending = _messages_of(
        await client.xreadgroup(
            groupname=group, consumername=consumer, streams={stream: "0"}, count=_READ_COUNT,
        )
    )
    _record_consumer_progress()
    if pending:
        return await _process_batch(client, stream, group, consumer, pending, attempts)

    fresh = _messages_of(
        await client.xreadgroup(
            groupname=group, consumername=consumer, streams={stream: ">"}, count=_READ_COUNT, block=_READ_BLOCK_MS,
        )
    )
    # 新着なしの空応答も「Redis と話せている」証拠なので成功に数える
    _record_consumer_progress()
    if not fresh:
        return False
    return await _process_batch(client, stream, group, consumer, fresh, attempts)


# ─── Consumer ループ ────────────────────────────────────────────────

async def consume_loop() -> None:
    """
    Redis Streams を読み続けるループ。CancelledError を受けたらクリーンアップして終了する。

    REDIS_URL が空文字の場合は Consumer を起動せずに即座に終了する
    （テスト環境 / Redis 未使用時の無害スキップ）。

    Redis の切断、タイムアウト、group の消失（NOGROUP）では終わらない。待ってから、group の作成と未 ack の
    引き取りからやり直す。保存に失敗した 1 件があれば、待ってからその 1 件を読み直す。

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

    # WHY: protocol=2 を明示する。RESP3 では XREADGROUP の戻りが dict になり、_messages_of の読み方が黙って壊れる
    #      （redis-py の既定が変わっても挙動を変えないため）。応答の形を変える指定（legacy_responses など）も書かない。
    #      socket_timeout は BLOCK（2 秒）より長くする。Redis が接続を保ったまま答えなくなったとき、読み取りが
    #      返らないまま止まらず、例外にしてつなぎ直すため。
    client: aioredis.Redis = aioredis.from_url(
        redis_url,
        decode_responses=False,  # bytes のまま受け取る（JSON decode は自前で行う）
        protocol=2,
        socket_connect_timeout=5,
        socket_timeout=5,
    )

    retry_delay = _RETRY_INITIAL_SEC
    attempts: dict[bytes, int] = {}
    try:
        while True:
            try:
                await _ensure_consumer_group(client)
                await _claim_orphans(client, stream, group, consumer)
                logger.info(
                    "Consumer ループ開始: stream=%s group=%s consumer=%s",
                    stream,
                    group,
                    consumer,
                )
                while True:
                    stuck = await _read_and_process(client, stream, group, consumer, attempts)
                    if not stuck:
                        retry_delay = _RETRY_INITIAL_SEC
                        continue
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, _RETRY_MAX_SEC)
            except aioredis.RedisError as exc:
                logger.error(
                    "Redis の読み書きに失敗しました（%.1f 秒待って、group の作成からやり直します）: %s",
                    retry_delay,
                    exc,
                )
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, _RETRY_MAX_SEC)

    except asyncio.CancelledError:
        logger.info("Consumer ループ停止: stream=%s group=%s consumer=%s", stream, group, consumer)
    finally:
        await client.aclose()
