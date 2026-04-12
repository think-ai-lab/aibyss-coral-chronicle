"""
embedder_client.py — Voyage AI Embeddings API の async クライアント

Sprint Axis C (v0.2) の核。Voyage AI の公式 REST API を httpx で直叩きする
純粋な HTTP クライアント。voyageai SDK に依存しないことで:
  - C2 の async コードベースと相性が良い (AsyncClient)
  - リトライ/バックオフを自前制御できる
  - 依存が httpx 1 つだけで軽い

【対応モデル】
  - voyage-4-large (default, 1024 次元)
  - voyage-4, voyage-4-lite, voyage-4-nano 等も同じ API で切替可能

【環境変数】
  VOYAGE_API_KEY        (必須): Voyage AI のシークレットキー
  C2_EMBEDDING_MODEL    (default "voyage-4-large"): 使うモデル
  C2_EMBED_TIMEOUT_S    (default 30): 1 リクエストのタイムアウト秒
  C2_EMBED_RETRY_MAX    (default 3):  最大リトライ回数 (429/5xx/timeout 対応)

【API 契約】
  POST https://api.voyageai.com/v1/embeddings
  Authorization: Bearer <VOYAGE_API_KEY>
  Body: {"input": [...], "model": "voyage-4-large", "input_type": "document"|"query"}
  Response: {"data": [{"embedding": [...]}, ...], "usage": {...}}
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Literal

logger = logging.getLogger("coral_chronicle.embedder_client")


VOYAGE_API_URL = "https://api.voyageai.com/v1/embeddings"
DEFAULT_MODEL = "voyage-4-large"
DEFAULT_TIMEOUT_S = 30.0
DEFAULT_MAX_RETRIES = 3

# Voyage AI の推奨値: document (蓄積済みデータ) / query (検索クエリ)
# 検索精度を最大化するため input_type を区別することが推奨されている
InputType = Literal["document", "query"]


class VoyageEmbeddingError(RuntimeError):
    """Voyage API の呼び出しが最終的に失敗した場合に投げる例外。"""


class VoyageAuthError(VoyageEmbeddingError):
    """API キー関連の失敗 (401/403)。リトライしても回復しない。"""


async def embed_batch_voyage(
    texts: list[str],
    *,
    model: str | None = None,
    input_type: InputType = "document",
    api_key: str | None = None,
    timeout_s: float | None = None,
    max_retries: int | None = None,
) -> list[list[float]]:
    """
    Voyage AI の embeddings API を呼んで各 text のベクトルを返す。

    Args:
        texts:       埋め込みたいテキストのリスト (最大 1000 件、voyage-4-large は
                     合計 120K tokens まで)
        model:       Voyage のモデル名。None なら env C2_EMBEDDING_MODEL、
                     それも無ければ "voyage-4-large"
        input_type:  "document" (保存用) or "query" (検索用)。推奨される使い分け:
                     保存時は "document"、検索時は "query"
        api_key:     None なら env VOYAGE_API_KEY を読む
        timeout_s:   None なら env C2_EMBED_TIMEOUT_S または 30 秒
        max_retries: None なら env C2_EMBED_RETRY_MAX または 3 回

    Returns:
        texts と同じ順序・長さの list[list[float]] (各 vector)

    Raises:
        ValueError:             空の texts を渡した場合
        VoyageAuthError:        401/403 (設定ミス)。リトライせず即失敗
        VoyageEmbeddingError:   リトライ上限到達 or 想定外エラー
    """
    if not texts:
        raise ValueError("embed_batch_voyage: texts は空にできません")

    try:
        import httpx
    except ImportError as exc:
        raise VoyageEmbeddingError(
            f"httpx が必要です (pip install httpx): {exc}"
        ) from exc

    # ── 設定値の解決 ─────────────────────────────────────────────
    resolved_key = api_key or os.environ.get("VOYAGE_API_KEY", "").strip()
    if not resolved_key:
        raise VoyageAuthError(
            "VOYAGE_API_KEY が未設定です。.env に設定してください。"
        )

    resolved_model = model or os.environ.get("C2_EMBEDDING_MODEL", DEFAULT_MODEL)
    resolved_timeout = (
        timeout_s
        if timeout_s is not None
        else float(os.environ.get("C2_EMBED_TIMEOUT_S", DEFAULT_TIMEOUT_S))
    )
    resolved_retries = (
        max_retries
        if max_retries is not None
        else int(os.environ.get("C2_EMBED_RETRY_MAX", DEFAULT_MAX_RETRIES))
    )

    headers = {
        "Authorization": f"Bearer {resolved_key}",
        "Content-Type": "application/json",
    }
    body = {
        "input": texts,
        "model": resolved_model,
        "input_type": input_type,
    }

    last_exc: Exception | None = None
    for attempt in range(resolved_retries + 1):
        try:
            async with httpx.AsyncClient(timeout=resolved_timeout) as client:
                resp = await client.post(VOYAGE_API_URL, headers=headers, json=body)

            if resp.status_code == 200:
                data = resp.json()
                embeddings = _parse_response(data, expected_len=len(texts))
                if attempt > 0:
                    logger.info(
                        "Voyage API retry %d/%d succeeded (model=%s n=%d)",
                        attempt, resolved_retries, resolved_model, len(texts),
                    )
                return embeddings

            # 4xx (設定ミス系): リトライしない
            if resp.status_code in (400, 401, 403):
                detail = _safe_error_detail(resp)
                raise VoyageAuthError(
                    f"Voyage API {resp.status_code}: {detail}"
                )

            # 429 / 5xx / その他リトライ対象
            detail = _safe_error_detail(resp)
            last_exc = VoyageEmbeddingError(
                f"Voyage API {resp.status_code}: {detail}"
            )
            logger.warning(
                "Voyage API attempt %d/%d failed with %d, will retry if possible: %s",
                attempt + 1, resolved_retries + 1, resp.status_code, detail,
            )

        except VoyageAuthError:
            # 即座に再送される
            raise

        except (httpx.TimeoutException, httpx.ConnectError) as exc:
            last_exc = exc
            logger.warning(
                "Voyage API attempt %d/%d network error: %s",
                attempt + 1, resolved_retries + 1, exc,
            )

        # ── バックオフ ───────────────────────────────────────────
        if attempt < resolved_retries:
            # 指数バックオフ: 1s, 2s, 4s...
            sleep_s = float(2 ** attempt)
            await asyncio.sleep(sleep_s)

    # すべての試行失敗
    raise VoyageEmbeddingError(
        f"Voyage API 最終失敗 (retries={resolved_retries}): {last_exc}"
    ) from last_exc


def _parse_response(data: dict, expected_len: int) -> list[list[float]]:
    """
    Voyage API のレスポンス JSON を parse して vector リストを返す。

    期待形式:
      {"data": [{"embedding": [...], "index": 0}, {"embedding": [...], "index": 1}, ...]}

    "index" フィールドでソートして、入力と同じ順序に並び替える。
    """
    items = data.get("data")
    if not isinstance(items, list):
        raise VoyageEmbeddingError(
            f"Voyage API response has no 'data' list: {data!r}"
        )

    if len(items) != expected_len:
        raise VoyageEmbeddingError(
            f"Voyage API returned {len(items)} embeddings but expected {expected_len}"
        )

    # index でソート (通常は順序通りだが念のため)
    try:
        sorted_items = sorted(items, key=lambda x: x.get("index", 0))
    except (TypeError, KeyError) as exc:
        raise VoyageEmbeddingError(
            f"Voyage API response items malformed: {exc}"
        ) from exc

    embeddings: list[list[float]] = []
    for item in sorted_items:
        vec = item.get("embedding")
        if not isinstance(vec, list) or not all(isinstance(x, (int, float)) for x in vec):
            raise VoyageEmbeddingError(
                f"Voyage API response item has invalid embedding: {item!r}"
            )
        embeddings.append([float(x) for x in vec])

    return embeddings


def _safe_error_detail(resp) -> str:
    """httpx レスポンスから安全にエラー詳細を取り出す (長すぎる body を切り詰める)。"""
    try:
        text = resp.text
    except Exception:
        return f"<body read failed, status={resp.status_code}>"
    if len(text) > 500:
        return text[:500] + "...(truncated)"
    return text
