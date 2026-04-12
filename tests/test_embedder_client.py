"""
test_embedder_client.py — Voyage API httpx ラッパーの単体テスト

モック方針:
  - httpx.AsyncClient を MagicMock / AsyncMock で差し替える
  - Voyage API は一度も叩かない (外部ネットワーク不要)
  - 正常系 / 4xx (非リトライ) / 5xx + timeout (リトライ) / 結果 parse をカバー
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from coral_chronicle.embedder_client import (
    DEFAULT_MODEL,
    VoyageAuthError,
    VoyageEmbeddingError,
    _parse_response,
    embed_batch_voyage,
)


# ─── Helpers ────────────────────────────────────────────────────


def _mock_httpx_success(status_code: int = 200, json_body: dict | None = None):
    """httpx.AsyncClient のコンテキストマネージャと post() をモックする。"""
    mock_response = MagicMock()
    mock_response.status_code = status_code
    mock_response.json = MagicMock(return_value=json_body or {})
    mock_response.text = str(json_body or "")

    mock_client = MagicMock()
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)
    mock_client.post = AsyncMock(return_value=mock_response)
    return mock_client, mock_response


def _voyage_response_body(vectors: list[list[float]]) -> dict:
    """Voyage API の正常レスポンス形式を作る。"""
    return {
        "object": "list",
        "data": [
            {"object": "embedding", "embedding": vec, "index": i}
            for i, vec in enumerate(vectors)
        ],
        "usage": {"total_tokens": 100},
    }


# ─── _parse_response ───────────────────────────────────────────


class TestParseResponse:
    def test_single_embedding(self):
        body = _voyage_response_body([[0.1, 0.2, 0.3]])
        result = _parse_response(body, expected_len=1)
        assert result == [[0.1, 0.2, 0.3]]

    def test_multiple_embeddings_preserves_order(self):
        body = _voyage_response_body([[1.0], [2.0], [3.0]])
        result = _parse_response(body, expected_len=3)
        assert result == [[1.0], [2.0], [3.0]]

    def test_reorders_by_index(self):
        """API が index 順で返さなくても index で並び替える。"""
        body = {
            "data": [
                {"embedding": [3.0], "index": 2},
                {"embedding": [1.0], "index": 0},
                {"embedding": [2.0], "index": 1},
            ]
        }
        result = _parse_response(body, expected_len=3)
        assert result == [[1.0], [2.0], [3.0]]

    def test_length_mismatch_raises(self):
        body = _voyage_response_body([[0.1]])
        with pytest.raises(VoyageEmbeddingError, match="expected 2"):
            _parse_response(body, expected_len=2)

    def test_missing_data_field_raises(self):
        with pytest.raises(VoyageEmbeddingError, match="no 'data'"):
            _parse_response({}, expected_len=1)

    def test_invalid_embedding_shape_raises(self):
        body = {"data": [{"embedding": "not-a-list", "index": 0}]}
        with pytest.raises(VoyageEmbeddingError, match="invalid embedding"):
            _parse_response(body, expected_len=1)


# ─── embed_batch_voyage (正常系) ────────────────────────────────


@pytest.mark.asyncio
async def test_success_single_text(monkeypatch):
    """1 件のテキストを送信 → 1 件の embedding が返る。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key-123")
    mock_client, _ = _mock_httpx_success(
        200, _voyage_response_body([[0.1, 0.2, 0.3, 0.4]])
    )

    with patch("httpx.AsyncClient", return_value=mock_client):
        result = await embed_batch_voyage(["テストテキスト"])

    assert result == [[0.1, 0.2, 0.3, 0.4]]
    mock_client.post.assert_awaited_once()
    call_kwargs = mock_client.post.call_args
    body = call_kwargs.kwargs.get("json") or call_kwargs[1].get("json")
    assert body["input"] == ["テストテキスト"]
    assert body["model"] == DEFAULT_MODEL
    assert body["input_type"] == "document"


@pytest.mark.asyncio
async def test_success_batch_texts(monkeypatch):
    """複数件のテキストをバッチ送信 → 同じ順序で返る。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key")
    mock_client, _ = _mock_httpx_success(
        200, _voyage_response_body([[1.0], [2.0], [3.0]])
    )

    with patch("httpx.AsyncClient", return_value=mock_client):
        result = await embed_batch_voyage(["a", "b", "c"])

    assert result == [[1.0], [2.0], [3.0]]


@pytest.mark.asyncio
async def test_input_type_query(monkeypatch):
    """input_type='query' が API request body に反映される。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key")
    mock_client, _ = _mock_httpx_success(
        200, _voyage_response_body([[0.5]])
    )

    with patch("httpx.AsyncClient", return_value=mock_client):
        await embed_batch_voyage(["query text"], input_type="query")

    call_kwargs = mock_client.post.call_args
    body = call_kwargs.kwargs.get("json")
    assert body["input_type"] == "query"


@pytest.mark.asyncio
async def test_custom_model(monkeypatch):
    """model 引数が API request body に反映される。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key")
    mock_client, _ = _mock_httpx_success(
        200, _voyage_response_body([[0.5]])
    )

    with patch("httpx.AsyncClient", return_value=mock_client):
        await embed_batch_voyage(["text"], model="voyage-4-nano")

    body = mock_client.post.call_args.kwargs.get("json")
    assert body["model"] == "voyage-4-nano"


# ─── 認証エラー (401/403) は即座に失敗 ─────────────────────────


@pytest.mark.asyncio
async def test_401_raises_auth_error_no_retry(monkeypatch):
    """401 は VoyageAuthError、リトライしない。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "bad-key")
    mock_client, _ = _mock_httpx_success(
        401, {"error": {"message": "invalid API key"}}
    )

    with patch("httpx.AsyncClient", return_value=mock_client):
        with pytest.raises(VoyageAuthError, match="401"):
            await embed_batch_voyage(["text"], max_retries=3)

    # リトライしていないので post は 1 回だけ
    assert mock_client.post.await_count == 1


@pytest.mark.asyncio
async def test_missing_api_key_raises_auth_error(monkeypatch):
    """VOYAGE_API_KEY 未設定 → VoyageAuthError。"""
    monkeypatch.delenv("VOYAGE_API_KEY", raising=False)

    with pytest.raises(VoyageAuthError, match="VOYAGE_API_KEY"):
        await embed_batch_voyage(["text"])


# ─── 5xx / 429 はリトライ ──────────────────────────────────────


@pytest.mark.asyncio
async def test_retry_on_500_then_success(monkeypatch):
    """500 → 500 → 200 の順で返る場合、最終的に成功。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key")

    # 3 回の mock response を準備
    mock_500 = MagicMock()
    mock_500.status_code = 500
    mock_500.text = "internal server error"

    mock_200 = MagicMock()
    mock_200.status_code = 200
    mock_200.json = MagicMock(return_value=_voyage_response_body([[0.9]]))
    mock_200.text = ""

    mock_client = MagicMock()
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)
    mock_client.post = AsyncMock(side_effect=[mock_500, mock_500, mock_200])

    # sleep を短縮
    with patch("httpx.AsyncClient", return_value=mock_client), \
         patch("asyncio.sleep", AsyncMock()):
        result = await embed_batch_voyage(["x"], max_retries=3)

    assert result == [[0.9]]
    assert mock_client.post.await_count == 3


@pytest.mark.asyncio
async def test_retry_exhausted_raises(monkeypatch):
    """全てのリトライが失敗 → VoyageEmbeddingError。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key")

    mock_500 = MagicMock()
    mock_500.status_code = 503
    mock_500.text = "service unavailable"

    mock_client = MagicMock()
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)
    mock_client.post = AsyncMock(return_value=mock_500)

    with patch("httpx.AsyncClient", return_value=mock_client), \
         patch("asyncio.sleep", AsyncMock()):
        with pytest.raises(VoyageEmbeddingError, match="最終失敗"):
            await embed_batch_voyage(["x"], max_retries=2)

    # max_retries=2 → 試行は初回 + リトライ 2 回 = 合計 3 回
    assert mock_client.post.await_count == 3


@pytest.mark.asyncio
async def test_retry_on_timeout(monkeypatch):
    """httpx.TimeoutException → リトライ、成功。"""
    import httpx
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key")

    mock_200 = MagicMock()
    mock_200.status_code = 200
    mock_200.json = MagicMock(return_value=_voyage_response_body([[0.1]]))
    mock_200.text = ""

    mock_client = MagicMock()
    mock_client.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client.__aexit__ = AsyncMock(return_value=False)
    # 1 回目 timeout、2 回目成功
    mock_client.post = AsyncMock(
        side_effect=[httpx.TimeoutException("timeout"), mock_200]
    )

    with patch("httpx.AsyncClient", return_value=mock_client), \
         patch("asyncio.sleep", AsyncMock()):
        result = await embed_batch_voyage(["x"], max_retries=3)

    assert result == [[0.1]]
    assert mock_client.post.await_count == 2


# ─── 入力バリデーション ────────────────────────────────────────


@pytest.mark.asyncio
async def test_empty_texts_raises_value_error(monkeypatch):
    """texts=[] は ValueError。"""
    monkeypatch.setenv("VOYAGE_API_KEY", "test-key")
    with pytest.raises(ValueError, match="texts は空"):
        await embed_batch_voyage([])
