"""
test_log_setup.py — log_setup モジュールのテスト

検証観点:
  - setup_logging() がファイルログハンドラを追加する
  - C2_LOG_TO_FILE=false でファイル出力しない
  - C2_LOG_PROFILE の解決順序 (env 明示 > C2_API_PORT 自動判定 > default)
  - log_requests_middleware が URL デコード済みでログを出す
"""

import logging
from unittest.mock import AsyncMock, MagicMock

import pytest

from coral_chronicle.log_setup import (
    _resolve_profile,
    access_logger,
    log_requests_middleware,
    setup_logging,
)


# ─── _resolve_profile ────────────────────────────────────────────


class TestResolveProfile:
    def test_explicit_env_overrides(self, monkeypatch):
        monkeypatch.setenv("C2_LOG_PROFILE", "custom-name")
        monkeypatch.setenv("C2_API_PORT", "8100")
        assert _resolve_profile() == "custom-name"

    def test_port_8100_maps_to_prod(self, monkeypatch):
        monkeypatch.delenv("C2_LOG_PROFILE", raising=False)
        monkeypatch.setenv("C2_API_PORT", "8100")
        assert _resolve_profile() == "prod"

    def test_port_8101_maps_to_dev(self, monkeypatch):
        monkeypatch.delenv("C2_LOG_PROFILE", raising=False)
        monkeypatch.setenv("C2_API_PORT", "8101")
        assert _resolve_profile() == "dev"

    def test_other_port_maps_to_port_prefix(self, monkeypatch):
        monkeypatch.delenv("C2_LOG_PROFILE", raising=False)
        monkeypatch.setenv("C2_API_PORT", "9999")
        assert _resolve_profile() == "port9999"

    def test_no_port_returns_default(self, monkeypatch):
        monkeypatch.delenv("C2_LOG_PROFILE", raising=False)
        monkeypatch.delenv("C2_API_PORT", raising=False)
        assert _resolve_profile() == "default"


# ─── setup_logging ───────────────────────────────────────────────


class TestSetupLogging:
    def test_file_disabled_when_env_false(self, monkeypatch, tmp_path):
        monkeypatch.setenv("C2_LOG_TO_FILE", "false")
        monkeypatch.setenv("C2_LOG_DIR", str(tmp_path))
        result = setup_logging()
        assert result is None

    def test_file_enabled_creates_log_file(self, monkeypatch, tmp_path):
        monkeypatch.setenv("C2_LOG_TO_FILE", "true")
        monkeypatch.setenv("C2_LOG_DIR", str(tmp_path))
        monkeypatch.setenv("C2_LOG_PROFILE", "testprof")

        result = setup_logging()
        try:
            assert result is not None
            assert result.parent == tmp_path
            assert "c2_testprof_" in result.name
            assert result.suffix == ".log"
            assert result.exists()
        finally:
            # Teardown: FileHandler を閉じて log_dir をクリーンにする
            root_logger = logging.getLogger()
            for h in list(root_logger.handlers):
                if isinstance(h, logging.FileHandler):
                    h.close()
                    root_logger.removeHandler(h)

    def test_log_level_applied(self, monkeypatch, tmp_path):
        monkeypatch.setenv("C2_LOG_TO_FILE", "false")
        monkeypatch.setenv("C2_LOG_LEVEL", "WARNING")
        setup_logging()
        assert logging.getLogger().level == logging.WARNING

    def test_uvicorn_access_silenced(self, monkeypatch):
        monkeypatch.setenv("C2_LOG_TO_FILE", "false")
        setup_logging()
        uvicorn_access = logging.getLogger("uvicorn.access")
        assert uvicorn_access.level >= logging.WARNING
        assert uvicorn_access.propagate is False


# ─── log_requests_middleware ─────────────────────────────────────


class _FakeURL:
    def __init__(self, path: str, query: str = ""):
        self.path = path
        self.query = query


class _FakeClient:
    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port


class _FakeRequest:
    def __init__(self, method: str, path: str, query: str = ""):
        self.method = method
        self.url = _FakeURL(path, query)
        self.client = _FakeClient("127.0.0.1", 12345)


class _FakeResponse:
    def __init__(self, status_code: int):
        self.status_code = status_code


@pytest.mark.asyncio
async def test_middleware_logs_decoded_japanese(caplog):
    """日本語を含む URL エンコードされたパスがデコードされてログに出る。"""
    # URL エンコードされた「今日の東京の天気」を含む GET /retrieve?q=...
    encoded_query = "q=%E4%BB%8A%E6%97%A5%E3%81%AE%E6%9D%B1%E4%BA%AC%E3%81%AE%E5%A4%A9%E6%B0%97&k=3"
    request = _FakeRequest("GET", "/retrieve", encoded_query)
    response = _FakeResponse(200)

    async def call_next(_req):
        return response

    with caplog.at_level(logging.INFO, logger="coral_chronicle.access"):
        result = await log_requests_middleware(request, call_next)

    assert result is response
    # ログメッセージに日本語 (デコード済み) が含まれる
    log_messages = [r.getMessage() for r in caplog.records]
    assert any("今日の東京の天気" in msg for msg in log_messages), \
        f"デコード済みの日本語がログに含まれていない: {log_messages}"
    # URL エンコード形式 (%E4...) は含まれていない
    assert not any("%E4%BB%8A" in msg for msg in log_messages), \
        "URL エンコード形式のまま記録されている"


@pytest.mark.asyncio
async def test_middleware_logs_method_and_status(caplog):
    """HTTP メソッドとステータスコードがログに含まれる。"""
    request = _FakeRequest("POST", "/events")
    response = _FakeResponse(201)

    async def call_next(_req):
        return response

    with caplog.at_level(logging.INFO, logger="coral_chronicle.access"):
        await log_requests_middleware(request, call_next)

    messages = [r.getMessage() for r in caplog.records]
    assert any("POST" in m and "/events" in m and "201" in m for m in messages)


@pytest.mark.asyncio
async def test_middleware_logs_exception_as_500(caplog):
    """ハンドラが例外を投げた場合 500 としてログに残し、例外は再送される。"""
    request = _FakeRequest("GET", "/broken")

    async def call_next(_req):
        raise RuntimeError("intentional test error")

    with caplog.at_level(logging.INFO, logger="coral_chronicle.access"):
        with pytest.raises(RuntimeError, match="intentional"):
            await log_requests_middleware(request, call_next)

    messages = [r.getMessage() for r in caplog.records]
    assert any("/broken" in m and "500" in m for m in messages)


@pytest.mark.asyncio
async def test_middleware_no_query_string_no_extra_marker(caplog):
    """クエリなしのリクエストでは '?' が付かない。"""
    request = _FakeRequest("GET", "/timeline")
    response = _FakeResponse(200)

    async def call_next(_req):
        return response

    with caplog.at_level(logging.INFO, logger="coral_chronicle.access"):
        await log_requests_middleware(request, call_next)

    messages = [r.getMessage() for r in caplog.records]
    # /timeline" (末尾に ? なし) が含まれるべき
    assert any('GET /timeline"' in m for m in messages), \
        f"クエリなし時の形式が期待と違う: {messages}"
