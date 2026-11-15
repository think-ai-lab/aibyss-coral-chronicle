"""
tests/conftest.py — テスト共通フィクスチャ
"""

import os
import tempfile
from pathlib import Path

import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport

# テスト用に一時 DB を使う
@pytest.fixture(autouse=True)
def use_temp_db(tmp_path, monkeypatch):
    db_file = str(tmp_path / "test_c2.db")
    monkeypatch.setenv("C2_DB_PATH", db_file)
    # schema_path も確実に解決できるよう環境変数で指定
    # aibyss-workspace が兄弟ディレクトリにある場合は自動探索も動くが、
    # CI 等での安定動作のため conftest で解決パスを設定しておく
    here = Path(__file__).resolve().parent
    candidate = here.parents[2] / "aibyss-workspace" / "specs" / "event-envelope-0.1.schema.json"
    if candidate.is_file():
        monkeypatch.setenv("AIBYSS_SCHEMA_PATH", str(candidate))
    # REDIS_URL を空にして Bus consumer を無効化（テストは Redis 不要）
    monkeypatch.setenv("REDIS_URL", "")
    # ログファイル出力を無効化 (テスト中に実ファイルを作らない)
    monkeypatch.setenv("C2_LOG_TO_FILE", "false")
    # Sprint Axis C: テスト中は Voyage API を呼ばせない (VOYAGE_API_KEY を空に)
    # /retrieve は自動的に LIKE fallback に降格する。
    # semantic 経路をテストするテストは monkeypatch.setattr で embed_batch_voyage を差し替える
    monkeypatch.setenv("VOYAGE_API_KEY", "")
    # WHY: 既定のモデルを前提にするテストがある。親シェルに残った値 (run スクリプトは env ファイルを
    #      プロセス環境へ読み込む) で正常なテストが赤くならないよう、既定へ戻す。
    monkeypatch.delenv("C2_EMBEDDING_MODEL", raising=False)
    # Deriver もテスト中は自動起動させない (個別テストで手動制御)
    monkeypatch.setenv("C2_EMBED_ENABLED", "false")
    yield


@pytest.fixture
def base_event() -> dict:
    """最小限の有効な Event Envelope v0.1"""
    return {
        "ver": "0.1",
        "event_id": "a1b2c3d4-0001-4000-8000-aabbccddeeff",
        "ts": "2026-03-08T10:00:00.000Z",
        "stream_id": "stream-test-001",
        "session_id": "sess-test-001",
        "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
        "type": "utterance.final",
        "source": "lab-lounge",
        "payload": {
            "text": "テスト発話",
            "confidence": 0.97,
            "lang": "ja-JP",
            "duration_ms": 1000,
        },
    }


@pytest_asyncio.fixture
async def client():
    """FastAPI テストクライアント"""
    # DB を先に初期化してからアプリを起動する
    from coral_chronicle.db import init_db, _VALIDATOR
    import coral_chronicle.db as db_module
    # validator キャッシュをリセット（テスト間で状態が残らないよう）
    db_module._VALIDATOR = None
    db_module._idx_lock = None
    await init_db()

    from coral_chronicle.main import app
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as c:
        yield c
