"""
log_setup.py — Coral Chronicle のロギング初期化

責務:
  - コンソール出力のフォーマット統一 (タイムスタンプ + レベル + logger + メッセージ)
  - ファイル出力 (C2_LOG_TO_FILE=true 時、logs/c2_{profile}_{timestamp}.log)
  - uvicorn.access ロガーの抑制 (日本語文字列が URL エンコードされたまま出るため)
  - カスタムアクセスログミドルウェアで URL デコード済みのリクエスト行を記録

環境変数:
  C2_LOG_TO_FILE  (default true):  ファイルログ出力を有効にする
  C2_LOG_DIR      (default ./logs): ログディレクトリ
  C2_LOG_LEVEL    (default INFO):   ルートロガーレベル
  C2_LOG_PROFILE  (default auto):   ログファイル名プレフィックス (auto の場合 C2_API_PORT から導出)
"""

from __future__ import annotations

import logging
import os
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import unquote

# ─── アクセスログ用のロガー ───────────────────────────────────────
access_logger = logging.getLogger("coral_chronicle.access")


def _resolve_profile() -> str:
    """
    ログファイル名に含めるプロファイル識別子を決定する。

    優先順位:
      1. C2_LOG_PROFILE env var (明示指定)
      2. C2_API_PORT から導出 (8100 → 'prod'、8101 → 'dev'、その他 → 'port{N}')
      3. fallback: 'default'
    """
    profile = os.environ.get("C2_LOG_PROFILE", "").strip()
    if profile:
        return profile

    port = os.environ.get("C2_API_PORT", "").strip()
    if port == "8100":
        return "prod"
    if port == "8101":
        return "dev"
    if port:
        return f"port{port}"

    return "default"


def setup_logging() -> Path | None:
    """
    ロギングを初期化する。lifespan 起動時に 1 回呼ぶ。

    Returns:
        ファイルログが有効な場合はログファイルのパス、無効な場合は None。
    """
    log_level_str = os.environ.get("C2_LOG_LEVEL", "INFO").upper()
    log_level = getattr(logging, log_level_str, logging.INFO)
    log_to_file = os.environ.get("C2_LOG_TO_FILE", "true").lower() == "true"

    formatter = logging.Formatter(
        fmt="%(asctime)s %(levelname)-8s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # ── ルートロガー設定 ─────────────────────────────────────────
    root_logger = logging.getLogger()
    root_logger.setLevel(log_level)

    # 既存の console handler がない場合は追加する (uvicorn が既に追加していることが多い)
    has_console = any(
        isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
        for h in root_logger.handlers
    )
    if not has_console:
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(formatter)
        root_logger.addHandler(console_handler)
    else:
        # 既存 StreamHandler のフォーマッタを統一する
        for h in root_logger.handlers:
            if isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler):
                h.setFormatter(formatter)

    # ── uvicorn のデフォルトアクセスログを抑制 ──────────────────────
    # uvicorn.access は日本語を URL エンコードした状態でログ出力するため、
    # カスタムミドルウェア (log_requests_middleware) で置き換える。
    uvicorn_access = logging.getLogger("uvicorn.access")
    uvicorn_access.setLevel(logging.WARNING)  # INFO の Access Log 行を抑制
    uvicorn_access.propagate = False

    # uvicorn.error は残す (起動/シャットダウンのログに必要)
    uvicorn_error = logging.getLogger("uvicorn.error")
    uvicorn_error.setLevel(logging.INFO)

    # ── ファイルハンドラ追加 ─────────────────────────────────────
    log_file: Path | None = None
    if log_to_file:
        log_dir = Path(os.environ.get("C2_LOG_DIR", "./logs"))
        log_dir.mkdir(parents=True, exist_ok=True)

        profile = _resolve_profile()
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = log_dir / f"c2_{profile}_{timestamp}.log"

        file_handler = logging.FileHandler(log_file, encoding="utf-8")
        file_handler.setLevel(log_level)
        file_handler.setFormatter(formatter)
        root_logger.addHandler(file_handler)

        logging.getLogger("coral_chronicle").info(
            "ログファイル出力: %s (profile=%s level=%s)",
            log_file, profile, log_level_str,
        )

    return log_file


# ─── FastAPI ミドルウェア: アクセスログを URL デコードして記録 ────
#
# uvicorn のデフォルト access log は `%(request_line)s` が URL パーセントエンコード
# されたままなので、日本語が `%E3%83%9F...` のように表示されて読みづらい。
# このミドルウェアは request.url.path / query を `urllib.parse.unquote()` で
# デコードして、読める形でロガーに流す。


async def log_requests_middleware(request, call_next):
    """
    FastAPI 向けの軽量アクセスログミドルウェア。

    - request.method / request.url.path を URL デコード済みで記録
    - query string もデコードする
    - レスポンスのステータスコードと処理時間を付与
    - エラー発生時は 5xx として扱いログに残す
    """
    start = time.monotonic()
    method = request.method
    path = unquote(request.url.path)
    query = unquote(request.url.query) if request.url.query else ""
    client = request.client
    client_str = f"{client.host}:{client.port}" if client else "-"

    status_code: int | str = "-"
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    except Exception:
        status_code = 500
        raise
    finally:
        duration_ms = int((time.monotonic() - start) * 1000)
        suffix = f"?{query}" if query else ""
        access_logger.info(
            '%s "%s %s%s" %s (%dms)',
            client_str, method, path, suffix, status_code, duration_ms,
        )
