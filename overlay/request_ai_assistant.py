"""Request Admin AI Assistant & Unified AI LLM Settings.

Provides:
1. Unified AI LLM configuration endpoints (/api/settings/ai-llm*) — admin-only,
   reading/writing /workspace/config/gaps-ai-llm.json so both Gaps AI Import and
   Request AI Assistant share the exact same primary LLM + env + AxonHub fallback.
2. Request & Feedback AI Assistant (/api/manage/requests/ai/*):
   - AI diagnosis of media_requests and media_feedback tickets
   - HDHive search integration
   - Unified 3-source link resolution (115 share / HDHive / re0.me)
   - Frozen Emby Import Preview snapshot (plan_id + plan_hash)
   - Plan-locked transfer execution (never re-invokes LLM during execute)
   - Post-execution Preview-vs-Emby verification table
   - TMDB & Emby ProviderIds.Tmdb fix + Emby refresh
   - Mandatory human-review delete approval queue (submit for admin + sub_admin;
     approve/reject strictly require_admin with per-target checkbox selection)
"""
from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import logging
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import tempfile
import time
from typing import Any, Literal
from urllib.parse import parse_qs, quote, urlsplit
from uuid import uuid4

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
import requests

from .episode_coverage import coverage_snapshot, unknown_coverage

LOG = logging.getLogger(__name__)

DB_PATH = "/workspace/data/request-ai-assistant.sqlite3"
_EMBY_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_SAFE_SLUG_RE = re.compile(r"^[A-Za-z0-9._~-]{3,256}$")
_URL_RE = re.compile(r"https?://[^\s<>\"'，。；！？）】》]+")
_HDHIVE_HOSTS = frozenset({"re0.me", "www.re0.me", "hdhive.com", "www.hdhive.com"})
_CLOUD115_HOSTS = frozenset({
    "115.com", "www.115.com",
    "115cdn.com", "www.115cdn.com",
    "anxia.com", "www.anxia.com",
})
_VIDEO_SUFFIXES = {
    ".mp4", ".mkv", ".avi", ".ts", ".m2ts", ".mov",
    ".webm", ".flv", ".rmvb", ".wmv", ".m4v",
}


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------

class AiLlmConfigPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(default="magpie", min_length=1, max_length=64)
    base_url: str = Field(min_length=1, max_length=512)
    model: str = Field(min_length=1, max_length=128)
    api_key: str = Field(default="", max_length=512)


class AiLlmTestPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(default="", max_length=64)
    base_url: str = Field(default="", max_length=512)
    model: str = Field(default="", max_length=128)
    api_key: str = Field(default="", max_length=512)


class AiAnalyzePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket_type: Literal["request", "feedback"] = "request"
    tmdb_id: int = Field(default=0, ge=0)
    season: int = Field(default=0, ge=0, le=99)
    feedback_id: int = Field(default=0, ge=0)
    query_hint: str = Field(default="", max_length=300)


class AiHdhiveSearchPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket_type: Literal["request", "feedback"] = "request"
    tmdb_id: int = Field(default=0, ge=0)
    season: int = Field(default=0, ge=0, le=99)
    feedback_id: int = Field(default=0, ge=0)
    keyword: str = Field(default="", max_length=300)
    media_type: Literal["movie", "tv", ""] = ""
    year: str = Field(default="", max_length=16)


class AiTransferPreviewPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket_type: Literal["request", "feedback"] = "request"
    tmdb_id: int = Field(gt=0)
    ticket_tmdb_id: int = Field(default=0, ge=0)
    season: int = Field(default=0, ge=0, le=99)
    feedback_id: int = Field(default=0, ge=0)
    media_type: Literal["movie", "tv"] = "tv"
    title: str = Field(default="", max_length=500)
    share_url: str = Field(default="", max_length=2048)
    receive_code: str = Field(default="", max_length=32)
    hdhive_slug: str = Field(default="", max_length=512)
    library_name: str = Field(default="", max_length=200)
    hint: str = Field(default="", max_length=500)
    skip_existing: bool = True
    auto_fix_emby_tmdb: bool = True
    record_ticket_event: bool = True


class AiOneClickPreviewPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket_type: Literal["request", "feedback"] = "request"
    tmdb_id: int = Field(default=0, ge=0)
    ticket_tmdb_id: int = Field(default=0, ge=0)
    season: int = Field(default=0, ge=0, le=99)
    feedback_id: int = Field(default=0, ge=0)
    media_type: Literal["movie", "tv", ""] = ""
    title: str = Field(default="", max_length=500)
    share_url: str = Field(default="", max_length=2048)
    receive_code: str = Field(default="", max_length=32)
    hdhive_slug: str = Field(default="", max_length=512)
    library_name: str = Field(default="", max_length=200)
    hint: str = Field(default="", max_length=500)
    skip_existing: bool = True
    auto_fix_emby_tmdb: bool = True
    record_ticket_event: bool = True
    auto_create_delete_review: bool = True


class AiMappingActionOverride(BaseModel):
    model_config = ConfigDict(extra="ignore")
    index: int = Field(ge=0)
    action: Literal["import", "skip"]


class AiTransferExecutePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    plan_id: str = Field(min_length=4, max_length=64)
    plan_hash: str = Field(default="", max_length=128)
    overrides: list[AiMappingActionOverride] | None = None
    auto_fix_emby_tmdb: bool | None = None
    record_ticket_event: bool | None = None


class AiFixApplyPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket_type: Literal["request", "feedback"] = "request"
    tmdb_id: int = Field(default=0, ge=0)
    season: int = Field(default=0, ge=0, le=99)
    feedback_id: int = Field(default=0, ge=0)
    new_tmdb_id: int = Field(gt=0)
    new_media_type: Literal["movie", "tv"] = "tv"
    new_season: int = Field(default=0, ge=0, le=99)
    new_title: str = Field(default="", max_length=500)
    update_ticket: bool = True
    emby_item_id: str = Field(default="", max_length=128)
    update_emby: bool = True
    refresh_emby: bool = True
    reason: str = Field(default="", max_length=300)


class DeleteTargetItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    target_id: str = Field(default="", max_length=64)
    kind: Literal["emby", "cloud115"]
    label: str = Field(min_length=1, max_length=300)
    emby_item_id: str = Field(default="", max_length=128)
    emby_name: str = Field(default="", max_length=300)
    emby_type: str = Field(default="", max_length=64)
    emby_path: str = Field(default="", max_length=1024)
    cloud115_fid: str = Field(default="", max_length=128)
    cloud115_cid: str = Field(default="", max_length=128)
    cloud115_path: str = Field(default="", max_length=1024)
    size_bytes: int = Field(default=0, ge=0)
    reason: str = Field(default="", max_length=300)


class DeleteApprovalCreatePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    ticket_type: Literal["request", "feedback"] = "request"
    tmdb_id: int = Field(default=0, ge=0)
    season: int = Field(default=0, ge=0, le=99)
    feedback_id: int = Field(default=0, ge=0)
    title: str = Field(min_length=1, max_length=500)
    reason: str = Field(min_length=1, max_length=500)
    targets: list[DeleteTargetItem] = Field(min_length=1, max_length=50)


class DeleteApprovalExecutePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    delete_emby: bool | None = None
    delete_115: bool | None = None
    target_ids: list[str] | None = None
    note: str = Field(default="", max_length=500)
    dry_run: bool = False


class DeleteApprovalRejectPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    note: str = Field(default="", max_length=500)


# ---------------------------------------------------------------------------
# Helpers: Security, Formatting, Unified LLM Config
# ---------------------------------------------------------------------------

def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _mask_secret(secret: str) -> str:
    val = str(secret or "").strip()
    if not val:
        return ""
    if len(val) <= 6:
        return "••••"
    if len(val) <= 12:
        return f"{val[:2]}••••{val[-2:]}"
    return f"{val[:4]}••••{val[-4:]}"


def _llm_config_path() -> str:
    from . import gaps_ai_import
    return str(gaps_ai_import.AI_LLM_CONFIG_PATH)


def _normalize_v1_url(url: str) -> str:
    from . import gaps_ai_import
    return gaps_ai_import._normalize_v1_url(url)


def _validate_llm_base_url(raw_url: str) -> str:
    val = str(raw_url or "").strip()
    if not val or any(ch.isspace() or ord(ch) < 32 for ch in val):
        raise ValueError("Base URL 格式无效，不能包含空白或控制字符")
    parsed = urlsplit(val)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise ValueError("Base URL 必须以 http:// 或 https:// 开头并包含有效主机名")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Base URL 不允许内嵌用户名或密码")
    return _normalize_v1_url(val)


def _read_llm_file_raw() -> dict[str, str]:
    path = _llm_config_path()
    if not os.path.exists(path):
        return {"name": "magpie", "base_url": "", "model": "auto/deepseek-v4.1-flash", "api_key": ""}
    try:
        with open(path, "r", encoding="utf-8") as fp:
            data = json.load(fp)
    except Exception:
        return {"name": "magpie", "base_url": "", "model": "auto/deepseek-v4.1-flash", "api_key": ""}
    if not isinstance(data, dict):
        return {"name": "magpie", "base_url": "", "model": "auto/deepseek-v4.1-flash", "api_key": ""}
    return {
        "name": str(data.get("name") or "magpie").strip() or "magpie",
        "base_url": str(data.get("base_url") or "").strip(),
        "model": str(data.get("model") or "auto/deepseek-v4.1-flash").strip() or "auto/deepseek-v4.1-flash",
        "api_key": str(data.get("api_key") or "").strip(),
    }


def get_sanitized_llm_config() -> dict[str, Any]:
    from . import gaps_ai_import

    raw = _read_llm_file_raw()
    candidates = gaps_ai_import._load_llm_candidates()
    safe_candidates = [
        {
            "name": str(c.get("name") or ""),
            "base_url": str(c.get("base_url") or ""),
            "model": str(c.get("model") or ""),
        }
        for c in candidates
    ]
    env_override = bool(
        str(os.environ.get("AI_API_BASE_URL") or "").strip()
        and str(os.environ.get("AI_API_KEY") or "").strip()
    )
    return {
        "name": raw["name"],
        "base_url": raw["base_url"],
        "model": raw["model"],
        "has_api_key": bool(raw["api_key"]),
        "api_key_masked": _mask_secret(raw["api_key"]),
        "config_path": _llm_config_path(),
        "env_override": env_override,
        "active_candidates": safe_candidates,
    }


def save_llm_config(payload: AiLlmConfigPayload) -> dict[str, Any]:
    name = str(payload.name or "").strip()
    if not name or any(ord(ch) < 32 for ch in name):
        raise ValueError("通道名称无效")
    base_url = _validate_llm_base_url(payload.base_url)
    model = str(payload.model or "").strip()
    if not model or any(ord(ch) < 32 for ch in model):
        raise ValueError("模型名称无效")

    existing = _read_llm_file_raw()
    submitted_key = str(payload.api_key or "").strip()
    api_key = submitted_key if submitted_key else existing.get("api_key", "")
    if not api_key:
        raise ValueError("首次配置请填写 API Key")
    if any(ord(ch) < 32 for ch in api_key):
        raise ValueError("API Key 包含非法控制字符")

    config_obj = {
        "name": name,
        "base_url": base_url,
        "model": model,
        "api_key": api_key,
    }

    target = Path(_llm_config_path())
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".gaps-ai-llm.", suffix=".tmp", dir=str(target.parent))
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fp:
            json.dump(config_obj, fp, ensure_ascii=False, indent=2)
            fp.write("\n")
        os.replace(tmp_name, str(target))
        os.chmod(str(target), 0o600)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_name)
        raise

    return get_sanitized_llm_config()


def _test_llm_connection_sync(payload: AiLlmTestPayload, http: Any = None) -> dict[str, Any]:
    existing = _read_llm_file_raw()
    raw_url = str(payload.base_url or "").strip() or existing.get("base_url", "")
    base_url = _validate_llm_base_url(raw_url)
    model = str(payload.model or "").strip() or existing.get("model", "") or "auto/deepseek-v4.1-flash"
    api_key = str(payload.api_key or "").strip() or existing.get("api_key", "")
    if not api_key:
        raise ValueError("请先配置或填写 API Key 后再测试连接")

    client = http or requests
    started = time.monotonic()
    try:
        resp = client.post(
            f"{base_url}/chat/completions",
            headers={
                "Authorization": f"Bearer {api_key}",
                "Content-Type": "application/json",
            },
            json={
                "model": model,
                "temperature": 0,
                "max_tokens": 16,
                "messages": [
                    {"role": "system", "content": "Reply with OK only."},
                    {"role": "user", "content": "ping"},
                ],
            },
            timeout=(5, 25),
        )
        latency_ms = int((time.monotonic() - started) * 1000)
        if resp.status_code >= 400:
            return {
                "ok": False,
                "latency_ms": latency_ms,
                "model": model,
                "base_url": base_url,
                "message": f"模型接口返回 HTTP {resp.status_code}",
            }
        data = resp.json()
        content = ((((data.get("choices") or [{}])[0]).get("message") or {}).get("content") or "").strip()
        return {
            "ok": True,
            "latency_ms": latency_ms,
            "model": str(data.get("model") or model),
            "base_url": base_url,
            "reply_preview": content[:80],
            "message": f"连接成功（{latency_ms} ms）",
        }
    except Exception as exc:
        latency_ms = int((time.monotonic() - started) * 1000)
        return {
            "ok": False,
            "latency_ms": latency_ms,
            "model": model,
            "base_url": base_url,
            "message": f"连接失败: {type(exc).__name__}",
        }


def _actor_from_user(user: Any) -> dict[str, str]:
    if user is None:
        return {"id": "", "name": "", "role": ""}
    return {
        "id": str(getattr(user, "user_id", "") or getattr(user, "id", "") or ""),
        "name": str(getattr(user, "username", "") or getattr(user, "name", "") or ""),
        "role": str(getattr(user, "role", "") or ""),
    }


def _ticket_key(ticket_type: str, tmdb_id: int = 0, season: int = 0, feedback_id: int = 0) -> str:
    if ticket_type == "feedback":
        return f"feedback:{int(feedback_id)}"
    return f"request:{int(tmdb_id)}:{int(season)}"


def _record_request_event_safe(
    tmdb_id: int,
    season: int,
    event_type: str,
    *,
    actor_id: str = "",
    actor_name: str = "",
    message: str = "",
    details: dict[str, Any] | None = None,
) -> None:
    if int(tmdb_id or 0) <= 0:
        return
    try:
        from app.routers import media_request as m
        m.record_request_event(
            int(tmdb_id),
            int(season or 0),
            event_type,
            source="request_ai_assistant",
            actor_id=actor_id,
            actor_name=actor_name,
            message=message[:400],
            details=details or {},
        )
    except Exception as exc:
        LOG.warning("[REQUEST-AI] record_event_failed type=%s err=%s", event_type, type(exc).__name__)


# ---------------------------------------------------------------------------
# SQLite Store (/workspace/data/request-ai-assistant.sqlite3)
# ---------------------------------------------------------------------------

ACTIVE_JOB_STATUSES: tuple[str, ...] = ("queued", "running", "processing", "recovering")
MAX_TRANSFER_ATTEMPTS = max(1, int(os.getenv("EP_REQUEST_AI_MAX_ATTEMPTS", "20")))


class RequestAiStore:
    def __init__(self, path: str = DB_PATH):
        self.path = str(path)

    @contextlib.contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=15000")
            with conn:
                yield conn
        finally:
            conn.close()

    def initialize(self) -> None:
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        os.chmod(self.path, 0o600)
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            c.execute(
                """CREATE TABLE IF NOT EXISTS ai_analyses (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticket_type TEXT NOT NULL,
                    ticket_key TEXT NOT NULL,
                    tmdb_id INTEGER NOT NULL DEFAULT 0,
                    season INTEGER NOT NULL DEFAULT 0,
                    feedback_id INTEGER NOT NULL DEFAULT 0,
                    media_type TEXT NOT NULL DEFAULT 'tv',
                    title TEXT NOT NULL DEFAULT '',
                    engine TEXT NOT NULL DEFAULT '',
                    model TEXT NOT NULL DEFAULT '',
                    summary TEXT NOT NULL DEFAULT '',
                    diagnosis_json TEXT NOT NULL DEFAULT '{}',
                    actor_id TEXT NOT NULL DEFAULT '',
                    actor_name TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )"""
            )
            c.execute(
                """CREATE TABLE IF NOT EXISTS ai_transfer_plans (
                    plan_id TEXT PRIMARY KEY,
                    plan_hash TEXT NOT NULL,
                    ticket_type TEXT NOT NULL,
                    ticket_key TEXT NOT NULL,
                    tmdb_id INTEGER NOT NULL DEFAULT 0,
                    season INTEGER NOT NULL DEFAULT 0,
                    feedback_id INTEGER NOT NULL DEFAULT 0,
                    media_type TEXT NOT NULL DEFAULT 'tv',
                    title TEXT NOT NULL DEFAULT '',
                    source_kind TEXT NOT NULL DEFAULT 'cloud115',
                    original_input TEXT NOT NULL DEFAULT '',
                    resolved_share_url TEXT NOT NULL DEFAULT '',
                    share_code TEXT NOT NULL DEFAULT '',
                    receive_code TEXT NOT NULL DEFAULT '',
                    hdhive_slug TEXT NOT NULL DEFAULT '',
                    library_name TEXT NOT NULL DEFAULT '',
                    target_115_path TEXT NOT NULL DEFAULT '',
                    local_emby_path TEXT NOT NULL DEFAULT '',
                    plan_json TEXT NOT NULL DEFAULT '{}',
                    created_by_id TEXT NOT NULL DEFAULT '',
                    created_by_name TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )"""
            )
            c.execute(
                """CREATE TABLE IF NOT EXISTS ai_transfer_jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    plan_id TEXT NOT NULL,
                    plan_hash TEXT NOT NULL,
                    ticket_type TEXT NOT NULL,
                    ticket_key TEXT NOT NULL,
                    tmdb_id INTEGER NOT NULL DEFAULT 0,
                    season INTEGER NOT NULL DEFAULT 0,
                    feedback_id INTEGER NOT NULL DEFAULT 0,
                    media_type TEXT NOT NULL DEFAULT 'tv',
                    title TEXT NOT NULL DEFAULT '',
                    source_kind TEXT NOT NULL DEFAULT 'cloud115',
                    share_code TEXT NOT NULL DEFAULT '',
                    receive_code TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'queued',
                    stage TEXT NOT NULL DEFAULT 'locked_plan',
                    message TEXT NOT NULL DEFAULT '',
                    stages_json TEXT NOT NULL DEFAULT '[]',
                    request_json TEXT NOT NULL DEFAULT '{}',
                    checkpoint_json TEXT NOT NULL DEFAULT '{}',
                    result_json TEXT NOT NULL DEFAULT '{}',
                    transfer_started INTEGER NOT NULL DEFAULT 0,
                    retry_after REAL NOT NULL DEFAULT 0,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    fingerprint TEXT,
                    actor_id TEXT NOT NULL DEFAULT '',
                    actor_name TEXT NOT NULL DEFAULT '',
                    event_recorded INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )"""
            )
            c.execute(
                """CREATE TABLE IF NOT EXISTS ai_delete_approvals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ticket_type TEXT NOT NULL,
                    ticket_key TEXT NOT NULL,
                    tmdb_id INTEGER NOT NULL DEFAULT 0,
                    season INTEGER NOT NULL DEFAULT 0,
                    feedback_id INTEGER NOT NULL DEFAULT 0,
                    title TEXT NOT NULL DEFAULT '',
                    reason TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'pending',
                    targets_json TEXT NOT NULL DEFAULT '[]',
                    selected_json TEXT NOT NULL DEFAULT '{}',
                    execution_json TEXT NOT NULL DEFAULT '{}',
                    requested_by_id TEXT NOT NULL DEFAULT '',
                    requested_by_name TEXT NOT NULL DEFAULT '',
                    requested_by_role TEXT NOT NULL DEFAULT '',
                    reviewed_by_id TEXT NOT NULL DEFAULT '',
                    reviewed_by_name TEXT NOT NULL DEFAULT '',
                    review_note TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    reviewed_at TEXT DEFAULT NULL,
                    executed_at TEXT DEFAULT NULL
                )"""
            )
            c.execute("CREATE INDEX IF NOT EXISTS idx_ai_analyses_ticket ON ai_analyses(ticket_key, id DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_ai_plans_ticket ON ai_transfer_plans(ticket_key, created_at DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_ai_plans_tmdb ON ai_transfer_plans(ticket_type, tmdb_id, created_at DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_ai_jobs_status ON ai_transfer_jobs(status, retry_after)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_ai_jobs_ticket ON ai_transfer_jobs(ticket_key, id DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_ai_jobs_tmdb ON ai_transfer_jobs(ticket_type, tmdb_id, id DESC)")
            c.execute("CREATE INDEX IF NOT EXISTS idx_ai_approvals_status ON ai_delete_approvals(status, id DESC)")

    # --- Analyses ---
    def save_analysis(
        self,
        *,
        ticket_type: str,
        ticket_key: str,
        tmdb_id: int,
        season: int,
        feedback_id: int,
        media_type: str,
        title: str,
        engine: str,
        model: str,
        summary: str,
        diagnosis: dict[str, Any],
        actor: dict[str, str],
    ) -> int:
        with self.connect() as c:
            cur = c.execute(
                """INSERT INTO ai_analyses
                   (ticket_type, ticket_key, tmdb_id, season, feedback_id, media_type, title,
                    engine, model, summary, diagnosis_json, actor_id, actor_name)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    ticket_type,
                    ticket_key,
                    int(tmdb_id or 0),
                    int(season or 0),
                    int(feedback_id or 0),
                    media_type or "tv",
                    title or "",
                    engine or "",
                    model or "",
                    summary or "",
                    json.dumps(diagnosis, ensure_ascii=False),
                    actor.get("id", ""),
                    actor.get("name", ""),
                ),
            )
            return int(cur.lastrowid)

    # --- Frozen Plans ---
    def save_plan(self, plan_record: dict[str, Any], actor: dict[str, str]) -> dict[str, Any]:
        plan_id = plan_record["plan_id"]
        with self.connect() as c:
            c.execute(
                """INSERT OR REPLACE INTO ai_transfer_plans
                   (plan_id, plan_hash, ticket_type, ticket_key, tmdb_id, season, feedback_id,
                    media_type, title, source_kind, original_input, resolved_share_url,
                    share_code, receive_code, hdhive_slug, library_name, target_115_path,
                    local_emby_path, plan_json, created_by_id, created_by_name)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    plan_id,
                    plan_record["plan_hash"],
                    plan_record["ticket_type"],
                    plan_record["ticket_key"],
                    int(plan_record["tmdb_id"]),
                    int(plan_record.get("season") or 0),
                    int(plan_record.get("feedback_id") or 0),
                    plan_record["media_type"],
                    plan_record["title"],
                    plan_record["source_kind"],
                    plan_record["original_input"],
                    plan_record["resolved_share_url"],
                    plan_record["share_code"],
                    plan_record.get("receive_code") or "",
                    plan_record.get("hdhive_slug") or "",
                    plan_record.get("library_name") or "",
                    plan_record["target_115_path"],
                    plan_record["local_emby_path"],
                    json.dumps(plan_record, ensure_ascii=False),
                    actor.get("id", ""),
                    actor.get("name", ""),
                ),
            )
        return plan_record

    def get_plan(self, plan_id: str) -> dict[str, Any] | None:
        with self.connect() as c:
            row = c.execute("SELECT * FROM ai_transfer_plans WHERE plan_id = ?", (plan_id,)).fetchone()
        if not row:
            return None
        return json.loads(row["plan_json"])

    # --- Transfer Jobs ---
    @staticmethod
    def default_transfer_stages() -> list[dict[str, str]]:
        return [
            {"key": "locked_plan", "label": "锁定预览快照（零次调用 AI）", "status": "done", "detail": "已锁定预览方案"},
            {"key": "transfer", "label": "115 转存到隔离临时目录", "status": "pending", "detail": ""},
            {"key": "organize", "label": "按预览规范重命名并归档（正片 + 特别篇）", "status": "pending", "detail": ""},
            {"key": "cms_sync", "label": "CMS 增量同步 STRM", "status": "pending", "detail": ""},
            {"key": "emby_refresh", "label": "触发 Emby 刷新并轮询等待入库", "status": "pending", "detail": ""},
            {"key": "emby_tmdb_fix", "label": "核验并自动补写 Emby TMDB ID", "status": "pending", "detail": ""},
            {"key": "verify_preview", "label": "条目完整度最终验收（含漏刷复核）", "status": "pending", "detail": ""},
        ]

    def enqueue_transfer_job(
        self,
        *,
        locked_plan: dict[str, Any],
        actor: dict[str, str],
    ) -> dict[str, Any]:
        plan_id = locked_plan["plan_id"]
        plan_hash = locked_plan["plan_hash"]
        fp = hashlib.sha256(
            json.dumps([plan_id, plan_hash, locked_plan["share_code"], int(locked_plan["tmdb_id"])]).encode()
        ).hexdigest()
        stages = self.default_transfer_stages()
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            existing = c.execute(
                "SELECT * FROM ai_transfer_jobs WHERE fingerprint = ? ORDER BY id DESC LIMIT 1",
                (fp,),
            ).fetchone()
            if existing and existing["status"] in ("queued", "processing", "recovering", "completed"):
                return dict(self._row_to_job(existing), created=False)
            cur = c.execute(
                """INSERT INTO ai_transfer_jobs
                   (plan_id, plan_hash, ticket_type, ticket_key, tmdb_id, season, feedback_id,
                    media_type, title, source_kind, share_code, receive_code, status, stage,
                    message, stages_json, request_json, checkpoint_json, result_json,
                    fingerprint, actor_id, actor_name)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                (
                    plan_id,
                    plan_hash,
                    locked_plan["ticket_type"],
                    locked_plan["ticket_key"],
                    int(locked_plan["tmdb_id"]),
                    int(locked_plan.get("season") or 0),
                    int(locked_plan.get("feedback_id") or 0),
                    locked_plan["media_type"],
                    locked_plan["title"],
                    locked_plan.get("source_kind") or "cloud115",
                    locked_plan["share_code"],
                    locked_plan.get("receive_code") or "",
                    "queued",
                    "transfer",
                    "已按预览快照加入执行队列（锁定方案，不再调用 AI）",
                    json.dumps(stages, ensure_ascii=False),
                    json.dumps(locked_plan, ensure_ascii=False),
                    json.dumps({"plan": locked_plan}, ensure_ascii=False),
                    "{}",
                    fp,
                    actor.get("id", ""),
                    actor.get("name", ""),
                ),
            )
            jid = int(cur.lastrowid)
        return dict(self.get_job(jid), created=True)

    @staticmethod
    def _row_to_job(row: sqlite3.Row) -> dict[str, Any]:
        try:
            result = json.loads(row["result_json"] or "{}")
        except Exception:
            result = {}
        if not isinstance(result, dict):
            result = {}
        try:
            stages = json.loads(row["stages_json"] or "[]")
        except Exception:
            stages = []
        if not isinstance(stages, list):
            stages = []
        verification = result.get("verification") if isinstance(result.get("verification"), dict) else None
        completeness = result.get("completeness") if isinstance(result.get("completeness"), dict) else None
        error_text = str(result.get("error") or "")
        if not error_text and str(row["status"] or "") == "failed":
            error_text = str(row["message"] or "")
        return {
            "job_id": int(row["id"]),
            "plan_id": row["plan_id"],
            "plan_hash": row["plan_hash"],
            "ticket_type": row["ticket_type"],
            "ticket_key": row["ticket_key"],
            "tmdb_id": int(row["tmdb_id"]),
            "season": int(row["season"]),
            "feedback_id": int(row["feedback_id"]),
            "media_type": row["media_type"],
            "title": row["title"],
            "source_kind": row["source_kind"],
            "status": row["status"],
            "stage": row["stage"],
            "message": row["message"],
            "error": error_text,
            "stages": stages,
            "result": result,
            "verification": verification,
            "completeness_after": completeness,
            "actor_name": row["actor_name"],
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
        }

    def get_job(self, job_id: int) -> dict[str, Any] | None:
        with self.connect() as c:
            row = c.execute("SELECT * FROM ai_transfer_jobs WHERE id = ?", (int(job_id),)).fetchone()
        return self._row_to_job(row) if row else None

    def find_completed_job(self, plan_id: str, plan_hash: str = "") -> dict[str, Any] | None:
        """Return the newest completed job for a frozen plan (plan_id first, then hash fallback)."""
        pid = str(plan_id or "").strip()
        phash = str(plan_hash or "").strip()
        if not pid and not phash:
            return None
        with self.connect() as c:
            row = None
            if pid:
                row = c.execute(
                    "SELECT * FROM ai_transfer_jobs WHERE plan_id = ? AND status = 'completed' ORDER BY id DESC LIMIT 1",
                    (pid,),
                ).fetchone()
            if row is None and phash:
                row = c.execute(
                    "SELECT * FROM ai_transfer_jobs WHERE plan_hash = ? AND status = 'completed' ORDER BY id DESC LIMIT 1",
                    (phash,),
                ).fetchone()
        return self._row_to_job(row) if row is not None else None

    def get_ticket_state(
        self,
        *,
        ticket_type: str = "request",
        tmdb_id: int = 0,
        season: int = 0,
        feedback_id: int = 0,
    ) -> dict[str, Any]:
        ttype = "feedback" if str(ticket_type or "").strip().lower() == "feedback" else "request"
        tid = int(tmdb_id or 0)
        sn = int(season or 0)
        fid = int(feedback_id or 0)
        tk = _ticket_key(ttype, tmdb_id=tid, season=sn, feedback_id=fid)

        if (ttype == "feedback" and fid <= 0) or (ttype == "request" and tid <= 0):
            return {
                "ticket_key": tk,
                "has_active_job": False,
                "job": None,
                "plan": None,
            }

        active_placeholders = ",".join("?" for _ in ACTIVE_JOB_STATUSES)
        job_row = None
        plan: dict[str, Any] | None = None

        with self.connect() as c:
            # 1. Exact ticket_key: prefer active job, then latest completed/partial/failed job
            job_row = c.execute(
                f"SELECT * FROM ai_transfer_jobs WHERE ticket_key = ? AND status IN ({active_placeholders}) ORDER BY id DESC LIMIT 1",
                (tk, *ACTIVE_JOB_STATUSES),
            ).fetchone()
            if job_row is None:
                job_row = c.execute(
                    "SELECT * FROM ai_transfer_jobs WHERE ticket_key = ? ORDER BY id DESC LIMIT 1",
                    (tk,),
                ).fetchone()

            # 2. Fallback for request tickets without exact season match: match same tmdb_id
            if job_row is None and ttype == "request" and tid > 0:
                job_row = c.execute(
                    f"SELECT * FROM ai_transfer_jobs WHERE ticket_type = 'request' AND tmdb_id = ? AND status IN ({active_placeholders}) ORDER BY id DESC LIMIT 1",
                    (tid, *ACTIVE_JOB_STATUSES),
                ).fetchone()
                if job_row is None:
                    job_row = c.execute(
                        "SELECT * FROM ai_transfer_jobs WHERE ticket_type = 'request' AND tmdb_id = ? ORDER BY id DESC LIMIT 1",
                        (tid,),
                    ).fetchone()

            if job_row is not None:
                plan_id = str(job_row["plan_id"] or "").strip()
                if plan_id:
                    prow = c.execute(
                        "SELECT plan_json FROM ai_transfer_plans WHERE plan_id = ?",
                        (plan_id,),
                    ).fetchone()
                    if prow:
                        try:
                            loaded = json.loads(prow["plan_json"] or "{}")
                            if isinstance(loaded, dict) and loaded:
                                plan = loaded
                        except Exception:
                            plan = None
                if plan is None:
                    try:
                        req_plan = json.loads(job_row["request_json"] or "{}")
                        if isinstance(req_plan, dict) and (req_plan.get("plan_id") or req_plan.get("mappings")):
                            plan = req_plan
                    except Exception:
                        plan = None
            else:
                prow = c.execute(
                    "SELECT plan_json FROM ai_transfer_plans WHERE ticket_key = ? ORDER BY created_at DESC, rowid DESC LIMIT 1",
                    (tk,),
                ).fetchone()
                if prow is None and ttype == "request" and tid > 0:
                    prow = c.execute(
                        "SELECT plan_json FROM ai_transfer_plans WHERE ticket_type = 'request' AND tmdb_id = ? ORDER BY created_at DESC, rowid DESC LIMIT 1",
                        (tid,),
                    ).fetchone()
                if prow:
                    try:
                        loaded = json.loads(prow["plan_json"] or "{}")
                        if isinstance(loaded, dict) and loaded:
                            plan = loaded
                    except Exception:
                        plan = None

        job = self._row_to_job(job_row) if job_row is not None else None
        has_active_job = bool(job is not None and str(job.get("status") or "") in ACTIVE_JOB_STATUSES)
        return {
            "ticket_key": tk,
            "has_active_job": has_active_job,
            "job": job,
            "plan": plan,
        }

    def get_job_private(self, job_id: int) -> dict[str, Any] | None:
        with self.connect() as c:
            row = c.execute("SELECT * FROM ai_transfer_jobs WHERE id = ?", (int(job_id),)).fetchone()
        return dict(row) if row else None

    def job_checkpoint(self, job_id: int, value: dict[str, Any] | None = None) -> dict[str, Any]:
        if value is not None:
            with self.connect() as c:
                c.execute(
                    "UPDATE ai_transfer_jobs SET checkpoint_json = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
                    (json.dumps(value, ensure_ascii=False), int(job_id)),
                )
        row = self.get_job_private(job_id)
        return json.loads((row or {}).get("checkpoint_json") or "{}")

    def reserve_job_transfer(self, job_id: int) -> bool:
        with self.connect() as c:
            return c.execute(
                """UPDATE ai_transfer_jobs
                   SET transfer_started = 1, updated_at = CURRENT_TIMESTAMP
                   WHERE id = ? AND transfer_started = 0 AND status = 'processing'""",
                (int(job_id),),
            ).rowcount == 1

    def defer_job(self, job_id: int) -> None:
        with self.connect() as c:
            row = c.execute(
                "SELECT attempts, status, message, result_json FROM ai_transfer_jobs WHERE id = ?",
                (int(job_id),),
            ).fetchone()
            if not row:
                return
            if str(row["status"] or "") not in ACTIVE_JOB_STATUSES:
                c.execute(
                    "UPDATE ai_transfer_jobs SET retry_after = 0 WHERE id = ?",
                    (int(job_id),),
                )
                return

            attempts = int(row["attempts"] or 0)
            next_attempts = attempts + 1
            if next_attempts >= MAX_TRANSFER_ATTEMPTS:
                try:
                    result = json.loads(row["result_json"] or "{}")
                except Exception:
                    result = {}
                if not isinstance(result, dict):
                    result = {}
                details = result.get("error_details")
                if not isinstance(details, dict):
                    details = {}
                if not details and isinstance(result.get("last_error_details"), dict):
                    details = dict(result["last_error_details"])
                details.update({
                    "code": "REQUEST_AI_RETRY_LIMIT",
                    "attempts": next_attempts,
                    "max_attempts": MAX_TRANSFER_ATTEMPTS,
                    "terminal_reason": "retry_limit",
                })
                result["error_details"] = details
                if not result.get("error"):
                    result["error"] = str(result.get("last_error") or row["message"] or "")[:2000]
                result["terminal_reason"] = "retry_limit"
                last_error = str(row["message"] or "").strip()
                message = (
                    f"任务重试次数已达上限（{MAX_TRANSFER_ATTEMPTS} 次），已停止自动重试"
                    + (f"；最后错误：{last_error}" if last_error else "")
                )
                c.execute(
                    """UPDATE ai_transfer_jobs
                       SET status = 'failed', message = ?, retry_after = 0,
                           attempts = ?, result_json = ?, updated_at = CURRENT_TIMESTAMP
                       WHERE id = ?""",
                    (message[:500], next_attempts, json.dumps(result, ensure_ascii=False), int(job_id)),
                )
                return

            delay = min(600, 30 * (2 ** min(attempts, 5)))
            c.execute(
                "UPDATE ai_transfer_jobs SET retry_after = ?, attempts = attempts + 1 WHERE id = ?",
                (time.time() + delay, int(job_id)),
            )

    def fail_job_attempts_exhausted(self, job_id: int) -> None:
        """Stop an already-active legacy job before it executes another attempt."""
        with self.connect() as c:
            row = c.execute(
                "SELECT attempts, message, result_json FROM ai_transfer_jobs WHERE id = ?",
                (int(job_id),),
            ).fetchone()
            if not row:
                return
            try:
                result = json.loads(row["result_json"] or "{}")
            except Exception:
                result = {}
            if not isinstance(result, dict):
                result = {}
            details = result.get("error_details")
            if not isinstance(details, dict):
                details = {}
            if not details and isinstance(result.get("last_error_details"), dict):
                details = dict(result["last_error_details"])
            details.update({
                "code": "REQUEST_AI_RETRY_LIMIT",
                "attempts": int(row["attempts"] or 0),
                "max_attempts": MAX_TRANSFER_ATTEMPTS,
                "terminal_reason": "retry_limit",
            })
            result["error_details"] = details
            if not result.get("error"):
                result["error"] = str(result.get("last_error") or row["message"] or "")[:2000]
            result["terminal_reason"] = "retry_limit"
            last_error = str(row["message"] or "").strip()
            message = (
                f"任务重试次数已达上限（{MAX_TRANSFER_ATTEMPTS} 次），已停止自动重试"
                + (f"；最后错误：{last_error}" if last_error else "")
            )
            c.execute(
                """UPDATE ai_transfer_jobs
                   SET status = 'failed', message = ?, retry_after = 0,
                       result_json = ?, updated_at = CURRENT_TIMESTAMP
                   WHERE id = ?""",
                (message[:500], json.dumps(result, ensure_ascii=False), int(job_id)),
            )

    def update_job(
        self,
        job_id: int,
        *,
        status: str | None = None,
        stage: str | None = None,
        message: str | None = None,
        stages: list[dict[str, Any]] | None = None,
        result: dict[str, Any] | None = None,
    ) -> None:
        current = self.get_job(job_id)
        if not current:
            return
        with self.connect() as c:
            c.execute(
                """UPDATE ai_transfer_jobs
                   SET status = ?, stage = ?, message = ?, stages_json = ?, result_json = ?,
                       updated_at = CURRENT_TIMESTAMP
                   WHERE id = ?""",
                (
                    status if status is not None else current["status"],
                    stage if stage is not None else current["stage"],
                    message if message is not None else current["message"],
                    json.dumps(stages if stages is not None else current["stages"], ensure_ascii=False),
                    json.dumps(result if result is not None else current["result"], ensure_ascii=False),
                    int(job_id),
                ),
            )

    def pick_next_job(self) -> dict[str, Any] | None:
        with self.connect() as c:
            row = c.execute(
                """SELECT * FROM ai_transfer_jobs
                   WHERE status IN ('queued', 'processing', 'recovering') AND retry_after <= ?
                   ORDER BY CASE WHEN retry_after = 0 THEN CAST(strftime('%s', created_at) AS REAL)
                                 ELSE retry_after END, id
                   LIMIT 1""",
                (time.time(),),
            ).fetchone()
        return dict(row) if row else None

    # --- Delete Approvals ---
    @staticmethod
    def _row_to_approval(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "approval_id": int(row["id"]),
            "ticket_type": row["ticket_type"],
            "ticket_key": row["ticket_key"],
            "tmdb_id": int(row["tmdb_id"]),
            "season": int(row["season"]),
            "feedback_id": int(row["feedback_id"]),
            "title": row["title"],
            "reason": row["reason"],
            "status": row["status"],
            "targets": json.loads(row["targets_json"] or "[]"),
            "selected": json.loads(row["selected_json"] or "{}"),
            "execution": json.loads(row["execution_json"] or "{}"),
            "requested_by_id": row["requested_by_id"],
            "requested_by_name": row["requested_by_name"],
            "requested_by_role": row["requested_by_role"],
            "reviewed_by_id": row["reviewed_by_id"],
            "reviewed_by_name": row["reviewed_by_name"],
            "review_note": row["review_note"],
            "created_at": row["created_at"],
            "reviewed_at": row["reviewed_at"],
            "executed_at": row["executed_at"],
        }

    def create_approval(
        self,
        *,
        ticket_type: str,
        ticket_key: str,
        tmdb_id: int,
        season: int,
        feedback_id: int,
        title: str,
        reason: str,
        targets: list[dict[str, Any]],
        actor: dict[str, str],
    ) -> dict[str, Any]:
        with self.connect() as c:
            cur = c.execute(
                """INSERT INTO ai_delete_approvals
                   (ticket_type, ticket_key, tmdb_id, season, feedback_id, title, reason,
                    status, targets_json, requested_by_id, requested_by_name, requested_by_role)
                   VALUES (?,?,?,?,?,?,?,'pending',?,?,?,?)""",
                (
                    ticket_type,
                    ticket_key,
                    int(tmdb_id or 0),
                    int(season or 0),
                    int(feedback_id or 0),
                    title,
                    reason,
                    json.dumps(targets, ensure_ascii=False),
                    actor.get("id", ""),
                    actor.get("name", ""),
                    actor.get("role", ""),
                ),
            )
            aid = int(cur.lastrowid)
        return self.get_approval(aid)  # type: ignore[return-value]

    def get_approval(self, approval_id: int) -> dict[str, Any] | None:
        with self.connect() as c:
            row = c.execute("SELECT * FROM ai_delete_approvals WHERE id = ?", (int(approval_id),)).fetchone()
        return self._row_to_approval(row) if row else None

    def list_approvals(
        self,
        *,
        status: str = "",
        ticket_key: str = "",
        limit: int = 50,
    ) -> tuple[list[dict[str, Any]], int]:
        clauses: list[str] = []
        params: list[Any] = []
        if status and status != "all":
            clauses.append("status = ?")
            params.append(status)
        if ticket_key:
            clauses.append("ticket_key = ?")
            params.append(ticket_key)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        lim = max(1, min(int(limit or 50), 200))
        with self.connect() as c:
            rows = c.execute(
                f"SELECT * FROM ai_delete_approvals {where} ORDER BY CASE WHEN status='pending' THEN 0 ELSE 1 END, id DESC LIMIT ?",
                (*params, lim),
            ).fetchall()
            pending_count = int(
                c.execute("SELECT COUNT(*) FROM ai_delete_approvals WHERE status = 'pending'").fetchone()[0]
            )
        return [self._row_to_approval(r) for r in rows], pending_count

    def claim_approval_for_execution(self, approval_id: int, actor: dict[str, str], note: str) -> dict[str, Any]:
        """Atomically transition pending -> executing to prevent double execution."""
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT * FROM ai_delete_approvals WHERE id = ?", (int(approval_id),)).fetchone()
            if not row:
                raise HTTPException(404, "待审核变更单不存在")
            if row["status"] != "pending":
                raise HTTPException(409, f"该审核单当前状态为 {row['status']}，不可重复执行")
            c.execute(
                """UPDATE ai_delete_approvals
                   SET status = 'executing', reviewed_by_id = ?, reviewed_by_name = ?,
                       review_note = ?, reviewed_at = CURRENT_TIMESTAMP
                   WHERE id = ? AND status = 'pending'""",
                (actor.get("id", ""), actor.get("name", ""), note, int(approval_id)),
            )
            updated = c.execute("SELECT * FROM ai_delete_approvals WHERE id = ?", (int(approval_id),)).fetchone()
        return self._row_to_approval(updated)

    def revert_approval_to_pending(self, approval_id: int) -> None:
        with self.connect() as c:
            c.execute(
                """UPDATE ai_delete_approvals
                   SET status = 'pending', reviewed_by_id = '', reviewed_by_name = '',
                       review_note = '', reviewed_at = NULL
                   WHERE id = ? AND status = 'executing'""",
                (int(approval_id),),
            )

    def finalize_approval_execution(
        self,
        approval_id: int,
        *,
        status: str,
        selected: dict[str, Any],
        execution: dict[str, Any],
    ) -> dict[str, Any]:
        with self.connect() as c:
            c.execute(
                """UPDATE ai_delete_approvals
                   SET status = ?, selected_json = ?, execution_json = ?,
                       executed_at = CURRENT_TIMESTAMP
                   WHERE id = ?""",
                (
                    status,
                    json.dumps(selected, ensure_ascii=False),
                    json.dumps(execution, ensure_ascii=False),
                    int(approval_id),
                ),
            )
        return self.get_approval(approval_id)  # type: ignore[return-value]

    def reject_approval(self, approval_id: int, actor: dict[str, str], note: str) -> dict[str, Any]:
        with self.connect() as c:
            c.execute("BEGIN IMMEDIATE")
            row = c.execute("SELECT * FROM ai_delete_approvals WHERE id = ?", (int(approval_id),)).fetchone()
            if not row:
                raise HTTPException(404, "待审核变更单不存在")
            if row["status"] != "pending":
                raise HTTPException(409, f"该审核单当前状态为 {row['status']}，无法驳回")
            c.execute(
                """UPDATE ai_delete_approvals
                   SET status = 'rejected', reviewed_by_id = ?, reviewed_by_name = ?,
                       review_note = ?, reviewed_at = CURRENT_TIMESTAMP
                   WHERE id = ? AND status = 'pending'""",
                (actor.get("id", ""), actor.get("name", ""), note, int(approval_id)),
            )
        return self.get_approval(approval_id)  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# Link Resolution: 115 Share / HDHive / re0.me
# ---------------------------------------------------------------------------

def _extract_code_from_text(url: str, context_text: str = "", explicit_code: str = "") -> str:
    code = str(explicit_code or "").strip()
    if code:
        return code
    try:
        from .re0_to_fcloudpan_plugin import extract_pwd
        found = extract_pwd(url, context_text)
        if found:
            return found
    except Exception:
        pass
    m = re.search(
        r"(?:提取码|访问码|密码|pwd|code)\s*[:：=]?\s*([a-zA-Z0-9]{1,16})",
        str(context_text or url or ""),
        re.IGNORECASE,
    )
    return m.group(1).strip() if m else ""


def _parse_115_url(raw_url: str, receive_code: str = "", context_text: str = "") -> dict[str, str]:
    """Parse 115/115cdn/anxia share URL using request_quick_import_patch + re0 helpers."""
    from .request_quick_import_patch import parse_share

    normalized = str(raw_url or "").strip()
    parsed = urlsplit(normalized)
    host = (parsed.hostname or "").lower()
    # Normalize anxia.com (115 alias recognized by re0_to_fcloudpan_plugin) to 115.com
    if host in {"anxia.com", "www.anxia.com"}:
        normalized = normalized.replace(parsed.netloc, "115.com", 1)
    code = _extract_code_from_text(raw_url, context_text, receive_code)
    result = parse_share(normalized, code)
    return {
        "share_url": result["share_url"],
        "share_code": result["share_code"],
        "receive_code": result.get("receive_code") or "",
    }


def classify_input_link(raw_input: str, hdhive_slug: str = "") -> dict[str, Any]:
    """Classify user input into cloud115 / hdhive_resource / re0_resource / hdhive_media / re0_media."""
    text = str(raw_input or "").strip()
    slug_arg = str(hdhive_slug or "").strip()
    urls = _URL_RE.findall(text)

    # 1. If pasted text contains a direct 115/115cdn/anxia URL (even alongside re0 text), prefer it directly
    for u in urls:
        host = (urlsplit(u).hostname or "").lower()
        if host in _CLOUD115_HOSTS:
            return {"kind": "cloud115", "url": u, "context": text, "slug": ""}

    # 2. Check HDHive / re0.me URLs
    for u in urls:
        sp = urlsplit(u)
        host = (sp.hostname or "").lower()
        if host in _HDHIVE_HOSTS:
            source_kind = "re0" if "re0.me" in host else "hdhive"
            path = (sp.path or "").strip("/")
            parts = [p for p in path.split("/") if p]
            # e.g. /resource/115/<slug> or /resource/movies/<slug> or /resource/<slug>
            if len(parts) >= 2 and parts[0] == "resource":
                slug = parts[-1]
                if not _SAFE_SLUG_RE.fullmatch(slug):
                    raise ValueError("影巢 / re0 资源链接 slug 格式无效")
                return {
                    "kind": f"{source_kind}_resource",
                    "source_kind": source_kind,
                    "url": u,
                    "slug": slug,
                    "context": text,
                }
            # e.g. /tv/<slug> or /movie/<slug>
            if len(parts) == 2 and parts[0] in {"tv", "movie"}:
                slug = parts[1]
                if not _SAFE_SLUG_RE.fullmatch(slug):
                    raise ValueError("影巢 / re0 详情页链接格式无效")
                return {
                    "kind": f"{source_kind}_media",
                    "source_kind": source_kind,
                    "url": u,
                    "media_type": parts[0],
                    "slug": slug,
                    "context": text,
                }
            raise ValueError("不支持的影巢 / re0 链接路径，请粘贴具体资源页链接或 115 分享链接")

    # 3. Raw HDHive slug passed directly
    if slug_arg:
        clean_slug = slug_arg
        if slug_arg.startswith(("http://", "https://")):
            return classify_input_link(slug_arg)
        if not _SAFE_SLUG_RE.fullmatch(clean_slug):
            raise ValueError("影巢资源 slug 格式无效")
        return {
            "kind": "hdhive_resource",
            "source_kind": "hdhive",
            "url": f"https://re0.me/resource/115/{clean_slug}",
            "slug": clean_slug,
            "context": text,
        }

    raise ValueError("请提供有效的 115 分享链接、影巢（HDHive）链接或 re0.me 链接")


async def resolve_source_link(
    raw_input: str = "",
    *,
    receive_code: str = "",
    hdhive_slug: str = "",
    tmdb_id: int = 0,
    media_type: str = "tv",
    hdhive_client_factory: Any = None,
) -> dict[str, Any]:
    """Resolve 115 / HDHive / re0.me input into a canonical 115 share link."""
    info = classify_input_link(raw_input, hdhive_slug=hdhive_slug)
    kind = info["kind"]

    if kind == "cloud115":
        parsed = _parse_115_url(info["url"], receive_code=receive_code, context_text=info.get("context", ""))
        return {
            "source_kind": "cloud115",
            "original_input": raw_input or info["url"],
            "hdhive_slug": "",
            "resolved_share_url": parsed["share_url"],
            "share_code": parsed["share_code"],
            "receive_code": parsed["receive_code"],
        }

    if hdhive_client_factory is None:
        from .refiner_engine.services.hdhive import HDHiveClient
        hdhive_client_factory = HDHiveClient

    client = hdhive_client_factory()
    try:
        target_slug = info.get("slug", "")
        source_kind = info.get("source_kind", "hdhive")

        if kind in {"hdhive_media", "re0_media"}:
            # Media detail page: search HDHive for 115 resources under tmdb_id
            if not int(tmdb_id or 0):
                raise ValueError("该链接为影巢/re0 作品详情页，请先指定 TMDB ID 或粘贴具体 115 资源链接")
            resources = await client.search(
                tmdb_id=int(tmdb_id),
                media_type=info.get("media_type") or media_type or "tv",
            )
            cands_115 = [
                r for r in (resources or [])
                if isinstance(r, dict) and str(r.get("pan_type") or "115").lower() in {"115", "channel_115", ""}
                and not r.get("is_ed2k")
            ]
            if not cands_115:
                raise ValueError("未在该作品的影巢/re0 列表中找到 115 资源，请直接粘贴 115 分享链接")
            # Only auto-select when there is an unambiguous free/unlocked resource
            free_or_unlocked = [
                r for r in cands_115
                if r.get("is_unlocked") or int(r.get("unlock_points") or 0) == 0
            ]
            if len(free_or_unlocked) == 1:
                target_slug = str(free_or_unlocked[0].get("hdhive_slug") or free_or_unlocked[0].get("slug") or "").strip()
            else:
                raise ValueError(
                    f"检测到 {source_kind} 作品详情页（共 {len(cands_115)} 条 115 候选资源），请点击「AI 检索影巢」从中选择具体资源后再生成预览"
                )

        if not target_slug:
            raise ValueError("未能解析出影巢/re0 资源标识 (slug)")

        unlock_res = await client.unlock(target_slug)
        if not isinstance(unlock_res, dict) or unlock_res.get("success") is False:
            msg = str((unlock_res or {}).get("message") or "影巢/re0 资源解锁失败").strip()
            raise ValueError(msg)

        data = unlock_res.get("data") if isinstance(unlock_res.get("data"), dict) else unlock_res
        full_url = str(data.get("full_url") or data.get("url") or "").strip()
        access_code = str(data.get("access_code") or data.get("password") or receive_code or "").strip()
        if not full_url:
            raise ValueError("影巢/re0 解锁未返回有效分享链接")

        disk_host = (urlsplit(full_url).hostname or "").lower()
        if disk_host not in _CLOUD115_HOSTS:
            raise ValueError(f"该影巢/re0 资源不是 115 网盘链接（当前域名: {disk_host or '未知'}），暂不支持 AI 整理入库")

        parsed = _parse_115_url(full_url, receive_code=access_code, context_text=full_url)
        return {
            "source_kind": source_kind,
            "original_input": raw_input or info.get("url") or target_slug,
            "hdhive_slug": target_slug,
            "resolved_share_url": parsed["share_url"],
            "share_code": parsed["share_code"],
            "receive_code": parsed["receive_code"],
        }
    finally:
        with contextlib.suppress(Exception):
            await client.close()


# ---------------------------------------------------------------------------
# Emby Library Selection & TMDB / Emby Context Helpers
# ---------------------------------------------------------------------------

def _is_under_cms_root(local_path: str, cms_cfg: dict[str, Any]) -> bool:
    local_root = str(cms_cfg.get("LOCAL_PATH") or "/media").rstrip("/")
    cloud_root = str(cms_cfg.get("MEDIA_115_CID_PATH") or "/115/115影视").rstrip("/")
    full_prefix = f"{local_root}{cloud_root}/"
    p = str(local_path or "").strip()
    return p.startswith(full_prefix) or p.rstrip("/") == f"{local_root}{cloud_root}"


def _list_115_libraries(libraries: list[dict[str, Any]], cms_cfg: dict[str, Any]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for lib in libraries or []:
        if not isinstance(lib, dict):
            continue
        name = str(lib.get("Name") or "").strip()
        ctype = str(lib.get("CollectionType") or "").strip().lower()
        locs = [str(x).strip() for x in (lib.get("Locations") or []) if _is_under_cms_root(str(x), cms_cfg)]
        if name and locs:
            result.append({
                "name": name,
                "collection_type": ctype,
                "locations": locs,
            })
    return result


def _auto_select_library(
    libraries: list[dict[str, Any]],
    cms_cfg: dict[str, Any],
    *,
    media_type: str,
    tmdb_detail: dict[str, Any] | None = None,
    requested_library: str = "",
) -> str:
    avail = _list_115_libraries(libraries, cms_cfg)
    if not avail:
        return ""
    if requested_library:
        for lib in avail:
            if lib["name"].casefold() == requested_library.strip().casefold():
                return lib["name"]

    want_ctype = "movies" if media_type == "movie" else "tvshows"
    typed = [lib for lib in avail if lib["collection_type"] == want_ctype] or avail

    detail = tmdb_detail or {}
    genre_ids = {
        int(g["id"]) for g in (detail.get("genres") or [])
        if isinstance(g, dict) and str(g.get("id", "")).isdigit()
    }
    countries = {
        str(c).upper()
        for c in (
            detail.get("origin_country")
            or [x.get("iso_3166_1") for x in (detail.get("production_countries") or []) if isinstance(x, dict)]
            or []
        )
        if c
    }
    orig_lang = str(detail.get("original_language") or "").lower()
    is_zh = bool(countries & {"CN", "HK", "TW", "SG"}) or orig_lang in {"zh", "cn"}
    is_jpkr = bool(countries & {"JP", "KR"}) or orig_lang in {"ja", "ko"}
    is_anim = 16 in genre_ids
    is_variety_or_doc = bool(genre_ids & {99, 10764, 10767})

    preferred_names: list[str] = []
    if media_type == "movie":
        if is_anim:
            preferred_names.extend(["动画电影", "外语电影", "华语电影"])
        elif is_zh:
            preferred_names.extend(["华语电影", "外语电影"])
        else:
            preferred_names.extend(["外语电影", "华语电影"])
    else:
        if is_anim:
            preferred_names.extend(["国漫", "动漫"] if is_zh else ["动漫", "国漫"])
        elif is_variety_or_doc:
            preferred_names.extend(["综艺节目", "国产剧", "欧美剧"])
        elif is_zh:
            preferred_names.extend(["国产剧", "日韩剧", "欧美剧"])
        elif is_jpkr:
            preferred_names.extend(["日韩剧", "欧美剧", "国产剧"])
        else:
            preferred_names.extend(["欧美剧", "日韩剧", "国产剧"])

    by_name = {lib["name"]: lib["name"] for lib in typed}
    for cand in preferred_names:
        if cand in by_name:
            return by_name[cand]
    return typed[0]["name"]


def _tmdb_api_get(path: str, params: dict[str, Any] | None = None, *, timeout: int = 12) -> dict[str, Any]:
    from app.core.config import cfg
    api_key = str(cfg.get("tmdb_api_key") or "").strip()
    if not api_key:
        return {}
    proxy_url = str(cfg.get("proxy_url") or "").strip()
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    query = dict(params or {})
    query["api_key"] = api_key
    query.setdefault("language", "zh-CN")
    resp = requests.get(
        f"https://api.themoviedb.org/3/{path.lstrip('/')}",
        params=query,
        proxies=proxies,
        timeout=timeout,
    )
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, dict) else {}


async def _fetch_tmdb_detail_and_candidates(
    *,
    tmdb_id: int = 0,
    media_type: str = "",
    title: str = "",
) -> dict[str, Any]:
    detail: dict[str, Any] = {}
    candidates: list[dict[str, Any]] = []
    if int(tmdb_id or 0) > 0 and media_type in {"movie", "tv"}:
        with contextlib.suppress(Exception):
            detail = await asyncio.to_thread(_tmdb_api_get, f"{media_type}/{int(tmdb_id)}")
    if title:
        with contextlib.suppress(Exception):
            raw = await asyncio.to_thread(_tmdb_api_get, "search/multi", {"query": title, "page": 1})
            for row in (raw.get("results") or [])[:8]:
                if not isinstance(row, dict):
                    continue
                mt = str(row.get("media_type") or "").lower()
                if mt not in {"movie", "tv"}:
                    continue
                candidates.append({
                    "tmdb_id": int(row.get("id") or 0),
                    "media_type": mt,
                    "title": str(row.get("title") or row.get("name") or ""),
                    "original_title": str(row.get("original_title") or row.get("original_name") or ""),
                    "year": str(row.get("release_date") or row.get("first_air_date") or "")[:4],
                    "overview": str(row.get("overview") or "")[:200],
                    "poster_path": str(row.get("poster_path") or ""),
                })
    return {"detail": detail, "candidates": candidates}


def _rank_hdhive_115_candidates(raw_items: list[Any] | None) -> list[dict[str, Any]]:
    """Filter and score HDHive 115 candidates (shared by search and one-click auto-discovery)."""
    items: list[dict[str, Any]] = []
    for row in raw_items or []:
        if not isinstance(row, dict):
            continue
        pan_type = str(row.get("pan_type") or row.get("resource_kind") or "115").lower()
        if pan_type not in {"115", "channel_115", ""} or row.get("is_ed2k"):
            continue
        slug = str(row.get("hdhive_slug") or row.get("slug") or "").strip()
        res_url = str(
            row.get("resource_url")
            or row.get("page_url")
            or (f"https://re0.me/resource/115/{slug}" if slug else "")
        )
        pts = int(row.get("unlock_points") or 0)
        is_unlocked = bool(row.get("is_unlocked"))
        score = 0
        if is_unlocked:
            score += 40
        elif pts == 0:
            score += 30
        if row.get("is_official"):
            score += 20
        res_list = [str(x) for x in (row.get("video_resolution") or []) if x]
        title_txt = str(row.get("title") or row.get("name") or "")
        if any("2160" in x or "4k" in x.lower() for x in res_list) or "2160" in title_txt or "4k" in title_txt.lower():
            score += 15
        elif any("1080" in x for x in res_list) or "1080" in title_txt:
            score += 10
        if any(k in title_txt for k in ("中字", "简繁", "国语", "字幕")):
            score += 10
        if any(k in title_txt for k in ("全集", "全季", "合集")):
            score += 8
        user_obj = row.get("user") if isinstance(row.get("user"), dict) else {}
        items.append({
            "title": title_txt or "未命名 115 资源",
            "slug": slug,
            "resource_url": res_url,
            "share_size": str(row.get("share_size") or row.get("size") or ""),
            "unlock_points": pts,
            "is_unlocked": is_unlocked,
            "is_free": is_unlocked or pts == 0,
            "is_official": bool(row.get("is_official")),
            "video_resolution": res_list,
            "remark": str(row.get("remark") or "")[:240],
            "uploader": str(user_obj.get("nickname") or user_obj.get("username") or ""),
            "ai_score": score,
        })
    items.sort(key=lambda x: (-x["ai_score"], x["unlock_points"]))
    return items


def _normalize_tmdb_seasons_list(raw_seasons: list[Any] | None) -> list[dict[str, Any]]:
    seasons: list[dict[str, Any]] = []
    for row in raw_seasons or []:
        if not isinstance(row, dict):
            continue
        sn = row.get("season_number")
        cnt = row.get("episode_count")
        if isinstance(sn, int) and not isinstance(sn, bool) and 0 <= sn <= 99:
            default_label = "特别篇" if sn == 0 else f"第 {sn} 季"
            seasons.append({
                "season_number": sn,
                "name": str(row.get("name") or default_label)[:120],
                "episode_count": int(cnt) if isinstance(cnt, int) and not isinstance(cnt, bool) and cnt > 0 else 0,
            })
    seasons.sort(key=lambda s: s["season_number"])
    return seasons


async def lookup_tmdb_official_info(tmdb_id: int, media_type: str = "tv") -> dict[str, Any]:
    """Fetch official TMDB title, year, and season list (including Season 0 Specials)."""
    mt = "movie" if str(media_type or "").lower() == "movie" else "tv"
    raw = await asyncio.to_thread(_tmdb_api_get, f"{mt}/{int(tmdb_id)}")
    if not isinstance(raw, dict) or not raw.get("id"):
        raise ValueError(f"未在 TMDB 找到 {mt.upper()} #{int(tmdb_id)} 对应的条目")
    title = str(raw.get("title") or raw.get("name") or "").strip()
    orig_title = str(raw.get("original_title") or raw.get("original_name") or "").strip()
    year = str(raw.get("release_date") or raw.get("first_air_date") or "")[:4]
    seasons = _normalize_tmdb_seasons_list(raw.get("seasons")) if mt == "tv" else []
    regular_total = sum(int(s["episode_count"]) for s in seasons if s["season_number"] > 0) if mt == "tv" else 1
    specials_total = sum(int(s["episode_count"]) for s in seasons if s["season_number"] == 0) if mt == "tv" else 0
    return {
        "tmdb_id": int(raw["id"]),
        "media_type": mt,
        "title": title or orig_title,
        "original_title": orig_title,
        "year": year,
        "overview": str(raw.get("overview") or "")[:300],
        "poster_path": str(raw.get("poster_path") or ""),
        "seasons": seasons,
        "regular_episode_total": regular_total,
        "specials_episode_total": specials_total,
        "raw_detail": raw,
    }


def resolve_effective_title(
    *,
    submitted_title: str,
    target_tmdb_id: int,
    ticket_tmdb_id: int = 0,
    tmdb_info: dict[str, Any] | None = None,
    ticket_orig_title: str = "",
) -> tuple[str, str, bool]:
    """Return (effective_title, official_title, title_auto_synced)."""
    info = tmdb_info or {}
    official = str(
        info.get("title")
        or info.get("name")
        or info.get("original_title")
        or info.get("original_name")
        or ""
    ).strip()
    submitted = str(submitted_title or "").strip()
    tmdb_changed = bool(int(ticket_tmdb_id or 0) > 0 and int(ticket_tmdb_id) != int(target_tmdb_id))
    stale_ticket_title = bool(ticket_orig_title and submitted == ticket_orig_title.strip() and official and official != submitted)

    if official and (not submitted or tmdb_changed or stale_ticket_title):
        return official, official, True
    if submitted:
        return submitted, official, False
    if official:
        return official, official, True
    return "", "", False


def _compute_completeness_snapshot(
    *,
    media_type: str,
    tmdb_seasons: list[dict[str, Any]],
    existing_episodes: dict[int, set[int]],
    mappings: list[dict[str, Any]] | None = None,
    has_emby_movie: bool = False,
) -> dict[str, Any]:
    from .gaps_ai_import import _format_episode_ranges

    if media_type == "movie":
        before_reg = 1 if has_emby_movie else 0
        planned_new = 1 if any(m.get("action") == "import" for m in (mappings or [])) else 0
        after_est = 1 if (before_reg or planned_new) else 0
        return {
            "media_type": "movie",
            "tmdb_regular_total": 1,
            "tmdb_specials_total": 0,
            "tmdb_total_count": 1,
            "before_regular_count": before_reg,
            "before_specials_count": 0,
            "before_total_count": before_reg,
            "planned_new_regular_count": planned_new,
            "planned_new_specials_count": 0,
            "planned_new_count": planned_new,
            "expected_after_regular_count": after_est,
            "expected_after_specials_count": 0,
            "expected_after_total_count": after_est,
            "existing_by_season": {},
            "missing_before_by_season": {} if before_reg else {"MOVIE": "尚未入库"},
        }

    tmdb_reg_total = sum(int(s.get("episode_count") or 0) for s in tmdb_seasons if int(s.get("season_number") or 0) > 0)
    tmdb_sp_total = sum(int(s.get("episode_count") or 0) for s in tmdb_seasons if int(s.get("season_number") or 0) == 0)

    ex_clean: dict[int, set[int]] = {int(s): set(int(e) for e in eps if int(e) > 0) for s, eps in (existing_episodes or {}).items()}
    before_reg = sum(len(eps) for s, eps in ex_clean.items() if s > 0)
    before_sp = len(ex_clean.get(0, set()))

    after_sets: dict[int, set[int]] = {s: set(eps) for s, eps in ex_clean.items()}
    planned_reg_set: set[tuple[int, int]] = set()
    planned_sp_set: set[tuple[int, int]] = set()
    for m in (mappings or []):
        if m.get("action") != "import":
            continue
        s = int(m.get("season") or 0)
        e = int(m.get("episode") or 0)
        if e <= 0:
            continue
        after_sets.setdefault(s, set()).add(e)
        if s == 0:
            if e not in ex_clean.get(0, set()):
                planned_sp_set.add((s, e))
        else:
            if e not in ex_clean.get(s, set()):
                planned_reg_set.add((s, e))

    after_reg = sum(len(eps) for s, eps in after_sets.items() if s > 0)
    after_sp = len(after_sets.get(0, set()))

    missing_before: dict[str, str] = {}
    for s_row in tmdb_seasons:
        sn = int(s_row.get("season_number") or 0)
        cnt = int(s_row.get("episode_count") or 0)
        if cnt <= 0:
            continue
        have = ex_clean.get(sn, set())
        miss = [ep for ep in range(1, cnt + 1) if ep not in have]
        if miss:
            missing_before[f"S{sn:02d}"] = _format_episode_ranges(miss)

    return {
        "media_type": "tv",
        "tmdb_regular_total": tmdb_reg_total,
        "tmdb_specials_total": tmdb_sp_total,
        "tmdb_total_count": tmdb_reg_total + tmdb_sp_total,
        "before_regular_count": before_reg,
        "before_specials_count": before_sp,
        "before_total_count": before_reg + before_sp,
        "planned_new_regular_count": len(planned_reg_set),
        "planned_new_specials_count": len(planned_sp_set),
        "planned_new_count": len(planned_reg_set) + len(planned_sp_set),
        "expected_after_regular_count": after_reg,
        "expected_after_specials_count": after_sp,
        "expected_after_total_count": after_reg + after_sp,
        "existing_by_season": {f"S{s:02d}": len(eps) for s, eps in sorted(ex_clean.items()) if eps},
        "missing_before_by_season": missing_before,
    }


async def discover_source_for_one_click(
    *,
    share_url: str = "",
    receive_code: str = "",
    hdhive_slug: str = "",
    ticket: dict[str, Any] | None = None,
    tmdb_id: int = 0,
    media_type: str = "tv",
    title: str = "",
    year: str = "",
    hdhive_client_factory: Any = None,
) -> dict[str, Any]:
    """Resolve explicit link or auto-discover best 115 source: ticket submission -> ticket HDHive -> auto HDHive search."""
    if str(share_url or "").strip() or str(hdhive_slug or "").strip():
        resolved = await resolve_source_link(
            share_url,
            receive_code=receive_code,
            hdhive_slug=hdhive_slug,
            tmdb_id=tmdb_id,
            media_type=media_type,
            hdhive_client_factory=hdhive_client_factory,
        )
        resolved["source_discovery"] = "manual_input"
        resolved["source_discovery_label"] = "手动输入链接"
        return resolved

    existing_links = list((ticket or {}).get("existing_links") or [])
    errors: list[str] = []

    # Priority 1: Ticket direct 115 submission links
    for lnk in existing_links:
        if lnk.get("kind") != "cloud115" or not lnk.get("url"):
            continue
        try:
            resolved = await resolve_source_link(
                str(lnk["url"]),
                receive_code=str(lnk.get("receive_code") or receive_code or ""),
                tmdb_id=tmdb_id,
                media_type=media_type,
                hdhive_client_factory=hdhive_client_factory,
            )
            resolved["source_discovery"] = "ticket_submission_link"
            resolved["source_discovery_label"] = str(lnk.get("label") or "工单已有 115 投稿链接")
            return resolved
        except Exception as exc:
            errors.append(f"工单 115 链接解析失败: {exc}")

    # Priority 2: Ticket linked HDHive / re0 resource links
    for lnk in existing_links:
        if lnk.get("kind") not in {"hdhive", "re0"} or not lnk.get("url"):
            continue
        try:
            resolved = await resolve_source_link(
                str(lnk["url"]),
                receive_code=receive_code,
                tmdb_id=tmdb_id,
                media_type=media_type,
                hdhive_client_factory=hdhive_client_factory,
            )
            resolved["source_discovery"] = "ticket_hdhive_link"
            resolved["source_discovery_label"] = str(lnk.get("label") or "工单关联影巢/re0 链接")
            return resolved
        except Exception as exc:
            errors.append(f"工单影巢链接解析失败: {exc}")

    # Priority 3: Automatic HDHive search for best 115 resource
    if hdhive_client_factory is None:
        from .refiner_engine.services.hdhive import HDHiveClient
        hdhive_client_factory = HDHiveClient

    client = hdhive_client_factory()
    try:
        raw_items = await client.search(
            keyword=title,
            tmdb_id=int(tmdb_id or 0),
            media_type="movie" if media_type == "movie" else "tv",
            year=year,
        )
        if not raw_items and tmdb_id and title:
            raw_items = await client.search(
                keyword=title,
                tmdb_id=0,
                media_type="movie" if media_type == "movie" else "tv",
                year=year,
            )
    except Exception as exc:
        raise ValueError(f"自动检索影巢失败（可手动粘贴 115 / re0 链接重试）: {exc}") from None
    finally:
        with contextlib.suppress(Exception):
            await client.close()

    ranked = _rank_hdhive_115_candidates(raw_items)
    if not ranked:
        detail = f"（已尝试工单链接：{'；'.join(errors[:2])}）" if errors else ""
        raise ValueError(f"未在影巢自动检索到可用的 115 资源{detail}，请手动粘贴 115 / 影巢 / re0.me 链接")

    for cand in ranked[:3]:
        slug = str(cand.get("slug") or "").strip()
        if not slug:
            continue
        try:
            resolved = await resolve_source_link(
                cand.get("resource_url") or "",
                hdhive_slug=slug,
                tmdb_id=tmdb_id,
                media_type=media_type,
                hdhive_client_factory=hdhive_client_factory,
            )
            resolved["source_discovery"] = "hdhive_auto_search"
            resolved["source_discovery_label"] = f"自动检索影巢最佳 115 资源（{cand['title'][:40]}）"
            resolved["selected_hdhive_candidate"] = cand
            return resolved
        except Exception as exc:
            errors.append(f"影巢候选 {cand['title'][:30]} 解锁失败: {exc}")

    raise ValueError(
        f"影巢自动寻源尝试前 {min(3, len(ranked))} 条 115 资源均未成功（{'；'.join(errors[:2])}），请手动粘贴可用 115 链接"
    )


def _detect_emby_fix_and_delete_candidates(
    *,
    emby_info: dict[str, Any],
    target_tmdb_id: int,
    media_type: str,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Detect missing/wrong Emby ProviderIds.Tmdb (auto-fixable) and duplicates/mis-scraped items (human delete review only)."""
    exact = emby_info.get("exact_items") or []
    by_name = emby_info.get("name_items") or []
    want_type = "Movie" if media_type == "movie" else "Series"

    planned_fix: dict[str, Any] = {
        "needed": False,
        "emby_item_id": "",
        "emby_name": "",
        "old_tmdb_id": 0,
        "new_tmdb_id": int(target_tmdb_id),
        "reason": "",
    }
    delete_candidates: list[dict[str, Any]] = []

    if len(exact) > 1:
        for dup in exact[1:]:
            delete_candidates.append({
                "kind": "emby",
                "label": f"重复 Emby 条目: {dup['name']} (ID: {dup['emby_item_id']})",
                "emby_item_id": dup["emby_item_id"],
                "emby_name": dup["name"],
                "emby_type": dup["type"],
                "emby_path": dup["path"],
                "cloud115_path": dup.get("cloud115_path", ""),
                "reason": f"检测到相同 TMDB={target_tmdb_id} 的重复条目，需主管理员审核确认删除",
            })

    same_type_wrong = [
        it for it in by_name
        if str(it.get("type") or "") == want_type and int(it.get("tmdb_id") or 0) != int(target_tmdb_id)
    ]
    if not exact and same_type_wrong:
        first = same_type_wrong[0]
        planned_fix = {
            "needed": True,
            "emby_item_id": first["emby_item_id"],
            "emby_name": first["name"],
            "old_tmdb_id": int(first.get("tmdb_id") or 0),
            "new_tmdb_id": int(target_tmdb_id),
            "reason": (
                f"Emby 条目《{first['name']}》(ID:{first['emby_item_id']}) "
                f"当前 TMDB={first.get('tmdb_id') or '缺失'}，将在入库后自动补写为 {target_tmdb_id} 并刷新元数据"
            ),
        }
        for extra_wrong in same_type_wrong[1:]:
            delete_candidates.append({
                "kind": "emby",
                "label": f"疑似错刮削 Emby 条目: {extra_wrong['name']} (ID: {extra_wrong['emby_item_id']})",
                "emby_item_id": extra_wrong["emby_item_id"],
                "emby_name": extra_wrong["name"],
                "emby_type": extra_wrong["type"],
                "emby_path": extra_wrong["path"],
                "cloud115_path": extra_wrong.get("cloud115_path", ""),
                "reason": f"同名但 TMDB={extra_wrong.get('tmdb_id') or '缺失'} 与目标 {target_tmdb_id} 不一致，需主管理员审核",
            })
    elif exact and same_type_wrong:
        for wrong in same_type_wrong[:5]:
            if int(wrong.get("tmdb_id") or 0) == 0:
                delete_candidates.append({
                    "kind": "emby",
                    "label": f"未绑定 TMDB 的同名重复条目: {wrong['name']} (ID: {wrong['emby_item_id']})",
                    "emby_item_id": wrong["emby_item_id"],
                    "emby_name": wrong["name"],
                    "emby_type": wrong["type"],
                    "emby_path": wrong["path"],
                    "cloud115_path": wrong.get("cloud115_path", ""),
                    "reason": "与已入库正确条目同名但缺少 TMDB ID，建议主管理员人工审核清理",
                })

    return planned_fix, delete_candidates


def _ensure_pending_delete_review(
    store: RequestAiStore,
    *,
    ticket_type: str,
    ticket_key: str,
    tmdb_id: int,
    season: int,
    feedback_id: int,
    title: str,
    candidates: list[dict[str, Any]],
    actor: dict[str, str],
) -> dict[str, Any] | None:
    """Create a pending human-review delete approval if duplicates/mis-scraped items exist (idempotent; NEVER deletes)."""
    if not candidates:
        return None
    existing_pending, _ = store.list_approvals(status="pending", ticket_key=ticket_key, limit=20)
    cand_eids = sorted(str(c.get("emby_item_id") or "") for c in candidates if c.get("emby_item_id"))
    for ap in existing_pending:
        ap_eids = sorted(str(t.get("emby_item_id") or "") for t in (ap.get("targets") or []) if t.get("emby_item_id"))
        if ap_eids == cand_eids:
            return ap
    target_models = [
        DeleteTargetItem(
            target_id=f"auto_{i}",
            kind=c["kind"],
            label=c["label"],
            emby_item_id=c.get("emby_item_id", ""),
            emby_name=c.get("emby_name", ""),
            emby_type=c.get("emby_type", ""),
            emby_path=c.get("emby_path", ""),
            cloud115_path=c.get("cloud115_path", ""),
            reason=c.get("reason", ""),
        )
        for i, c in enumerate(candidates, start=1)
    ]
    normalized = _validate_and_normalize_delete_targets(target_models)
    return store.create_approval(
        ticket_type=ticket_type,
        ticket_key=ticket_key,
        tmdb_id=tmdb_id,
        season=season,
        feedback_id=feedback_id,
        title=title,
        reason="一键补全预览检测到重复或错刮削条目，仅生成待主管理员人工审核单（绝不自动删除）",
        targets=normalized,
        actor=actor,
    )


def _derive_115_path_from_emby_path(emby_path: str, cms_cfg: dict[str, Any] | None = None) -> str:
    if not emby_path:
        return ""
    local_root = str((cms_cfg or {}).get("LOCAL_PATH") or "/media").rstrip("/")
    cloud_root = str((cms_cfg or {}).get("MEDIA_115_CID_PATH") or "/115/115影视").rstrip("/")
    p = str(emby_path).replace("\\", "/").strip()
    if p.startswith(local_root + "/"):
        p = p[len(local_root):]
    if p.startswith(cloud_root + "/"):
        return p
    return ""


async def _inspect_emby_for_ticket(
    *,
    tmdb_id: int = 0,
    media_type: str = "",
    season: int = 0,
    title: str = "",
    cms_cfg: dict[str, Any] | None = None,
    emby_client_factory: Any = None,
) -> dict[str, Any]:
    if emby_client_factory is None:
        from .refiner_engine.services.emby import EmbyClient
        emby_client_factory = EmbyClient

    emby = emby_client_factory()
    exact_items: list[dict[str, Any]] = []
    name_items: list[dict[str, Any]] = []
    libraries: list[dict[str, Any]] = []
    season_coverage: dict[str, Any] | None = None
    try:
        libraries = await emby.get_libraries()
        if int(tmdb_id or 0) > 0:
            include_types = "Movie" if media_type == "movie" else ("Series" if media_type == "tv" else "Movie,Series")
            res = await emby._get("/emby/Items", {
                "Recursive": "true",
                "IncludeItemTypes": include_types,
                "AnyProviderIdEquals": f"tmdb.{int(tmdb_id)}",
                "Fields": "ProviderIds,Path,ProductionYear,MediaSources,ChildCount,RecursiveItemCount",
                "Limit": 30,
            })
            for item in ((res or {}).get("Items") or []) if isinstance(res, dict) else []:
                if isinstance(item, dict) and item.get("Id"):
                    exact_items.append(_summarize_emby_item(item, cms_cfg))
        if title:
            clean_q = re.sub(r"\s*(?:第\s*\d+\s*季|S\d{1,2})\s*$", "", str(title).strip(), flags=re.IGNORECASE).strip() or title
            res = await emby._get("/emby/Items", {
                "Recursive": "true",
                "IncludeItemTypes": "Movie,Series",
                "SearchTerm": clean_q[:120],
                "Fields": "ProviderIds,Path,ProductionYear,MediaSources,ChildCount,RecursiveItemCount",
                "Limit": 20,
            })
            seen = {it["emby_item_id"] for it in exact_items}
            for item in ((res or {}).get("Items") or []) if isinstance(res, dict) else []:
                if isinstance(item, dict) and item.get("Id") and str(item["Id"]) not in seen:
                    name_items.append(_summarize_emby_item(item, cms_cfg))
                    seen.add(str(item["Id"]))
        if media_type == "tv" and int(season or 0) > 0 and exact_items:
            expected, expected_error = await _fetch_tmdb_season_expected(int(tmdb_id or 0), int(season))
            coverage_rows: list[dict[str, Any]] = []
            for item in exact_items:
                if item.get("type") != "Series" or not item.get("emby_item_id"):
                    continue
                try:
                    episodes = await _fetch_emby_series_episodes(emby, str(item["emby_item_id"]))
                    item["season_coverage"] = coverage_snapshot(episodes, int(season), expected)
                except Exception as exc:
                    item["season_coverage"] = unknown_coverage(
                        int(season), "emby_episodes_request_failed", present=[]
                    )
                    LOG.warning(
                        "[REQUEST-AI] episode inventory failed series=%s type=%s",
                        item.get("emby_item_id"), type(exc).__name__,
                    )
                coverage_rows.append(item["season_coverage"])
            if coverage_rows:
                coverage_rows.sort(key=lambda row: (
                    0 if row.get("status") == "confirmed_complete" else 1,
                    -(int(row.get("present_count") or 0)),
                ))
                season_coverage = coverage_rows[0]
                if expected_error:
                    season_coverage = dict(season_coverage)
                    season_coverage["diagnostic"] = expected_error
        elif media_type == "tv" and int(season or 0) > 0:
            season_coverage = unknown_coverage(int(season), "emby_item_not_found", present=[])
    finally:
        with contextlib.suppress(Exception):
            await emby.close()

    return {
        "exact_items": exact_items,
        "name_items": name_items,
        "all_items": exact_items + name_items,
        "libraries": libraries,
        "season_coverage": season_coverage,
    }


def _summarize_emby_item(item: dict[str, Any], cms_cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    providers = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
    tmdb_val = str(providers.get("Tmdb") or providers.get("tmdb") or "").strip()
    path = str(item.get("Path") or "").strip()
    if not path:
        sources = item.get("MediaSources") or []
        if sources and isinstance(sources[0], dict):
            path = str(sources[0].get("Path") or "").strip()
    child_count = item.get("ChildCount")
    recursive_item_count = item.get("RecursiveItemCount")
    child_count_known = isinstance(child_count, int) and not isinstance(child_count, bool) and child_count >= 0
    recursive_item_count_known = (
        isinstance(recursive_item_count, int)
        and not isinstance(recursive_item_count, bool)
        and recursive_item_count >= 0
    )
    return {
        "emby_item_id": str(item.get("Id") or "").strip(),
        "name": str(item.get("Name") or "").strip(),
        "type": str(item.get("Type") or "").strip(),
        "year": item.get("ProductionYear") or "",
        "tmdb_id": int(tmdb_val) if tmdb_val.isdigit() else 0,
        "path": path,
        "cloud115_path": _derive_115_path_from_emby_path(path, cms_cfg),
        "child_count": int(child_count) if child_count_known else None,
        "child_count_known": child_count_known,
        "recursive_item_count": int(recursive_item_count) if recursive_item_count_known else None,
        "recursive_item_count_known": recursive_item_count_known,
    }


async def _fetch_emby_series_episodes(emby: Any, series_id: str) -> list[dict[str, Any]]:
    """Read every episode page for one Series; never infer coverage from aggregates."""
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    start = 0
    total: int | None = None
    while start < 10000:
        data = await emby._get("/emby/Items", {
            "ParentId": series_id,
            "Recursive": "true",
            "IncludeItemTypes": "Episode",
            "Fields": "ParentIndexNumber,IndexNumber,IndexNumberEnd,LocationType,Path",
            "StartIndex": start,
            "Limit": 500,
        })
        if not isinstance(data, dict) or not isinstance(data.get("Items"), list):
            raise ValueError("emby_episode_response_invalid")
        batch = data["Items"]
        page_total = data.get("TotalRecordCount")
        if not isinstance(page_total, int) or isinstance(page_total, bool) or page_total < 0:
            raise ValueError("emby_episode_total_invalid")
        if total is not None and page_total != total:
            raise ValueError("emby_episode_inventory_changed")
        total = page_total
        if start + len(batch) > total or (not batch and start < total):
            raise ValueError("emby_episode_page_incomplete")
        for item in batch:
            if not isinstance(item, dict):
                raise ValueError("emby_episode_item_invalid")
            item_id = str(item.get("Id") or "")
            if item_id:
                if item_id in seen:
                    raise ValueError("emby_episode_page_duplicate")
                seen.add(item_id)
            rows.append(item)
        if start + len(batch) == total:
            return rows
        if not batch:
            raise ValueError("emby_episode_page_incomplete")
        start += len(batch)
    raise ValueError("emby_episode_inventory_too_large")


async def _fetch_tmdb_season_expected(tmdb_id: int, season: int) -> tuple[set[int] | None, str]:
    if tmdb_id <= 0 or season < 0:
        return None, "tmdb_season_not_requested"
    try:
        data = await asyncio.to_thread(_tmdb_api_get, f"tv/{int(tmdb_id)}/season/{int(season)}")
    except Exception as exc:
        LOG.warning("[REQUEST-AI] tmdb season inventory failed type=%s", type(exc).__name__)
        return None, "tmdb_season_request_failed"
    if (
        not isinstance(data, dict)
        or data.get("season_number") != season
        or not isinstance(data.get("episodes"), list)
        or not data["episodes"]
    ):
        return None, "tmdb_season_invalid"
    expected: set[int] = set()
    for episode in data["episodes"]:
        if not isinstance(episode, dict) or episode.get("season_number") != season:
            return None, "tmdb_season_invalid"
        number = episode.get("episode_number")
        if not isinstance(number, int) or isinstance(number, bool) or number <= 0 or number in expected:
            return None, "tmdb_season_invalid"
        expected.add(number)
    return expected, ""


def _open_system_db() -> sqlite3.Connection:
    from app.core.database import SYSTEM_DB_PATH, get_db_connection
    return get_db_connection(SYSTEM_DB_PATH)


def _load_ticket_from_db(
    ticket_type: str,
    *,
    tmdb_id: int = 0,
    season: int = 0,
    feedback_id: int = 0,
    conn_factory: Any = None,
) -> dict[str, Any]:
    conn = (conn_factory or _open_system_db)()
    try:
        if ticket_type == "feedback":
            row = conn.execute(
                "SELECT * FROM media_feedback WHERE id = ? LIMIT 1",
                (int(feedback_id),),
            ).fetchone()
            if not row:
                raise HTTPException(404, "未找到对应的异常反馈工单")
            fb = dict(row)
            links: list[dict[str, str]] = []
            desc = str(fb.get("description") or "")
            for url in _URL_RE.findall(desc):
                host = (urlsplit(url).hostname or "").lower()
                if host in _CLOUD115_HOSTS:
                    links.append({"kind": "cloud115", "url": url, "source": "feedback_description", "label": "报错描述中的 115 链接"})
                elif host in _HDHIVE_HOSTS:
                    links.append({"kind": "re0" if "re0.me" in host else "hdhive", "url": url, "source": "feedback_description", "label": "报错描述中的影巢/re0 链接"})
            return {
                "ticket_type": "feedback",
                "ticket_key": _ticket_key("feedback", feedback_id=int(fb["id"])),
                "feedback_id": int(fb["id"]),
                "tmdb_id": 0,
                "season": 0,
                "media_type": "",
                "title": str(fb.get("item_name") or "").strip(),
                "issue_type": str(fb.get("issue_type") or "").strip(),
                "description": desc,
                "username": str(fb.get("username") or "").strip(),
                "status": int(fb.get("status") or 0),
                "poster_path": str(fb.get("poster_path") or ""),
                "created_at": str(fb.get("created_at") or ""),
                "existing_links": links,
                "recent_events": [],
            }

        row = conn.execute(
            "SELECT * FROM media_requests WHERE tmdb_id = ? AND season = ? LIMIT 1",
            (int(tmdb_id), int(season or 0)),
        ).fetchone()
        if not row:
            raise HTTPException(404, "未找到对应的求片工单")
        req = dict(row)
        events = [
            dict(r)
            for r in conn.execute(
                """SELECT id, event_type, source, actor_name, message, details, created_at
                   FROM media_request_events
                   WHERE tmdb_id = ? AND season = ?
                   ORDER BY id DESC LIMIT 20""",
                (int(tmdb_id), int(season or 0)),
            ).fetchall()
        ]
        existing_links: list[dict[str, str]] = []
        seen_urls: set[str] = set()
        for ev in events:
            details_raw = ev.get("details")
            details = {}
            if isinstance(details_raw, str):
                with contextlib.suppress(Exception):
                    details = json.loads(details_raw)
            elif isinstance(details_raw, dict):
                details = details_raw
            share_u = str(details.get("share_url") or "").strip()
            rc = str(details.get("receive_code") or "").strip()
            if share_u and share_u not in seen_urls:
                seen_urls.add(share_u)
                existing_links.append({
                    "kind": "cloud115",
                    "url": share_u,
                    "receive_code": rc,
                    "source": str(ev.get("event_type") or "event"),
                    "label": "工单投稿 115 分享链接",
                })
            for url in _URL_RE.findall(str(ev.get("message") or "")):
                if url in seen_urls:
                    continue
                host = (urlsplit(url).hostname or "").lower()
                if host in _CLOUD115_HOSTS:
                    seen_urls.add(url)
                    existing_links.append({
                        "kind": "cloud115",
                        "url": url,
                        "receive_code": _extract_code_from_text(url, str(ev.get("message") or "")),
                        "source": str(ev.get("event_type") or "event"),
                        "label": "时间线 115 链接",
                    })
                elif host in _HDHIVE_HOSTS:
                    seen_urls.add(url)
                    existing_links.append({
                        "kind": "re0" if "re0.me" in host else "hdhive",
                        "url": url,
                        "receive_code": "",
                        "source": str(ev.get("event_type") or "event"),
                        "label": "时间线影巢/re0 链接",
                    })

        # Check hdhive_request_links table if present
        with contextlib.suppress(Exception):
            hrow = conn.execute(
                "SELECT media_url, media_slug FROM hdhive_request_links WHERE tmdb_id = ? AND season = ? LIMIT 1",
                (int(tmdb_id), int(season or 0)),
            ).fetchone()
            if hrow:
                murl = str(hrow["media_url"] or "").strip()
                if murl and murl not in seen_urls:
                    seen_urls.add(murl)
                    existing_links.append({
                        "kind": "re0" if "re0.me" in murl else "hdhive",
                        "url": murl,
                        "receive_code": "",
                        "source": "hdhive_request_links",
                        "label": "已关联影巢/re0 页面",
                    })

        return {
            "ticket_type": "request",
            "ticket_key": _ticket_key("request", tmdb_id=int(req["tmdb_id"]), season=int(req.get("season") or 0)),
            "feedback_id": 0,
            "tmdb_id": int(req["tmdb_id"]),
            "season": int(req.get("season") or 0),
            "media_type": str(req.get("media_type") or "tv").strip().lower(),
            "title": str(req.get("title") or "").strip(),
            "year": str(req.get("year") or "").strip(),
            "status": int(req.get("status") or 0),
            "request_type": str(req.get("request_type") or "new"),
            "episodes": str(req.get("episodes") or ""),
            "reject_reason": str(req.get("reject_reason") or ""),
            "poster_path": str(req.get("poster_path") or ""),
            "created_at": str(req.get("created_at") or ""),
            "existing_links": existing_links,
            "recent_events": [
                {
                    "event_type": e.get("event_type"),
                    "message": e.get("message"),
                    "actor_name": e.get("actor_name"),
                    "created_at": e.get("created_at"),
                }
                for e in events[:8]
            ],
        }
    finally:
        with contextlib.suppress(Exception):
            conn.close()


# ---------------------------------------------------------------------------
# AI Diagnosis & Deterministic Fallback
# ---------------------------------------------------------------------------

def _fallback_diagnose(
    ticket: dict[str, Any],
    emby_info: dict[str, Any],
    tmdb_info: dict[str, Any],
) -> dict[str, Any]:
    exact = emby_info.get("exact_items") or []
    name_matches = emby_info.get("name_items") or []
    all_emby = emby_info.get("all_items") or []
    candidates = tmdb_info.get("candidates") or []

    recommended: list[str] = []
    delete_candidates: list[dict[str, Any]] = []
    notes: list[str] = []
    suggested_fix: dict[str, Any] = {
        "needed": False,
        "tmdb_id": int(ticket.get("tmdb_id") or 0),
        "media_type": ticket.get("media_type") or "tv",
        "season": int(ticket.get("season") or 0),
        "emby_item_id": "",
        "reason": "",
    }
    issue_category = "other"
    coverage = emby_info.get("season_coverage") or {}
    coverage_status = str(coverage.get("status") or "unknown")
    coverage_expected = coverage.get("expected_count")
    coverage_present = coverage.get("present_count")
    coverage_missing = coverage.get("missing_episodes") or []

    text_blob = f"{ticket.get('issue_type', '')} {ticket.get('description', '')} {ticket.get('reject_reason', '')}".lower()

    # Detect duplicates in Emby
    if len(exact) > 1:
        issue_category = "duplicate_item"
        recommended.append("delete_review")
        notes.append(f"Emby 中检测到 {len(exact)} 个相同 TMDB ID 的重复条目，建议提交人工删除审核保留最优项")
        for dup in exact[1:]:
            delete_candidates.append({
                "kind": "emby",
                "emby_item_id": dup["emby_item_id"],
                "emby_name": dup["name"],
                "emby_type": dup["type"],
                "emby_path": dup["path"],
                "cloud115_path": dup.get("cloud115_path", ""),
                "label": f"重复 Emby 条目: {dup['name']} (ID: {dup['emby_item_id']})",
                "reason": "相同 TMDB ID 重复条目",
            })

    # Detect mis-scraped Emby item (name matched, different TMDB ID)
    target_tmdb = int(ticket.get("tmdb_id") or 0)
    if not target_tmdb and candidates:
        target_tmdb = int(candidates[0].get("tmdb_id") or 0)
        suggested_fix["tmdb_id"] = target_tmdb
        suggested_fix["media_type"] = candidates[0].get("media_type") or "tv"

    wrong_emby = [
        it for it in name_matches
        if target_tmdb and int(it.get("tmdb_id") or 0) != target_tmdb
    ]
    if not exact and wrong_emby:
        issue_category = "wrong_tmdb"
        recommended.append("fix_tmdb")
        first = wrong_emby[0]
        suggested_fix = {
            "needed": True,
            "tmdb_id": target_tmdb,
            "media_type": ticket.get("media_type") or ("movie" if first.get("type") == "Movie" else "tv"),
            "season": int(ticket.get("season") or 0),
            "emby_item_id": first["emby_item_id"],
            "reason": f"Emby 条目《{first['name']}》当前 TMDB={first.get('tmdb_id') or '未绑定'}，与目标 TMDB={target_tmdb} 不一致",
        }
        notes.append(suggested_fix["reason"])

    # A confirmed complete target season is a fact, not a guess. Do not let a
    # manual-transfer or quality complaint turn it back into a missing resource.
    if len(exact) == 1 and coverage_status == "confirmed_complete":
        issue_category = "already_available"
        recommended = []
        notes.append(
            f"Emby 目标季已逐集核验完整：{coverage_present}/{coverage_expected}，无需转存"
        )
        return {
            "summary": f"目标季已完整入库（{coverage_present}/{coverage_expected}）",
            "issue_category": issue_category,
            "confidence": "high",
            "recommended_actions": recommended,
            "suggested_fix": suggested_fix,
            "delete_candidates": delete_candidates,
            "hdhive_query": str(ticket.get("title") or "").strip(),
            "notes": notes,
            "season_coverage": coverage,
        }

    # Detect missing resource or subtitle/quality feedback
    if not exact and not wrong_emby:
        issue_category = "missing_resource"
        recommended.append("transfer")
        notes.append("Emby 尚未匹配到该 TMDB 条目，建议检索影巢或粘贴 115 / re0 链接生成入库预览后转存")
    elif any(k in text_blob for k in ("错", "不对", "重复", "刮削", "识别")):
        if "delete_review" not in recommended and all_emby:
            recommended.append("delete_review")
        if "fix_tmdb" not in recommended:
            recommended.append("fix_tmdb")
        if all_emby and not delete_candidates:
            top = all_emby[0]
            delete_candidates.append({
                "kind": "emby",
                "emby_item_id": top["emby_item_id"],
                "emby_name": top["name"],
                "emby_type": top["type"],
                "emby_path": top["path"],
                "cloud115_path": top.get("cloud115_path", ""),
                "label": f"疑似错误条目: {top['name']} (ID: {top['emby_item_id']})",
                "reason": "反馈提及资源不对/错误，需人工确认是否删除",
            })
        notes.append("用户反馈提及资源不对或错刮削，可核对 TMDB 修正或生成删除待审核单")
    elif any(k in text_blob for k in ("字幕", "少", "缺", "画质", "音轨", "无法播放")):
        issue_category = "subtitle_or_quality"
        recommended.append("transfer")
        if coverage_status == "confirmed_partial":
            notes.append(
                f"目标季已入库 {coverage_present}/{coverage_expected}，缺集："
                + ",".join(f"E{n}" for n in coverage_missing[:20])
            )
        elif coverage_status == "unknown":
            notes.append("分集库存查询未确认，不能把未知当作 0 集；请查看诊断原因后重试")
        else:
            notes.append("用户反馈缺少集数/字幕或画质问题，建议通过一键转存补齐或替换资源")

    if not recommended:
        recommended = ["transfer"]

    summary_parts = []
    if exact:
        summary_parts.append(f"Emby 已匹配 {len(exact)} 条记录")
    elif wrong_emby:
        summary_parts.append(f"Emby 同名条目 TMDB 不一致（共 {len(wrong_emby)} 条）")
    else:
        summary_parts.append("Emby 尚未入库该条目")
    if ticket.get("existing_links"):
        summary_parts.append(f"已带入 {len(ticket['existing_links'])} 个工单链接")
    if delete_candidates:
        summary_parts.append(f"发现 {len(delete_candidates)} 项建议人工复核删除")

    return {
        "summary": "；".join(summary_parts),
        "issue_category": issue_category,
        "confidence": "medium",
        "recommended_actions": recommended,
        "suggested_fix": suggested_fix,
        "delete_candidates": delete_candidates,
        "hdhive_query": str(ticket.get("title") or "").strip(),
        "notes": notes,
        "season_coverage": coverage or None,
    }


def _call_llm_diagnose_sync(
    llm_cfg: dict[str, str],
    ticket: dict[str, Any],
    emby_info: dict[str, Any],
    tmdb_info: dict[str, Any],
    query_hint: str = "",
) -> dict[str, Any]:
    from .gaps_ai_import import _extract_json_object

    system_prompt = (
        "你是 MediaHub 工单运维 AI 助手，负责分析求片工单与用户报错工单。\n"
        "严格要求：\n"
        "1. 仅输出合法 JSON，不要输出任何额外说明或 markdown 代码块。\n"
        "2. 严禁虚构不存在的 emby_item_id 或路径；所有引用的 emby_item_id 必须来自输入的 emby_items。\n"
        "3. 涉及删除 Emby 条目或 115 文件时，只能放入 delete_candidates 供人工审核，严禁宣称已删除。\n"
        "4. season_coverage.status=confirmed_complete 时，目标季已逐集完整入库；"
        "必须输出 issue_category=already_available 且 recommended_actions=[]，"
        "严禁建议 transfer 或声称缺集。status=unknown 时不得把缺省值当作 0 集。\n"
        "5. JSON 结构：\n"
        '{"summary":"简短中文诊断结论","issue_category":"already_available|missing_resource|wrong_tmdb|duplicate_item|subtitle_or_quality|wrong_file|other",'
        '"confidence":"high|medium|low","recommended_actions":["transfer","fix_tmdb","delete_review"],'
        '"suggested_fix":{"needed":false,"tmdb_id":0,"media_type":"tv","season":0,"emby_item_id":"","reason":""},'
        '"delete_candidates":[{"kind":"emby","emby_item_id":"","cloud115_path":"","label":"","reason":""}],'
        '"hdhive_query":"推荐检索片名","notes":["简短建议"]}'
    )
    user_payload = {
        "ticket": {
            "ticket_type": ticket.get("ticket_type"),
            "tmdb_id": ticket.get("tmdb_id"),
            "season": ticket.get("season"),
            "media_type": ticket.get("media_type"),
            "title": ticket.get("title"),
            "year": ticket.get("year"),
            "status": ticket.get("status"),
            "issue_type": ticket.get("issue_type", ""),
            "description": ticket.get("description", ""),
            "reject_reason": ticket.get("reject_reason", ""),
            "existing_links_count": len(ticket.get("existing_links") or []),
            "recent_events": ticket.get("recent_events") or [],
        },
        "query_hint": query_hint,
        "season_coverage": emby_info.get("season_coverage"),
        "emby_items": (emby_info.get("all_items") or [])[:12],
        "tmdb_candidates": (tmdb_info.get("candidates") or [])[:6],
    }
    resp = requests.post(
        f"{llm_cfg['base_url']}/chat/completions",
        headers={
            "Authorization": f"Bearer {llm_cfg['api_key']}",
            "Content-Type": "application/json",
        },
        json={
            "model": llm_cfg["model"],
            "temperature": 0.1,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": json.dumps(user_payload, ensure_ascii=False)},
            ],
        },
        timeout=(5, 45),
    )
    resp.raise_for_status()
    data = resp.json()
    content = ((((data.get("choices") or [{}])[0]).get("message") or {}).get("content") or "").strip()
    return _extract_json_object(content)


def _sanitize_diagnosis(
    raw: dict[str, Any],
    ticket: dict[str, Any],
    emby_info: dict[str, Any],
) -> dict[str, Any]:
    known_emby = {
        str(it["emby_item_id"]): it
        for it in (emby_info.get("all_items") or [])
        if it.get("emby_item_id")
    }
    coverage = emby_info.get("season_coverage") or {}
    coverage_complete = str(coverage.get("status") or "") == "confirmed_complete"
    valid_actions = [
        a for a in (raw.get("recommended_actions") or [])
        if a in {"transfer", "fix_tmdb", "delete_review"}
    ]
    if coverage_complete:
        valid_actions = [a for a in valid_actions if a == "delete_review"]
        if len(emby_info.get("exact_items") or []) > 1 and "delete_review" not in valid_actions:
            valid_actions.append("delete_review")
    elif not valid_actions:
        valid_actions = ["transfer"]

    sf_raw = raw.get("suggested_fix") if isinstance(raw.get("suggested_fix"), dict) else {}
    sf_emby = str(sf_raw.get("emby_item_id") or "").strip()
    if sf_emby and sf_emby not in known_emby:
        sf_emby = ""
    sf_mt = str(sf_raw.get("media_type") or ticket.get("media_type") or "tv").strip().lower()
    if sf_mt not in {"movie", "tv"}:
        sf_mt = "tv"
    try:
        sf_tmdb = max(0, int(sf_raw.get("tmdb_id") or ticket.get("tmdb_id") or 0))
    except (TypeError, ValueError):
        sf_tmdb = int(ticket.get("tmdb_id") or 0)
    try:
        sf_season = 0 if sf_mt == "movie" else max(0, min(99, int(sf_raw.get("season") or ticket.get("season") or 0)))
    except (TypeError, ValueError):
        sf_season = int(ticket.get("season") or 0)

    del_cands: list[dict[str, Any]] = []
    for cand in raw.get("delete_candidates") or []:
        if not isinstance(cand, dict):
            continue
        kind = str(cand.get("kind") or "emby").strip().lower()
        eid = str(cand.get("emby_item_id") or "").strip()
        cpath = str(cand.get("cloud115_path") or "").strip()
        if kind == "emby":
            if eid not in known_emby:
                continue
            ref = known_emby[eid]
            del_cands.append({
                "kind": "emby",
                "emby_item_id": eid,
                "emby_name": ref["name"],
                "emby_type": ref["type"],
                "emby_path": ref["path"],
                "cloud115_path": cpath or ref.get("cloud115_path", ""),
                "label": str(cand.get("label") or f"Emby 条目: {ref['name']}")[:200],
                "reason": str(cand.get("reason") or "AI 诊断建议人工复核删除")[:240],
            })
        elif kind == "cloud115" and cpath.startswith("/115/"):
            del_cands.append({
                "kind": "cloud115",
                "emby_item_id": eid if eid in known_emby else "",
                "emby_name": "",
                "emby_type": "",
                "emby_path": "",
                "cloud115_path": cpath,
                "label": str(cand.get("label") or f"115 文件: {PurePosixPath(cpath).name}")[:200],
                "reason": str(cand.get("reason") or "AI 诊断建议人工复核删除")[:240],
            })

    summary = str(raw.get("summary") or "AI 已完成工单诊断")[:400]
    issue_category = str(raw.get("issue_category") or "other")[:40]
    if coverage_complete:
        issue_category = "already_available"
        summary = (
            f"目标季已完整入库（{coverage.get('present_count')}/"
            f"{coverage.get('expected_count')}），无需转存"
        )
        sf_raw = dict(sf_raw)
        sf_raw["needed"] = False
        sf_raw["reason"] = "目标季逐集覆盖已确认完整"

    return {
        "summary": summary,
        "issue_category": issue_category,
        "confidence": str(raw.get("confidence") or "medium")[:20],
        "recommended_actions": valid_actions,
        "suggested_fix": {
            "needed": bool(sf_raw.get("needed")),
            "tmdb_id": sf_tmdb,
            "media_type": sf_mt,
            "season": sf_season,
            "emby_item_id": sf_emby,
            "reason": str(sf_raw.get("reason") or "")[:300],
        },
        "delete_candidates": del_cands,
        "hdhive_query": str(raw.get("hdhive_query") or ticket.get("title") or "").strip()[:200],
        "notes": [str(n).strip()[:240] for n in (raw.get("notes") or []) if str(n).strip()][:8],
        "season_coverage": coverage or None,
    }


# ---------------------------------------------------------------------------
# Frozen Plan Snapshot & Plan-Locked Execution + Preview-vs-Emby Verification
# ---------------------------------------------------------------------------

def _compute_plan_hash(plan_core: dict[str, Any]) -> str:
    canonical = {
        "share_code": plan_core["share_code"],
        "receive_code": plan_core.get("receive_code") or "",
        "media_type": plan_core["media_type"],
        "tmdb_id": int(plan_core["tmdb_id"]),
        "title": plan_core["title"],
        "library_name": plan_core.get("library_name") or "",
        "target_115_path": plan_core["target_115_path"],
        "target_115_segments": list(plan_core.get("target_115_segments") or []),
        "local_emby_path": plan_core["local_emby_path"],
        "mappings": [
            {
                "index": int(m["index"]),
                "path": str(m["path"]),
                "action": str(m["action"]),
                "season": int(m.get("season") or 0),
                "episode": int(m.get("episode") or 0),
                "target_name": str(m.get("target_name") or ""),
                "expected_emby_path": str(m.get("expected_emby_path") or ""),
            }
            for m in (plan_core.get("mappings") or [])
        ],
    }
    return hashlib.sha256(json.dumps(canonical, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


def _enrich_plan_mappings(
    raw_mappings: list[dict[str, Any]],
    *,
    media_type: str,
    target_115_path: str,
    local_emby_path: str,
) -> list[dict[str, Any]]:
    base_115 = str(target_115_path or "").rstrip("/")
    base_emby = str(local_emby_path or "").rstrip("/")
    enriched: list[dict[str, Any]] = []
    for m in raw_mappings:
        item = dict(m)
        season = int(item.get("season") or 0)
        episode = int(item.get("episode") or 0)
        action = "import" if str(item.get("action") or "").lower() == "import" else "skip"
        target_name = str(item.get("target_name") or item.get("name") or PurePosixPath(str(item.get("path") or "")).name)
        target_folder = f"Season {season}" if (media_type == "tv" and action == "import") else ""
        if action == "import":
            p_115 = f"{base_115}/{target_folder}/{target_name}" if target_folder else f"{base_115}/{target_name}"
            strm_name = str(PurePosixPath(target_name).with_suffix(".strm"))
            p_emby = f"{base_emby}/{target_folder}/{strm_name}" if target_folder else f"{base_emby}/{strm_name}"
        else:
            p_115 = ""
            p_emby = ""
        ep_code = "MOVIE" if media_type == "movie" else (
            f"S{season:02d}E{episode:02d}" if episode > 0 else ""
        )
        item.update({
            "action": action,
            "season": season,
            "episode": episode,
            "is_special": bool(media_type == "tv" and season == 0 and episode > 0),
            "episode_code": ep_code,
            "target_folder": target_folder,
            "target_name": target_name,
            "expected_115_path": p_115,
            "expected_emby_path": p_emby,
        })
        enriched.append(item)
    return enriched


def apply_plan_action_overrides(
    frozen_plan: dict[str, Any],
    overrides: list[AiMappingActionOverride] | None,
) -> dict[str, Any]:
    """Allow toggling import/skip on existing preview rows without ever re-invoking LLM."""
    plan = json.loads(json.dumps(frozen_plan, ensure_ascii=False))
    if not overrides:
        return plan
    ov_map = {int(o.index): str(o.action) for o in overrides}
    by_idx = {int(m["index"]): m for m in plan.get("mappings") or []}
    for idx in ov_map:
        if idx not in by_idx:
            raise ValueError(f"覆盖项 index={idx} 不在预览快照中")
    updated = []
    for m in plan.get("mappings") or []:
        row = dict(m)
        idx = int(row["index"])
        if idx in ov_map:
            row["action"] = ov_map[idx]
            if row["action"] == "skip" and "手动" not in str(row.get("reason") or ""):
                row["reason"] = "管理员在预览中取消入库"
        updated.append(row)
    plan["mappings"] = _enrich_plan_mappings(
        updated,
        media_type=plan["media_type"],
        target_115_path=plan["target_115_path"],
        local_emby_path=plan["local_emby_path"],
    )
    plan["import_count"] = sum(1 for m in plan["mappings"] if m["action"] == "import")
    plan["skip_count"] = len(plan["mappings"]) - plan["import_count"]
    plan["plan_hash"] = _compute_plan_hash(plan)
    return plan


def _normalize_path(p: str) -> str:
    return str(p or "").replace("\\", "/").strip()


def _path_matches_expected(actual_path: str, expected_strm_path: str, expected_target_name: str) -> bool:
    act = _normalize_path(actual_path)
    exp = _normalize_path(expected_strm_path)
    if not act or not exp:
        return False
    if act == exp or act.casefold() == exp.casefold():
        return True
    # Also accept direct video file with identical parent & filename stem (in case Emby points directly to 115 mount)
    act_p = PurePosixPath(act)
    exp_p = PurePosixPath(exp)
    target_p = PurePosixPath(expected_target_name)
    if str(act_p.parent).casefold() == str(exp_p.parent).casefold():
        if act_p.name.casefold() in {exp_p.name.casefold(), target_p.name.casefold()}:
            return True
    return False


async def verify_plan_against_emby(
    locked_plan: dict[str, Any],
    emby_client: Any,
) -> dict[str, Any]:
    """Compare every expected import item in locked_plan against live Emby items."""
    tmdb_id = int(locked_plan["tmdb_id"])
    media_type = str(locked_plan["media_type"])
    expected_imports = [m for m in (locked_plan.get("mappings") or []) if m.get("action") == "import"]
    item_type = "Movie" if media_type == "movie" else "Series"

    emby_res = await emby_client._get("/emby/Items", {
        "Recursive": "true",
        "IncludeItemTypes": item_type,
        "AnyProviderIdEquals": f"tmdb.{tmdb_id}",
        "Fields": "ProviderIds,Path,MediaSources",
        "Limit": 20,
    })
    matched_roots = [
        it for it in (((emby_res or {}).get("Items") or []) if isinstance(emby_res, dict) else [])
        if isinstance(it, dict) and it.get("Id")
    ]
    root_item = matched_roots[0] if matched_roots else None
    root_id = str((root_item or {}).get("Id") or "").strip()
    root_providers = (root_item or {}).get("ProviderIds") if isinstance((root_item or {}).get("ProviderIds"), dict) else {}
    actual_root_tmdb = str(root_providers.get("Tmdb") or root_providers.get("tmdb") or "").strip()
    tmdb_matched = bool(root_item and actual_root_tmdb == str(tmdb_id))

    episodes: list[dict[str, Any]] = []
    if media_type == "tv" and root_id:
        ep_res = await emby_client._get("/emby/Items", {
            "ParentId": root_id,
            "Recursive": "true",
            "IncludeItemTypes": "Episode",
            "Fields": "ParentIndexNumber,IndexNumber,IndexNumberEnd,LocationType,Path,MediaSources,ProviderIds",
            "Limit": 2000,
        })
        for ep in (((ep_res or {}).get("Items") or []) if isinstance(ep_res, dict) else []):
            if not isinstance(ep, dict):
                continue
            if ep.get("LocationType") == "Virtual" or ep.get("IsMissing"):
                continue
            episodes.append(ep)

    rows: list[dict[str, Any]] = []
    matched_count = 0
    missing_count = 0
    mismatched_count = 0

    for exp in expected_imports:
        exp_season = int(exp.get("season") or 0)
        exp_episode = int(exp.get("episode") or 0)
        exp_path = str(exp.get("expected_emby_path") or "")
        exp_name = str(exp.get("target_name") or "")
        ep_code = str(exp.get("episode_code") or ("MOVIE" if media_type == "movie" else f"S{exp_season:02d}E{exp_episode:02d}"))

        if not root_item:
            missing_count += 1
            rows.append({
                "index": int(exp.get("index") or 0),
                "source_path": str(exp.get("path") or ""),
                "target_name": exp_name,
                "season": exp_season,
                "episode": exp_episode,
                "episode_code": ep_code,
                "expected_emby_path": exp_path,
                "actual_emby_path": "",
                "actual_season": 0,
                "actual_episode": 0,
                "actual_tmdb_id": "",
                "status": "missing",
                "detail": f"Emby 中未找到 TMDB={tmdb_id} 对应的{('电影' if media_type == 'movie' else '剧集')}条目",
            })
            continue

        if media_type == "movie":
            candidate_paths: list[str] = []
            for m_item in matched_roots:
                if m_item.get("Path"):
                    candidate_paths.append(_normalize_path(m_item["Path"]))
                for src in m_item.get("MediaSources") or []:
                    if isinstance(src, dict) and src.get("Path"):
                        candidate_paths.append(_normalize_path(src["Path"]))
            hit_path = next((p for p in candidate_paths if _path_matches_expected(p, exp_path, exp_name)), "")
            if hit_path and tmdb_matched:
                matched_count += 1
                rows.append({
                    "index": int(exp.get("index") or 0),
                    "source_path": str(exp.get("path") or ""),
                    "target_name": exp_name,
                    "season": 0,
                    "episode": 0,
                    "episode_code": "MOVIE",
                    "expected_emby_path": exp_path,
                    "actual_emby_path": hit_path,
                    "actual_season": 0,
                    "actual_episode": 0,
                    "actual_tmdb_id": actual_root_tmdb,
                    "status": "matched",
                    "detail": "电影路径、文件名与 TMDB ProviderId 均与预览一致",
                })
            else:
                mismatched_count += 1
                actual_first = candidate_paths[0] if candidate_paths else ""
                rows.append({
                    "index": int(exp.get("index") or 0),
                    "source_path": str(exp.get("path") or ""),
                    "target_name": exp_name,
                    "season": 0,
                    "episode": 0,
                    "episode_code": "MOVIE",
                    "expected_emby_path": exp_path,
                    "actual_emby_path": actual_first,
                    "actual_season": 0,
                    "actual_episode": 0,
                    "actual_tmdb_id": actual_root_tmdb,
                    "status": "mismatched" if actual_first else "missing",
                    "detail": (
                        f"Emby 实际路径或 TMDB 与预览不一致（实际: {actual_first or '无'}，TMDB={actual_root_tmdb or '无'}）"
                    ),
                })
            continue

        # TV episode matching
        def _ep_paths(ep_obj: dict[str, Any]) -> list[str]:
            out = []
            if ep_obj.get("Path"):
                out.append(_normalize_path(ep_obj["Path"]))
            for src in ep_obj.get("MediaSources") or []:
                if isinstance(src, dict) and src.get("Path"):
                    out.append(_normalize_path(src["Path"]))
            return out

        def _ep_covers(ep_obj: dict[str, Any], s: int, e: int) -> bool:
            ps = int(ep_obj.get("ParentIndexNumber") or 0)
            e1 = int(ep_obj.get("IndexNumber") or 0)
            e2 = int(ep_obj.get("IndexNumberEnd") or e1)
            return ps == s and e1 <= e <= max(e1, min(e2, e1 + 10))

        exact_ep = None
        exact_path_hit = ""
        se_only_ep = None
        path_only_ep = None
        path_only_hit = ""

        for ep in episodes:
            paths = _ep_paths(ep)
            hit = next((p for p in paths if _path_matches_expected(p, exp_path, exp_name)), "")
            se_ok = _ep_covers(ep, exp_season, exp_episode)
            if hit and se_ok:
                exact_ep = ep
                exact_path_hit = hit
                break
            if se_ok and se_only_ep is None:
                se_only_ep = ep
            if hit and path_only_ep is None:
                path_only_ep = ep
                path_only_hit = hit

        if exact_ep is not None and tmdb_matched:
            matched_count += 1
            rows.append({
                "index": int(exp.get("index") or 0),
                "source_path": str(exp.get("path") or ""),
                "target_name": exp_name,
                "season": exp_season,
                "episode": exp_episode,
                "episode_code": ep_code,
                "expected_emby_path": exp_path,
                "actual_emby_path": exact_path_hit,
                "actual_season": exp_season,
                "actual_episode": exp_episode,
                "actual_tmdb_id": actual_root_tmdb,
                "status": "matched",
                "detail": "路径、文件名、季集号与 TMDB ProviderId 均与预览一致",
            })
        elif path_only_ep is not None:
            mismatched_count += 1
            act_s = int(path_only_ep.get("ParentIndexNumber") or 0)
            act_e = int(path_only_ep.get("IndexNumber") or 0)
            rows.append({
                "index": int(exp.get("index") or 0),
                "source_path": str(exp.get("path") or ""),
                "target_name": exp_name,
                "season": exp_season,
                "episode": exp_episode,
                "episode_code": ep_code,
                "expected_emby_path": exp_path,
                "actual_emby_path": path_only_hit,
                "actual_season": act_s,
                "actual_episode": act_e,
                "actual_tmdb_id": actual_root_tmdb,
                "status": "mismatched",
                "detail": f"文件已入库但 Emby 识别季集不一致（预期 S{exp_season:02d}E{exp_episode:02d}，实际 S{act_s:02d}E{act_e:02d}）",
            })
        elif se_only_ep is not None:
            mismatched_count += 1
            se_paths = _ep_paths(se_only_ep)
            act_p = se_paths[0] if se_paths else ""
            rows.append({
                "index": int(exp.get("index") or 0),
                "source_path": str(exp.get("path") or ""),
                "target_name": exp_name,
                "season": exp_season,
                "episode": exp_episode,
                "episode_code": ep_code,
                "expected_emby_path": exp_path,
                "actual_emby_path": act_p,
                "actual_season": int(se_only_ep.get("ParentIndexNumber") or 0),
                "actual_episode": int(se_only_ep.get("IndexNumber") or 0),
                "actual_tmdb_id": actual_root_tmdb,
                "status": "mismatched",
                "detail": f"Emby 中该季集路径与预览不一致（实际: {act_p or '无'}）",
            })
        else:
            missing_count += 1
            rows.append({
                "index": int(exp.get("index") or 0),
                "source_path": str(exp.get("path") or ""),
                "target_name": exp_name,
                "season": exp_season,
                "episode": exp_episode,
                "episode_code": ep_code,
                "expected_emby_path": exp_path,
                "actual_emby_path": "",
                "actual_season": 0,
                "actual_episode": 0,
                "actual_tmdb_id": actual_root_tmdb,
                "status": "missing",
                "detail": f"Emby 中尚未找到预期条目 {ep_code}",
            })

    # Compute completeness before -> after / TMDB target
    comp_before = locked_plan.get("completeness_before") if isinstance(locked_plan.get("completeness_before"), dict) else {}
    tmdb_reg_total = int(comp_before.get("tmdb_regular_total") or (1 if media_type == "movie" else 0))
    tmdb_sp_total = int(comp_before.get("tmdb_specials_total") or 0)
    before_reg = int(comp_before.get("before_regular_count") or 0)
    before_sp = int(comp_before.get("before_specials_count") or 0)

    if media_type == "movie":
        after_reg = 1 if (root_item and tmdb_matched) else 0
        after_sp = 0
        after_by_season: dict[str, int] = {}
    else:
        obs_by_season: dict[int, set[int]] = {}
        for ep in episodes:
            ps = int(ep.get("ParentIndexNumber") or 0)
            e1 = int(ep.get("IndexNumber") or 0)
            e2 = int(ep.get("IndexNumberEnd") or e1)
            if ps >= 0 and e1 > 0:
                for e_num in range(e1, max(e1, min(e2, e1 + 10)) + 1):
                    obs_by_season.setdefault(ps, set()).add(e_num)
        after_reg = sum(len(eps) for s, eps in obs_by_season.items() if s > 0)
        after_sp = len(obs_by_season.get(0, set()))
        after_by_season = {f"S{s:02d}": len(eps) for s, eps in sorted(obs_by_season.items()) if eps}

    if media_type == "movie":
        summary_text = f"电影入库 {before_reg} → {after_reg} / 1（TMDB 元数据{'完整' if tmdb_matched else '异常'}）"
    else:
        reg_part = f"正片 {before_reg} → {after_reg}" + (f" / {tmdb_reg_total} 集" if tmdb_reg_total > 0 else " 集")
        sp_part = f"，特别篇 S00 {before_sp} → {after_sp}" + (f" / {tmdb_sp_total} 集" if tmdb_sp_total > 0 else " 集") if (tmdb_sp_total > 0 or before_sp > 0 or after_sp > 0) else ""
        summary_text = reg_part + sp_part

    completeness = {
        "media_type": media_type,
        "before_regular_count": before_reg,
        "before_specials_count": before_sp,
        "before_total_count": before_reg + before_sp,
        "after_regular_count": after_reg,
        "after_specials_count": after_sp,
        "after_total_count": after_reg + after_sp,
        "tmdb_regular_total": tmdb_reg_total,
        "tmdb_specials_total": tmdb_sp_total,
        "tmdb_total_count": tmdb_reg_total + tmdb_sp_total,
        "delta_regular": after_reg - before_reg,
        "delta_specials": after_sp - before_sp,
        "delta_total": (after_reg + after_sp) - (before_reg + before_sp),
        "after_by_season": after_by_season,
        "regular_complete": bool(after_reg >= tmdb_reg_total) if tmdb_reg_total > 0 else bool(root_item),
        "summary_text": summary_text,
    }

    gaps = [
        {
            "episode_code": r["episode_code"],
            "target_name": r["target_name"],
            "status": r["status"],
            "expected_emby_path": r["expected_emby_path"],
            "actual_emby_path": r["actual_emby_path"],
            "reason": r["detail"],
        }
        for r in rows
        if r["status"] != "matched"
    ]
    if not tmdb_matched and not gaps:
        gaps.append({
            "episode_code": "TMDB",
            "target_name": str(locked_plan.get("title") or ""),
            "status": "mismatched",
            "expected_emby_path": str(locked_plan.get("local_emby_path") or ""),
            "actual_emby_path": str((root_item or {}).get("Path") or ""),
            "reason": f"Emby 条目缺少或错绑 TMDB ID（预期 {tmdb_id}，实际 {actual_root_tmdb or '无'}）",
        })

    planned_fix = locked_plan.get("planned_emby_tmdb_fix") if isinstance(locked_plan.get("planned_emby_tmdb_fix"), dict) else {}
    fix_only_ok = (not expected_imports) and bool(planned_fix.get("needed")) and tmdb_matched and bool(root_item)
    passed = fix_only_ok or (
        bool(expected_imports)
        and tmdb_matched
        and missing_count == 0
        and mismatched_count == 0
        and matched_count == len(expected_imports)
    )
    return {
        "passed": passed,
        "status": "passed" if passed else "failed",
        "verdict_label": "验收通过（条目已补全）" if passed else "验收存在缺口",
        "checked_at": _utc_now_iso(),
        "plan_id": locked_plan.get("plan_id") or "",
        "plan_hash": locked_plan.get("plan_hash") or "",
        "expected_count": len(expected_imports),
        "matched_count": matched_count,
        "missing_count": missing_count,
        "mismatched_count": mismatched_count,
        "emby_item_id": root_id,
        "emby_tmdb_id": actual_root_tmdb,
        "tmdb_matched": tmdb_matched,
        "completeness": completeness,
        "gaps": gaps,
        "items": rows,
    }


def _apply_live_existing_prefilter(
    raw_mappings: list[dict[str, Any]],
    *,
    media_type: str,
    existing_episodes: dict[int, set[int]],
    has_emby_movie: bool,
    skip_existing: bool,
) -> tuple[list[dict[str, Any]], int]:
    """Force every already-present item to skip before the preview is frozen."""
    mappings = [dict(m) for m in (raw_mappings or [])]
    if not skip_existing:
        return mappings, 0
    applied = 0
    for row in mappings:
        if str(row.get("action") or "").lower() != "import":
            continue
        if media_type == "movie":
            if has_emby_movie:
                row["action"] = "skip"
                row["reason"] = "Emby 已存在该影片（重新预览实时预过滤）"
                row["target_folder"] = ""
                applied += 1
            continue
        season = int(row.get("season") or 0)
        episode = int(row.get("episode") or 0)
        if episode > 0 and episode in (existing_episodes.get(season) or set()):
            row["action"] = "skip"
            row["reason"] = "Emby 已存在该集（重新预览实时预过滤）"
            row["target_folder"] = ""
            applied += 1
    return mappings, applied


def _count_existing_skips(
    mappings: list[dict[str, Any]],
    *,
    media_type: str,
    existing_episodes: dict[int, set[int]],
    has_emby_movie: bool,
) -> int:
    count = 0
    for row in mappings or []:
        if str(row.get("action") or "").lower() == "import":
            continue
        if media_type == "movie":
            if has_emby_movie:
                count += 1
            continue
        season = int(row.get("season") or 0)
        episode = int(row.get("episode") or 0)
        if episode > 0 and episode in (existing_episodes.get(season) or set()):
            count += 1
    return count


def _build_snapshot_state(
    plan: dict[str, Any],
    completed_job: dict[str, Any] | None,
    verification: dict[str, Any] | None,
    verification_error: str = "",
) -> dict[str, Any]:
    """Summarize whether a frozen snapshot is completed / verified / stale / still pending."""
    expected_imports = [m for m in (plan.get("mappings") or []) if m.get("action") == "import"]
    expected_count = len(expected_imports)
    matched_count = int((verification or {}).get("matched_count") or 0)
    missing_count = int((verification or {}).get("missing_count") or 0)
    mismatched_count = int((verification or {}).get("mismatched_count") or 0)
    completeness = ((verification or {}).get("completeness") or {}) if isinstance(verification, dict) else {}

    live_ok = bool(verification)
    live_passed = bool((verification or {}).get("passed"))
    completed_id = int((completed_job or {}).get("job_id") or 0)
    prefiltered_existing = int(plan.get("prefiltered_existing") or plan.get("pre_filtered_count") or 0)

    if completed_job:
        # A completed job remains the primary evidence; live drift downgrades the snapshot.
        status = "stale" if (live_ok and not live_passed) else "completed"
    elif live_passed:
        status = "verified"
    elif live_ok and matched_count > 0 and (missing_count > 0 or mismatched_count > 0):
        status = "stale"
    elif live_ok and expected_count == 0 and prefiltered_existing > 0:
        status = "verified"
    else:
        status = "pending"

    if status == "completed":
        label = f"已完成入库并验收（任务 #{completed_id}）"
    elif status == "verified":
        label = "已确认入库（存在性已核验）"
    elif status == "stale":
        label = "快照已过期，需重新生成预览"
    else:
        label = "待执行预览快照"

    return {
        "snapshot_status": status,
        "status_label": label,
        "completed_job_id": completed_id,
        "completed_at": str((completed_job or {}).get("updated_at") or ""),
        "completed_job_status": str((completed_job or {}).get("status") or ""),
        "already_completed": bool(completed_job),
        "can_execute": status == "pending" and not completed_job,
        "needs_regenerate": status == "stale",
        "expected_count": expected_count,
        "existing_count": matched_count,
        "missing_count": missing_count,
        "mismatched_count": mismatched_count,
        "prefiltered_existing": prefiltered_existing,
        "emby_series_id": str((verification or {}).get("emby_item_id") or ""),
        "emby_tmdb_id": str((verification or {}).get("emby_tmdb_id") or ""),
        "emby_existing_total": int(completeness.get("after_total_count") or 0),
        "emby_regular_existing": int(completeness.get("after_regular_count") or 0),
        "emby_specials_existing": int(completeness.get("after_specials_count") or 0),
        "emby_expected_total": int(completeness.get("tmdb_total_count") or 0),
        "emby_regular_expected": int(completeness.get("tmdb_regular_total") or 0),
        "emby_specials_expected": int(completeness.get("tmdb_specials_total") or 0),
        "emby_by_season": completeness.get("after_by_season") or {},
        "completeness_summary": str(completeness.get("summary_text") or ""),
        "verification_passed": live_passed if live_ok else None,
        "verification_error": str(verification_error or "")[:300],
        "verified_at": _utc_now_iso() if live_ok else "",
        "verified_source": "live_emby" if live_ok else "",
    }


async def _live_verify_plan(plan: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
    """Query Emby read-only and compare it with the frozen plan; never mutate either side."""
    try:
        from .refiner_engine.services.emby import EmbyClient

        emby = EmbyClient()
        try:
            verification = await asyncio.wait_for(verify_plan_against_emby(plan, emby), 15)
            return verification, ""
        finally:
            with contextlib.suppress(Exception):
                await emby.close()
    except Exception as exc:
        LOG.warning("[REQUEST-AI] live snapshot verify failed type=%s", type(exc).__name__)
        return None, f"{type(exc).__name__}: {exc}"


async def _ensure_emby_tmdb_provider_id(
    locked_plan: dict[str, Any],
    emby: Any,
    *,
    poll_sleep_seconds: float = 2.0,
) -> dict[str, Any]:
    """Ensure the Emby item has ProviderIds.Tmdb == target tmdb_id; auto-patch & refresh if missing/wrong."""
    tmdb_id = int(locked_plan["tmdb_id"])
    media_type = str(locked_plan["media_type"])
    item_type = "Movie" if media_type == "movie" else "Series"
    local_emby_path = _normalize_path(str(locked_plan.get("local_emby_path") or ""))
    title = str(locked_plan.get("title") or "").strip()
    planned_fix = locked_plan.get("planned_emby_tmdb_fix") if isinstance(locked_plan.get("planned_emby_tmdb_fix"), dict) else {}

    # 1. Check if already bound correctly in Emby
    res_exact = await emby._get("/emby/Items", {
        "Recursive": "true",
        "IncludeItemTypes": item_type,
        "AnyProviderIdEquals": f"tmdb.{tmdb_id}",
        "Fields": "ProviderIds,Path",
        "Limit": 10,
    })
    exact_items = [
        it for it in (((res_exact or {}).get("Items") or []) if isinstance(res_exact, dict) else [])
        if isinstance(it, dict) and it.get("Id")
    ]
    if exact_items:
        eid = str(exact_items[0]["Id"])
        return {
            "checked": True,
            "fixed": False,
            "already_matched": True,
            "emby_item_id": eid,
            "tmdb_id": str(tmdb_id),
            "detail": f"Emby 条目 (ID:{eid}) 已正确绑定 TMDB={tmdb_id}",
        }

    # 2. Not found by TMDB ID -> locate candidate Emby item by planned fix ID, series_id, or SearchTerm/Path
    target_eid = str(planned_fix.get("emby_item_id") or locked_plan.get("series_id") or "").strip()
    if not target_eid and title:
        clean_q = re.sub(r"\s*(?:第\s*\d+\s*季|S\d{1,2})\s*$", "", title, flags=re.IGNORECASE).strip() or title
        res_name = await emby._get("/emby/Items", {
            "Recursive": "true",
            "IncludeItemTypes": item_type,
            "SearchTerm": clean_q[:120],
            "Fields": "ProviderIds,Path",
            "Limit": 20,
        })
        name_items = [
            it for it in (((res_name or {}).get("Items") or []) if isinstance(res_name, dict) else [])
            if isinstance(it, dict) and it.get("Id")
        ]
        # Prefer path match under local_emby_path
        chosen = None
        if local_emby_path:
            for it in name_items:
                ip = _normalize_path(str(it.get("Path") or ""))
                if ip and (ip.casefold() == local_emby_path.casefold() or ip.casefold().startswith(local_emby_path.casefold() + "/")):
                    chosen = it
                    break
        if chosen is None and name_items:
            chosen = name_items[0]
        if chosen is not None:
            target_eid = str(chosen["Id"])

    if not target_eid or not _EMBY_ID_RE.fullmatch(target_eid):
        return {
            "checked": True,
            "fixed": False,
            "already_matched": False,
            "emby_item_id": "",
            "tmdb_id": str(tmdb_id),
            "detail": f"暂未定位到需补写 TMDB={tmdb_id} 的 Emby 条目",
        }

    if not hasattr(emby, "get_item"):
        return {
            "checked": True,
            "fixed": False,
            "already_matched": False,
            "emby_item_id": target_eid,
            "tmdb_id": str(tmdb_id),
            "detail": "Emby 客户端不支持读取详情，跳过自动补写",
        }

    item = await emby.get_item(target_eid, fields="")
    if not isinstance(item, dict) or not item.get("Id"):
        return {
            "checked": True,
            "fixed": False,
            "already_matched": False,
            "emby_item_id": target_eid,
            "tmdb_id": str(tmdb_id),
            "detail": f"未在 Emby 找到条目 {target_eid}",
        }

    providers = dict(item.get("ProviderIds") or {})
    old_tmdb = str(providers.get("Tmdb") or providers.get("tmdb") or "").strip()
    if old_tmdb == str(tmdb_id):
        return {
            "checked": True,
            "fixed": False,
            "already_matched": True,
            "emby_item_id": target_eid,
            "tmdb_id": str(tmdb_id),
            "detail": f"Emby 条目 (ID:{target_eid}) 已绑定 TMDB={tmdb_id}",
        }

    providers["Tmdb"] = str(tmdb_id)
    updated_item = dict(item)
    updated_item["ProviderIds"] = providers
    post_res = await emby._post(f"/emby/Items/{quote(target_eid, safe='')}", updated_item)
    if post_res is None:
        return {
            "checked": True,
            "fixed": False,
            "already_matched": False,
            "emby_item_id": target_eid,
            "old_tmdb_id": old_tmdb,
            "tmdb_id": str(tmdb_id),
            "detail": f"自动补写 Emby 条目 {target_eid} ProviderIds.Tmdb 失败",
        }

    await emby._post(
        f"/emby/Items/{quote(target_eid, safe='')}/Refresh",
        None,
        params={
            "Recursive": "true",
            "MetadataRefreshMode": "FullRefresh",
            "ImageRefreshMode": "Default",
            "ReplaceAllMetadata": "true",
            "ReplaceAllImages": "false",
        },
    )
    if poll_sleep_seconds > 0:
        await asyncio.sleep(min(3.0, poll_sleep_seconds))

    return {
        "checked": True,
        "fixed": True,
        "already_matched": False,
        "emby_item_id": target_eid,
        "old_tmdb_id": old_tmdb,
        "tmdb_id": str(tmdb_id),
        "detail": f"已自动补写 Emby 条目 (ID:{target_eid}) TMDB: {old_tmdb or '无'} → {tmdb_id} 并触发元数据刷新",
    }


def _set_stage(stages: list[dict[str, Any]], key: str, status: str, detail: str = "") -> None:
    now_iso = _utc_now_iso()
    for row in stages:
        if row["key"] == key:
            previous = str(row.get("status") or "")
            if previous == "done" and status == "running":
                # A recovery pass must never regress a completed stage.
                if detail:
                    row["detail"] = detail[:240]
                return
            row["status"] = status
            if detail:
                row["detail"] = detail[:240]
            if status == "running" and not row.get("started_at"):
                row["started_at"] = now_iso
            elif status in ("done", "failed"):
                if not row.get("started_at"):
                    row["started_at"] = now_iso
                if previous == "done" and status == "done" and row.get("finished_at"):
                    # Keep the original completion time and elapsed_ms.
                    return
                row["finished_at"] = now_iso
                try:
                    t0 = datetime.fromisoformat(str(row["started_at"]).replace("Z", "+00:00"))
                    t1 = datetime.fromisoformat(now_iso.replace("Z", "+00:00"))
                    row["elapsed_ms"] = max(0, int((t1 - t0).total_seconds() * 1000))
                except Exception:
                    pass
            break


async def _run_locked_transfer_job(
    store: RequestAiStore,
    job_id: int,
    locked_plan: dict[str, Any],
    *,
    cloud115_factory: Any = None,
    emby_factory: Any = None,
    cms_config_fn: Any = None,
    cms_sync_fn: Any = None,
    poll_attempts: int = 18,
    poll_sleep_seconds: float = 5.0,
    extra_rescan_polls: int = 3,
) -> None:
    """Execute one-click completion strictly from frozen locked_plan (NEVER calls LLM)."""
    from . import gaps_ai_import
    from .gaps_quick_import import Cloud115DirectoryError, _ensure_cloud_child_folder
    from .hdhive_transfer_folders import resolve_hdhive_category_folder

    if cloud115_factory is None:
        from .refiner_engine.services.cloud115 import Cloud115Client
        cloud115_factory = Cloud115Client
    if emby_factory is None:
        from .refiner_engine.services.emby import EmbyClient
        emby_factory = EmbyClient
    if cms_config_fn is None:
        cms_config_fn = gaps_ai_import._cms_get_full_sync_config
    if cms_sync_fn is None:
        cms_sync_fn = gaps_ai_import._cms_trigger_incremental_sync

    job = store.get_job(job_id)
    stages = (job or {}).get("stages") or store.default_transfer_stages()
    # Backfill emby_tmdb_fix stage if job was created with an older stage template
    if not any(s.get("key") == "emby_tmdb_fix" for s in stages):
        stages = store.default_transfer_stages()
    checkpoint = store.job_checkpoint(job_id)
    client = None
    try:
        # Enforce locked plan invariants — NEVER invoke LLM here
        to_import = [m for m in (locked_plan.get("mappings") or []) if m.get("action") == "import"]
        planned_fix = locked_plan.get("planned_emby_tmdb_fix") if isinstance(locked_plan.get("planned_emby_tmdb_fix"), dict) else {}
        fix_only_mode = (not to_import) and bool(planned_fix.get("needed"))
        if not to_import and not fix_only_mode:
            raise ValueError("预览快照中没有待入库的文件或待修正项")

        _set_stage(
            stages,
            "locked_plan",
            "done",
            f"已锁定快照 {locked_plan['plan_id']}（{len(to_import)} 项待入库"
            + (" + 自动修正 Emby TMDB" if planned_fix.get("needed") else "")
            + "）",
        )

        moved_count = 0
        expected_by_season: dict[int, set[int]] = {}

        if fix_only_mode:
            _set_stage(stages, "transfer", "done", "无需转存新文件（仅执行 Emby TMDB 修正与验收）")
            _set_stage(stages, "organize", "done", "无需归档重命名")
            _set_stage(stages, "cms_sync", "done", "无需触发 CMS 同步")
            store.update_job(job_id, status="processing", stage="emby_refresh", message="正在修正 Emby TMDB ID 并刷新验收…", stages=stages)
        else:
            store.update_job(job_id, status="processing", stage="transfer", message="正在按锁定快照转存至 115 隔离临时目录…", stages=stages)

            if not checkpoint.get("media_root_cid"):
                cms_cfg = await cms_config_fn()
                checkpoint["media_root_cid"] = str(cms_cfg["MEDIA_115_CID"])
                checkpoint["plan"] = locked_plan
                store.job_checkpoint(job_id, checkpoint)

            # Stage 2: Transfer to isolated staging folder
            _set_stage(stages, "transfer", "running", "正在转存 115 分享至隔离临时目录")
            store.update_job(job_id, stage="transfer", stages=stages)
            client = cloud115_factory()
            if not checkpoint.get("stage_cid"):
                if not checkpoint.get("staging_root_cid"):
                    folder_info = await resolve_hdhive_category_folder(locked_plan["media_type"])
                    staging_root = str((folder_info or {}).get("folder_id") or "").strip()
                    if not staging_root:
                        raise ValueError("未解析到 115 转存根目录")
                    checkpoint["staging_root_cid"] = staging_root
                    store.job_checkpoint(job_id, checkpoint)
                stage_dir_name = f"_req_ai_{job_id}_{locked_plan['plan_hash'][:12]}"
                checkpoint["stage_cid"] = await _ensure_cloud_child_folder(
                    client, checkpoint["staging_root_cid"], stage_dir_name
                )
                store.job_checkpoint(job_id, checkpoint)

            priv = store.get_job_private(job_id)
            if not (priv and priv.get("transfer_started")):
                if not store.reserve_job_transfer(job_id):
                    raise gaps_ai_import.ImportConflict("任务已被其他执行器接管，未重复转存")
                tr_resp = await asyncio.wait_for(
                    client.transfer_from_share(
                        locked_plan["share_code"],
                        locked_plan.get("receive_code") or "",
                        folder_id=checkpoint["stage_cid"],
                    ),
                    75,
                )
                if not isinstance(tr_resp, dict) or not tr_resp.get("state"):
                    raise gaps_ai_import.RecoveryPending("115 转存结果待核验，后台将继续检查目录；不会重复转存")

            _set_stage(stages, "transfer", "done", "115 转存已提交，开始按预览快照归档")
            store.update_job(job_id, stage="organize", message="115 转存完成，正在严格按预览重命名并归档（支持 Season 0 特别篇）…", stages=stages)

            # Stage 3: Organize strictly following locked_plan (supports Season 1..N + Season 0)
            _set_stage(stages, "organize", "running", f"目标目录: {locked_plan['target_115_path']}")
            store.update_job(job_id, stage="organize", stages=stages)

            class _CheckpointAdapter:
                def checkpoint(self_inner, jid_inner, val=None):
                    return store.job_checkpoint(jid_inner, val)

            moved_count, expected_by_season = await gaps_ai_import._organize_ai_files(
                _CheckpointAdapter(), job_id, locked_plan, checkpoint, client
            )
            season_desc = ", ".join(f"S{s:02d}({len(eps)}集)" for s, eps in sorted(expected_by_season.items()))
            _set_stage(
                stages,
                "organize",
                "done",
                f"已归档 {moved_count} 个视频" + (f" [{season_desc}]" if season_desc else "") + f" 至 {locked_plan['target_115_path']}",
            )
            store.update_job(job_id, stage="cms_sync", message="115 归档完成，正在触发 CMS 增量同步…", stages=stages)

            # Stage 4: CMS incremental sync
            _set_stage(stages, "cms_sync", "running", "正在触发 CMS 增量同步 (/api/sync/lift)")
            store.update_job(job_id, stage="cms_sync", stages=stages)
            cms_resp = await cms_sync_fn()
            cms_msg = str((cms_resp or {}).get("msg") or (cms_resp or {}).get("message") or f"code={(cms_resp or {}).get('code')}")
            if poll_sleep_seconds > 0:
                await asyncio.sleep(min(4.0, poll_sleep_seconds))
            _set_stage(stages, "cms_sync", "done", f"CMS 增量同步已触发 ({cms_msg[:80]})")
            store.update_job(job_id, stage="emby_refresh", message="CMS 同步完成，正在触发 Emby 刷新并轮询等待入库…", stages=stages)

        # Stage 5: Emby refresh + polling retry until scanned
        _set_stage(stages, "emby_refresh", "running", "正在通知 Emby 扫描目标目录并轮询等待入库")
        store.update_job(job_id, stage="emby_refresh", stages=stages)
        emby = emby_factory()
        auto_fix_enabled = locked_plan.get("auto_fix_emby_tmdb", True) is not False
        emby_tmdb_fix_result: dict[str, Any] = {"checked": False, "fixed": False}
        auto_rescan_triggered = False
        try:
            local_emby_path = str(locked_plan.get("local_emby_path") or "").strip()
            series_id = str(locked_plan.get("series_id") or planned_fix.get("emby_item_id") or "").strip()

            async def _trigger_scan(target_series_id: str = ""):
                sid = target_series_id or series_id
                updates = []
                if local_emby_path:
                    updates.append({"Path": local_emby_path, "UpdateType": "Changed"})
                    for s in sorted(expected_by_season):
                        updates.append({"Path": f"{local_emby_path.rstrip('/')}/Season {s}", "UpdateType": "Created"})
                    await emby._post("/Library/Media/Updated", {"Updates": updates, "FolderPath": local_emby_path})
                if sid:
                    await emby._post(
                        f"/Items/{sid}/Refresh",
                        None,
                        params={
                            "Recursive": "true",
                            "MetadataRefreshMode": "Default",
                            "ImageRefreshMode": "Default",
                            "ReplaceAllMetadata": "false",
                            "ReplaceAllImages": "false",
                        },
                    )
                else:
                    await emby.scan_library()

            await _trigger_scan()

            attempts = max(1, int(poll_attempts))
            verification: dict[str, Any] = {}
            tmdb_fix_attempted = False

            for attempt in range(attempts):
                verification = await verify_plan_against_emby(locked_plan, emby)
                if verification.get("passed"):
                    break

                # Stage 6 inline check: if Emby item lacks or misbinds ProviderIds.Tmdb, auto-patch & refresh immediately
                if auto_fix_enabled and not verification.get("tmdb_matched") and not tmdb_fix_attempted:
                    _set_stage(stages, "emby_tmdb_fix", "running", "检测到 Emby 条目缺少或错绑 TMDB ID，正在自动补写并刷新…")
                    store.update_job(job_id, stage="emby_tmdb_fix", message="正在自动补写 Emby ProviderIds.Tmdb 并触发元数据刷新…", stages=stages)
                    emby_tmdb_fix_result = await _ensure_emby_tmdb_provider_id(
                        locked_plan, emby, poll_sleep_seconds=poll_sleep_seconds
                    )
                    if emby_tmdb_fix_result.get("fixed"):
                        tmdb_fix_attempted = True
                        series_id = emby_tmdb_fix_result.get("emby_item_id") or series_id
                        _set_stage(stages, "emby_tmdb_fix", "done", emby_tmdb_fix_result.get("detail") or "已自动补写 TMDB ID")
                        # Re-check immediately after TMDB fix
                        verification = await verify_plan_against_emby(locked_plan, emby)
                        if verification.get("passed"):
                            break

                if attempt == 5 and attempts > 6 and not fix_only_mode:
                    with contextlib.suppress(Exception):
                        await cms_sync_fn()
                    if poll_sleep_seconds > 0:
                        await asyncio.sleep(min(3.0, poll_sleep_seconds))
                    with contextlib.suppress(Exception):
                        await _trigger_scan(series_id)
                if attempt + 1 < attempts and poll_sleep_seconds > 0:
                    await asyncio.sleep(poll_sleep_seconds)

            _set_stage(
                stages,
                "emby_refresh",
                "done",
                f"已完成 Emby 刷新轮询（共检测 {min(attempt + 1, attempts)} 轮）",
            )

            # Finalize Stage 6 (emby_tmdb_fix) if not already marked done
            if not emby_tmdb_fix_result.get("checked"):
                if auto_fix_enabled and not verification.get("tmdb_matched"):
                    _set_stage(stages, "emby_tmdb_fix", "running", "正在核验并补写 Emby ProviderIds.Tmdb")
                    store.update_job(job_id, stage="emby_tmdb_fix", stages=stages)
                    emby_tmdb_fix_result = await _ensure_emby_tmdb_provider_id(
                        locked_plan, emby, poll_sleep_seconds=poll_sleep_seconds
                    )
                    if emby_tmdb_fix_result.get("fixed"):
                        series_id = emby_tmdb_fix_result.get("emby_item_id") or series_id
                        verification = await verify_plan_against_emby(locked_plan, emby)
                else:
                    emby_tmdb_fix_result = {
                        "checked": True,
                        "fixed": False,
                        "already_matched": bool(verification.get("tmdb_matched")),
                        "emby_item_id": verification.get("emby_item_id", ""),
                        "tmdb_id": str(locked_plan["tmdb_id"]),
                        "detail": (
                            f"Emby ProviderIds.Tmdb={locked_plan['tmdb_id']} 核验一致"
                            if verification.get("tmdb_matched")
                            else "已关闭自动补写 TMDB ID"
                        ),
                    }
            _set_stage(
                stages,
                "emby_tmdb_fix",
                "done" if (emby_tmdb_fix_result.get("already_matched") or emby_tmdb_fix_result.get("fixed") or not auto_fix_enabled) else "failed",
                emby_tmdb_fix_result.get("detail") or "Emby TMDB ID 核验完成",
            )

            # Stage 7: Final completeness verification + 1 auto-rescan retry if any item still missed
            _set_stage(stages, "verify_preview", "running", "正在执行条目完整度最终验收（入库前 → 入库后 / TMDB 目标）")
            store.update_job(job_id, stage="verify_preview", message="正在执行条目完整度最终验收…", stages=stages)

            if not verification.get("passed"):
                auto_rescan_triggered = True
                _set_stage(stages, "verify_preview", "running", "检测到仍有漏刷/未就绪条目，正在自动补刷一次并复核…")
                store.update_job(job_id, stage="verify_preview", message="检测到漏刷条目，正在自动补刷一次 Emby 并复核…", stages=stages)
                if not fix_only_mode:
                    with contextlib.suppress(Exception):
                        await cms_sync_fn()
                with contextlib.suppress(Exception):
                    await _trigger_scan(series_id)
                for r_idx in range(max(1, int(extra_rescan_polls))):
                    if poll_sleep_seconds > 0:
                        await asyncio.sleep(min(4.0, poll_sleep_seconds))
                    verification = await verify_plan_against_emby(locked_plan, emby)
                    if verification.get("passed"):
                        break
                    if auto_fix_enabled and not verification.get("tmdb_matched") and not tmdb_fix_attempted:
                        emby_tmdb_fix_result = await _ensure_emby_tmdb_provider_id(
                            locked_plan, emby, poll_sleep_seconds=poll_sleep_seconds
                        )
                        if emby_tmdb_fix_result.get("fixed"):
                            tmdb_fix_attempted = True
                            verification = await verify_plan_against_emby(locked_plan, emby)
                            if verification.get("passed"):
                                break
        finally:
            with contextlib.suppress(Exception):
                await emby.close()

        verification["auto_rescan_triggered"] = auto_rescan_triggered
        completeness = verification.get("completeness") or {}
        comp_summary = str(completeness.get("summary_text") or "")

        result_payload = {
            "plan_id": locked_plan["plan_id"],
            "plan_hash": locked_plan["plan_hash"],
            "moved_count": moved_count,
            "target_115_path": locked_plan["target_115_path"],
            "local_emby_path": locked_plan["local_emby_path"],
            "emby_tmdb_fix": emby_tmdb_fix_result,
            "completeness": completeness,
            "verification": verification,
        }

        if verification.get("passed"):
            detail_txt = (
                f"验收通过（条目已补全）：{verification['matched_count']}/{verification['expected_count']} 项落地一致"
                + (f"；{comp_summary}" if comp_summary else "")
            )
            _set_stage(stages, "verify_preview", "done", detail_txt)
            store.update_job(
                job_id,
                status="completed",
                stage="verify_preview",
                message=detail_txt,
                stages=stages,
                result=result_payload,
            )
            if locked_plan.get("record_ticket_event", True) is not False and locked_plan.get("ticket_type") == "request":
                priv_now = store.get_job_private(job_id) or {}
                _record_request_event_safe(
                    int(locked_plan["tmdb_id"]),
                    int(locked_plan.get("season") or 0),
                    "ai_transfer_verified",
                    actor_id=str(priv_now.get("actor_id") or ""),
                    actor_name=str(priv_now.get("actor_name") or ""),
                    message=detail_txt,
                    details={
                        "job_id": job_id,
                        "plan_id": locked_plan["plan_id"],
                        "matched": verification["matched_count"],
                        "expected": verification["expected_count"],
                        "emby_tmdb_fixed": bool(emby_tmdb_fix_result.get("fixed")),
                        "completeness": completeness,
                    },
                )
        else:
            gap_preview = "；".join(
                f"{g['episode_code']}:{g['reason']}" for g in (verification.get("gaps") or [])[:3]
            )
            err_detail = (
                f"验收未通过（已补刷复核）：预期 {verification.get('expected_count', 0)} 项，"
                f"一致 {verification.get('matched_count', 0)} 项，"
                f"缺失 {verification.get('missing_count', 0)} 项，"
                f"不一致 {verification.get('mismatched_count', 0)} 项"
                + (f"；{comp_summary}" if comp_summary else "")
                + (f"；缺口：{gap_preview}" if gap_preview else "")
            )
            _set_stage(stages, "verify_preview", "failed", err_detail[:240])
            result_payload["error"] = err_detail[:300]
            store.update_job(
                job_id,
                status="failed",
                stage="verify_preview",
                message=err_detail[:300],
                stages=stages,
                result=result_payload,
            )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        priv = store.get_job_private(job_id) or {}
        sent = bool(priv.get("transfer_started"))
        is_conflict = isinstance(exc, gaps_ai_import.ImportConflict)
        is_directory_error = isinstance(exc, Cloud115DirectoryError)
        is_pending = isinstance(exc, gaps_ai_import.RecoveryPending) or (
            is_directory_error and bool(getattr(exc, "retryable", True))
        )
        pending = sent and not is_conflict and is_pending
        err_msg = str(exc) if isinstance(exc, (
            gaps_ai_import.RecoveryPending,
            gaps_ai_import.ImportConflict,
            Cloud115DirectoryError,
            ValueError,
        )) else (
            f"执行异常 ({type(exc).__name__})，请检查任务详情；不会重复转存" if sent else f"入库任务失败: {type(exc).__name__}"
        )
        error_details = dict(getattr(exc, "details", {}) or {})
        error_details.setdefault("exception", type(exc).__name__)
        error_details.setdefault("phase", str((store.get_job(job_id) or {}).get("stage") or ""))
        error_details.setdefault("attempts", int(priv.get("attempts") or 0) + 1)
        error_details.setdefault("at", _utc_now_iso())
        error_details.setdefault("transfer_started", sent)
        for row in stages:
            if row["status"] == "running":
                row["status"] = "running" if pending else "failed"
                row["detail"] = err_msg[:240]
                if not pending:
                    _set_stage(stages, row["key"], "failed", err_msg[:240])
                break
        existing_res = {}
        with contextlib.suppress(Exception):
            parsed = json.loads(priv.get("result_json") or "{}")
            if isinstance(parsed, dict):
                existing_res = parsed
        if not pending:
            existing_res["error"] = err_msg[:2000]
            existing_res["error_details"] = error_details
        else:
            existing_res["last_error"] = err_msg[:2000]
            existing_res["last_error_details"] = error_details
        store.update_job(
            job_id,
            status="recovering" if pending else "failed",
            message=err_msg[:500],
            stages=stages,
            result=existing_res,
        )
        LOG.warning(
            "[REQUEST-AI] transfer job=%s pending=%s err=%s code=%s http=%s cid=%s",
            job_id,
            pending,
            type(exc).__name__,
            error_details.get("code") or "",
            error_details.get("http_status") or "",
            error_details.get("folder_id") or "",
        )
    finally:
        if client is not None:
            with contextlib.suppress(Exception):
                await client.close()


class RequestAiWorker:
    def __init__(self, store: RequestAiStore):
        self.store = store

    async def once(self) -> bool:
        fd = os.open(self.store.path + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
            row = self.store.pick_next_job()
            if not row:
                return False
            jid = int(row["id"])
            if int(row["attempts"] or 0) >= MAX_TRANSFER_ATTEMPTS:
                self.store.fail_job_attempts_exhausted(jid)
                LOG.warning("[REQUEST-AI] worker job=%s stopped at retry limit", jid)
                return True
            try:
                locked_plan = json.loads(row["request_json"])
                await asyncio.wait_for(_run_locked_transfer_job(self.store, jid, locked_plan), 600)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                priv = self.store.get_job_private(jid) or {}
                sent = bool(priv.get("transfer_started"))
                self.store.update_job(
                    jid,
                    status="recovering" if sent else "failed",
                    message="任务执行中断，后台将按锁定快照核验；不会重复转存" if sent else "任务执行中断，尚未发送转存",
                )
                LOG.warning("[REQUEST-AI] worker job=%s err=%s", jid, type(exc).__name__)
            finally:
                self.store.defer_job(jid)
            return True
        finally:
            os.close(fd)


# ---------------------------------------------------------------------------
# TMDB & Emby Fix Logic
# ---------------------------------------------------------------------------

async def apply_tmdb_emby_fix(
    payload: AiFixApplyPayload,
    actor: dict[str, str],
    *,
    conn_factory: Any = None,
    emby_client_factory: Any = None,
) -> dict[str, Any]:
    new_media_type = payload.new_media_type
    new_tmdb_id = int(payload.new_tmdb_id)
    new_season = 0 if new_media_type == "movie" else int(payload.new_season or 0)
    emby_item_id = str(payload.emby_item_id or "").strip()
    if emby_item_id and not _EMBY_ID_RE.fullmatch(emby_item_id):
        raise ValueError("无效的 Emby ItemId")

    ticket_result: dict[str, Any] = {"updated": False}
    emby_result: dict[str, Any] = {"updated": False, "refreshed": False}

    # 1. Update ticket in media_requests when applicable
    if payload.update_ticket and payload.ticket_type == "request" and int(payload.tmdb_id or 0) > 0:
        conn = (conn_factory or _open_system_db)()
        try:
            old_row = conn.execute(
                "SELECT tmdb_id, season, media_type, title FROM media_requests WHERE tmdb_id = ? AND season = ? LIMIT 1",
                (int(payload.tmdb_id), int(payload.season or 0)),
            ).fetchone()
            if not old_row:
                raise HTTPException(404, "未找到对应的求片工单")
            before = dict(old_row)
            final_title = str(payload.new_title or "").strip() or str(before.get("title") or "")
            pk_changed = (int(before["tmdb_id"]) != new_tmdb_id) or (int(before["season"]) != new_season)
            if pk_changed:
                conflict = conn.execute(
                    "SELECT 1 FROM media_requests WHERE tmdb_id = ? AND season = ? LIMIT 1",
                    (new_tmdb_id, new_season),
                ).fetchone()
                if conflict:
                    raise HTTPException(409, f"目标工单 TMDB={new_tmdb_id} S{new_season} 已存在，无法直接覆盖")
            conn.execute(
                """UPDATE media_requests
                   SET tmdb_id = ?, season = ?, media_type = ?, title = ?, updated_at = datetime('now')
                   WHERE tmdb_id = ? AND season = ?""",
                (new_tmdb_id, new_season, new_media_type, final_title, int(before["tmdb_id"]), int(before["season"])),
            )
            if pk_changed:
                with contextlib.suppress(Exception):
                    conn.execute(
                        """UPDATE hdhive_request_links
                           SET tmdb_id = ?, season = ?, media_type = ?, updated_at = datetime('now', 'localtime')
                           WHERE tmdb_id = ? AND season = ?""",
                        (new_tmdb_id, new_season, new_media_type, int(before["tmdb_id"]), int(before["season"])),
                    )
            conn.commit()
            after = {"tmdb_id": new_tmdb_id, "season": new_season, "media_type": new_media_type, "title": final_title}
            ticket_result = {"updated": True, "before": before, "after": after}
            _record_request_event_safe(
                new_tmdb_id,
                new_season,
                "ai_fix_applied",
                actor_id=actor.get("id", ""),
                actor_name=actor.get("name", ""),
                message=f"AI 助手修正工单 TMDB: {before['tmdb_id']} -> {new_tmdb_id}" + (f"（{payload.reason}）" if payload.reason else ""),
                details={"before": before, "after": after, "emby_item_id": emby_item_id, "reason": payload.reason},
            )
        finally:
            with contextlib.suppress(Exception):
                conn.close()

    # 2. Update Emby item ProviderIds.Tmdb and trigger metadata refresh
    if (payload.update_emby and emby_item_id) or payload.refresh_emby:
        if emby_client_factory is None:
            from .refiner_engine.services.emby import EmbyClient
            emby_client_factory = EmbyClient
        emby = emby_client_factory()
        try:
            target_eid = emby_item_id
            if payload.update_emby and target_eid:
                item = await emby.get_item(target_eid, fields="")
                if not isinstance(item, dict) or not item.get("Id"):
                    raise ValueError(f"Emby 中未找到条目 {target_eid}")
                providers = dict(item.get("ProviderIds") or {})
                old_tmdb = str(providers.get("Tmdb") or providers.get("tmdb") or "")
                providers["Tmdb"] = str(new_tmdb_id)
                updated_item = dict(item)
                updated_item["ProviderIds"] = providers
                post_res = await emby._post(f"/emby/Items/{quote(target_eid, safe='')}", updated_item)
                if post_res is None:
                    raise RuntimeError("更新 Emby ProviderIds.Tmdb 失败")
                emby_result["updated"] = True
                emby_result["emby_item_id"] = target_eid
                emby_result["old_tmdb_id"] = old_tmdb
                emby_result["new_tmdb_id"] = str(new_tmdb_id)

            if payload.refresh_emby:
                if not target_eid:
                    item_type = "Movie" if new_media_type == "movie" else "Series"
                    found = await emby.get_item_by_tmdb(str(new_tmdb_id), item_type)
                    target_eid = str((found or {}).get("Id") or "").strip()
                if target_eid:
                    ref_res = await emby._post(
                        f"/emby/Items/{quote(target_eid, safe='')}/Refresh",
                        None,
                        params={
                            "Recursive": "true",
                            "MetadataRefreshMode": "FullRefresh" if emby_result.get("updated") else "Default",
                            "ImageRefreshMode": "Default",
                            "ReplaceAllMetadata": "true" if emby_result.get("updated") else "false",
                            "ReplaceAllImages": "false",
                        },
                    )
                    emby_result["refreshed"] = ref_res is not None
                    emby_result["emby_item_id"] = target_eid
        finally:
            with contextlib.suppress(Exception):
                await emby.close()

    return {
        "ticket": ticket_result,
        "emby": emby_result,
        "applied_at": _utc_now_iso(),
    }


# ---------------------------------------------------------------------------
# Delete Approval Helpers & Safe Target Execution (Admin-Only)
# ---------------------------------------------------------------------------

def _validate_and_normalize_delete_targets(targets: list[DeleteTargetItem]) -> list[dict[str, Any]]:
    normalized: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, t in enumerate(targets, start=1):
        tid = str(t.target_id or "").strip() or f"t{idx}"
        if tid in seen_ids:
            tid = f"t{idx}_{uuid4().hex[:6]}"
        seen_ids.add(tid)
        if t.kind == "emby":
            eid = str(t.emby_item_id or "").strip()
            if not _EMBY_ID_RE.fullmatch(eid):
                raise ValueError(f"第 {idx} 项 Emby 删除目标缺少有效的 emby_item_id")
        elif t.kind == "cloud115":
            fid = str(t.cloud115_fid or "").strip()
            cpath = _normalize_path(t.cloud115_path)
            if not fid and not cpath:
                raise ValueError(f"第 {idx} 项 115 删除目标缺少 cloud115_fid 或 cloud115_path")
            if cpath:
                parts = [p for p in cpath.strip("/").split("/") if p]
                # Refuse deleting top-level /115 or /115/115影视 or category root (must have >= 4 segments e.g. /115/115影视/剧集/作品)
                if not cpath.startswith("/115/") or len(parts) < 4 or ".." in parts:
                    raise ValueError(f"115 删除路径不安全（禁止删除根目录或分类目录）: {cpath}")
        row = t.model_dump()
        row["target_id"] = tid
        row["cloud115_path"] = _normalize_path(row.get("cloud115_path") or "")
        normalized.append(row)
    return normalized


def select_delete_targets(
    targets: list[dict[str, Any]],
    *,
    delete_emby: bool | None = None,
    delete_115: bool | None = None,
    target_ids: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Select exact targets explicitly checked by the main administrator."""
    if target_ids is not None:
        id_set = {str(x).strip() for x in target_ids if str(x).strip()}
        selected = [t for t in targets if str(t.get("target_id")) in id_set]
        if delete_emby is False:
            selected = [t for t in selected if t.get("kind") != "emby"]
        if delete_115 is False:
            selected = [t for t in selected if t.get("kind") != "cloud115"]
        return selected

    selected = []
    for t in targets:
        if t.get("kind") == "emby" and delete_emby is True:
            selected.append(t)
        elif t.get("kind") == "cloud115" and delete_115 is True:
            selected.append(t)
    return selected


async def _resolve_cloud115_fid_by_path(client: Any, cloud115_path: str, cms_cfg: dict[str, Any]) -> tuple[str, str]:
    """Walk 115 path under MEDIA_115_CID to resolve (fid, parent_cid)."""
    from .gaps_quick_import import _list_cloud_children, _is_cloud_folder, _cloud_item_name, _cloud_item_id

    cloud_root = str(cms_cfg.get("MEDIA_115_CID_PATH") or "/115/115影视").rstrip("/")
    media_root_cid = str(cms_cfg.get("MEDIA_115_CID") or "").strip()
    norm = _normalize_path(cloud115_path).rstrip("/")
    if not media_root_cid or not norm.startswith(cloud_root + "/"):
        raise ValueError(f"115 路径不在受控影视库目录下: {cloud115_path}")
    segments = [s for s in norm[len(cloud_root):].strip("/").split("/") if s]
    if len(segments) < 2:
        raise ValueError(f"拒绝删除分类根目录: {cloud115_path}")

    current_cid = media_root_cid
    for idx, seg in enumerate(segments):
        children = await _list_cloud_children(client, current_cid)
        match = next((it for it in children if _cloud_item_name(it) == seg), None)
        if match is None:
            raise ValueError(f"115 中未找到路径段: {seg}")
        is_last = idx == len(segments) - 1
        if is_last:
            is_dir = _is_cloud_folder(match)
            item_id = _cloud_item_id(match, folder=is_dir)
            if not item_id:
                raise ValueError(f"未能读取 115 条目 ID: {seg}")
            return item_id, current_cid
        if not _is_cloud_folder(match):
            raise ValueError(f"路径中间段不是目录: {seg}")
        next_cid = _cloud_item_id(match, folder=True)
        if not next_cid:
            raise ValueError(f"未能读取 115 目录 CID: {seg}")
        current_cid = next_cid
    raise ValueError("未能解析 115 目标")


async def _delete_cloud115_file(client: Any, fid: str, parent_cid: str = "") -> tuple[bool, str]:
    """Move a 115 file/folder to 115 recycle bin via webapi.115.com/rb/delete."""
    data = {"fid[0]": str(fid)}
    if parent_cid:
        data["pid"] = str(parent_cid)
    resp = await client._post("https://webapi.115.com/rb/delete", data)
    if isinstance(resp, dict) and resp.get("state") in (True, 1, "1", "true"):
        return True, "已移入 115 回收站"
    err = str((resp or {}).get("error") or (resp or {}).get("error_msg") or "115 删除接口返回失败")
    return False, err[:200]


async def execute_delete_targets(
    selected: list[dict[str, Any]],
    *,
    dry_run: bool = False,
    emby_client_factory: Any = None,
    cloud115_factory: Any = None,
    cms_config_fn: Any = None,
    cms_sync_fn: Any = None,
) -> dict[str, Any]:
    from . import gaps_ai_import

    if emby_client_factory is None:
        from .refiner_engine.services.emby import EmbyClient
        emby_client_factory = EmbyClient
    if cloud115_factory is None:
        from .refiner_engine.services.cloud115 import Cloud115Client
        cloud115_factory = Cloud115Client
    if cms_config_fn is None:
        cms_config_fn = gaps_ai_import._cms_get_full_sync_config
    if cms_sync_fn is None:
        cms_sync_fn = gaps_ai_import._cms_trigger_incremental_sync

    results: list[dict[str, Any]] = []
    emby_client = None
    c115_client = None
    cms_cfg = None
    deleted_any_115 = False

    try:
        for target in selected:
            tid = target["target_id"]
            kind = target["kind"]
            if dry_run:
                results.append({
                    "target_id": tid,
                    "kind": kind,
                    "label": target["label"],
                    "ok": True,
                    "dry_run": True,
                    "message": "干跑验证通过（未执行真实删除）",
                })
                continue

            if kind == "emby":
                eid = str(target.get("emby_item_id") or "").strip()
                try:
                    if emby_client is None:
                        emby_client = emby_client_factory()
                    ok = await emby_client.delete_item(eid)
                    results.append({
                        "target_id": tid,
                        "kind": "emby",
                        "emby_item_id": eid,
                        "label": target["label"],
                        "ok": bool(ok),
                        "message": "已删除 Emby 条目" if ok else "Emby 删除条目失败",
                    })
                except Exception as exc:
                    results.append({
                        "target_id": tid,
                        "kind": "emby",
                        "emby_item_id": eid,
                        "label": target["label"],
                        "ok": False,
                        "message": f"Emby 删除异常: {type(exc).__name__}",
                    })
            elif kind == "cloud115":
                try:
                    if c115_client is None:
                        c115_client = cloud115_factory()
                    fid = str(target.get("cloud115_fid") or "").strip()
                    pid = str(target.get("cloud115_cid") or "").strip()
                    if not fid:
                        if cms_cfg is None:
                            cms_cfg = await cms_config_fn()
                        fid, pid = await _resolve_cloud115_fid_by_path(c115_client, target["cloud115_path"], cms_cfg)
                    ok, msg = await _delete_cloud115_file(c115_client, fid, pid)
                    if ok:
                        deleted_any_115 = True
                    results.append({
                        "target_id": tid,
                        "kind": "cloud115",
                        "cloud115_fid": fid,
                        "cloud115_path": target.get("cloud115_path", ""),
                        "label": target["label"],
                        "ok": bool(ok),
                        "message": msg,
                    })
                except Exception as exc:
                    results.append({
                        "target_id": tid,
                        "kind": "cloud115",
                        "cloud115_path": target.get("cloud115_path", ""),
                        "label": target["label"],
                        "ok": False,
                        "message": f"115 删除失败: {exc}",
                    })

        cms_synced = False
        if deleted_any_115 and not dry_run:
            with contextlib.suppress(Exception):
                await cms_sync_fn()
                cms_synced = True

        ok_count = sum(1 for r in results if r["ok"])
        fail_count = len(results) - ok_count
        return {
            "dry_run": bool(dry_run),
            "total": len(results),
            "succeeded": ok_count,
            "failed": fail_count,
            "cms_synced": cms_synced,
            "items": results,
        }
    finally:
        if emby_client is not None:
            with contextlib.suppress(Exception):
                await emby_client.close()
        if c115_client is not None:
            with contextlib.suppress(Exception):
                await c115_client.close()


# ---------------------------------------------------------------------------
# Auth & Route Registration
# ---------------------------------------------------------------------------

def require_request_ai_access(request: Request):
    """Allow main admins or active local sub_admins granted requests_approve."""
    from .subaccount_read_permissions import _require_permission
    return _require_permission(request, "requests_approve", "edit")


def _enable_subadmin_feedback_read(app: Any) -> int:
    """Allow sub_admins with requests_admin permission to read GET /api/manage/feedback."""
    from app.core.deps import require_admin
    from .subaccount_read_permissions import require_requests_read

    replaced = 0
    for route in getattr(app, "routes", ()) or ():
        methods = {str(m).upper() for m in (getattr(route, "methods", None) or ())}
        if getattr(route, "path", None) == "/api/manage/feedback" and methods == {"GET"}:
            dependant = getattr(route, "dependant", None)
            if dependant is None:
                continue
            for dep in dependant.dependencies:
                if dep.call is require_admin:
                    dep.call = require_requests_read
                    replaced += 1
    return replaced


def install(
    app: Any,
    *,
    ai_auth: Any = None,
    admin_auth: Any = None,
    store: RequestAiStore | None = None,
    enable_worker: bool = True,
) -> None:
    if getattr(app.state, "request_ai_assistant_installed", False):
        return

    if ai_auth is None:
        ai_auth = require_request_ai_access
    if admin_auth is None:
        from app.core.deps import require_admin
        admin_auth = require_admin

    store = store or RequestAiStore()
    store.initialize()
    worker = RequestAiWorker(store)
    worker_task = None

    async def _worker_loop():
        while True:
            try:
                await worker.once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("[REQUEST-AI] queue loop error=%s", type(exc).__name__)
            await asyncio.sleep(2)

    def _start_worker():
        nonlocal worker_task
        if not enable_worker:
            return
        if worker_task is None or worker_task.done():
            worker_task = asyncio.create_task(_worker_loop(), name="request-ai-assistant-worker")

    async def _stop_worker():
        if worker_task:
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker_task

    # --- Router 1: Unified AI LLM Settings (STRICTLY require_admin) ---
    llm_router = APIRouter(prefix="/api/settings/ai-llm", dependencies=[Depends(admin_auth)])

    @llm_router.get("")
    async def get_ai_llm_settings():
        return JSONResponse(
            {"status": "success", "data": get_sanitized_llm_config()},
            headers={"Cache-Control": "no-store"},
        )

    @llm_router.post("")
    async def update_ai_llm_settings(payload: AiLlmConfigPayload):
        try:
            saved = save_llm_config(payload)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None
        except Exception as exc:
            LOG.warning("[REQUEST-AI] save_llm_config error=%s", type(exc).__name__)
            raise HTTPException(500, "保存 AI LLM 配置失败") from None
        return JSONResponse(
            {"status": "success", "message": "AI LLM 配置已保存并立即生效（工单助手与缺集补全共用）", "data": saved},
            headers={"Cache-Control": "no-store"},
        )

    @llm_router.post("/test")
    async def test_ai_llm_settings(payload: AiLlmTestPayload):
        try:
            result = await asyncio.to_thread(_test_llm_connection_sync, payload)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None
        return JSONResponse(
            {"status": "success" if result.get("ok") else "error", "data": result, "message": result.get("message", "")},
            headers={"Cache-Control": "no-store"},
        )

    # --- Router 2: Request & Feedback AI Assistant ---
    ai_router = APIRouter(prefix="/api/manage/requests/ai")

    @ai_router.post("/analyze")
    async def ai_analyze(payload: AiAnalyzePayload, user=Depends(ai_auth)):
        from . import gaps_ai_import

        actor = _actor_from_user(user)
        ticket = _load_ticket_from_db(
            payload.ticket_type,
            tmdb_id=payload.tmdb_id,
            season=payload.season,
            feedback_id=payload.feedback_id,
        )
        cms_cfg: dict[str, Any] = {}
        with contextlib.suppress(Exception):
            cms_cfg = await gaps_ai_import._cms_get_full_sync_config()

        tmdb_info = await _fetch_tmdb_detail_and_candidates(
            tmdb_id=int(ticket.get("tmdb_id") or 0),
            media_type=str(ticket.get("media_type") or ""),
            title=str(ticket.get("title") or ""),
        )
        # If feedback ticket has no tmdb_id, hint first TMDB candidate for Emby inspection
        probe_tmdb = int(ticket.get("tmdb_id") or 0)
        probe_mt = str(ticket.get("media_type") or "")
        if not probe_tmdb and tmdb_info["candidates"]:
            probe_tmdb = int(tmdb_info["candidates"][0]["tmdb_id"])
            probe_mt = str(tmdb_info["candidates"][0]["media_type"])

        emby_info = await _inspect_emby_for_ticket(
            tmdb_id=probe_tmdb,
            media_type=probe_mt,
            season=int(ticket.get("season") or 0),
            title=str(ticket.get("title") or ""),
            cms_cfg=cms_cfg,
        )
        avail_libs = _list_115_libraries(emby_info.get("libraries") or [], cms_cfg)
        suggested_lib = _auto_select_library(
            emby_info.get("libraries") or [],
            cms_cfg,
            media_type=probe_mt or "tv",
            tmdb_detail=tmdb_info.get("detail"),
        )

        llm_candidates = gaps_ai_import._load_llm_candidates()
        engine = "fallback"
        used_model = "heuristic"
        diagnosis: dict[str, Any] | None = None
        for cand in llm_candidates:
            try:
                raw_diag = await asyncio.to_thread(
                    _call_llm_diagnose_sync,
                    cand,
                    ticket,
                    emby_info,
                    tmdb_info,
                    payload.query_hint,
                )
                diagnosis = _sanitize_diagnosis(raw_diag, ticket, emby_info)
                engine = "ai"
                used_model = f"{cand.get('name', 'ai')}:{cand['model']}"
                break
            except Exception as exc:
                LOG.warning("[REQUEST-AI] analyze LLM candidate=%s err=%s", cand.get("name"), type(exc).__name__)

        if diagnosis is None:
            diagnosis = _fallback_diagnose(ticket, emby_info, tmdb_info)

        analysis_id = store.save_analysis(
            ticket_type=ticket["ticket_type"],
            ticket_key=ticket["ticket_key"],
            tmdb_id=int(ticket.get("tmdb_id") or probe_tmdb or 0),
            season=int(ticket.get("season") or 0),
            feedback_id=int(ticket.get("feedback_id") or 0),
            media_type=probe_mt or "tv",
            title=str(ticket.get("title") or ""),
            engine=engine,
            model=used_model,
            summary=diagnosis["summary"],
            diagnosis=diagnosis,
            actor=actor,
        )
        pending_approvals, total_pending = store.list_approvals(
            status="pending",
            ticket_key=ticket["ticket_key"],
            limit=20,
        )
        return JSONResponse(
            {
                "status": "success",
                "data": {
                    "analysis_id": analysis_id,
                    "engine": engine,
                    "model": used_model,
                    "ticket": ticket,
                    "emby_matches": {
                        "exact": emby_info["exact_items"],
                        "by_name": emby_info["name_items"],
                    },
                    "season_coverage": emby_info.get("season_coverage"),
                    "tmdb_detail": {
                        "id": tmdb_info["detail"].get("id") or probe_tmdb,
                        "title": tmdb_info["detail"].get("title") or tmdb_info["detail"].get("name") or ticket.get("title", ""),
                        "original_title": tmdb_info["detail"].get("original_title") or tmdb_info["detail"].get("original_name") or "",
                        "year": str(tmdb_info["detail"].get("release_date") or tmdb_info["detail"].get("first_air_date") or "")[:4],
                        "seasons": tmdb_info["detail"].get("seasons") or [],
                    },
                    "tmdb_candidates": tmdb_info["candidates"],
                    "existing_links": ticket.get("existing_links") or [],
                    "available_libraries": avail_libs,
                    "suggested_library": suggested_lib,
                    "diagnosis": diagnosis,
                    "pending_approvals": pending_approvals,
                    "total_pending_approvals": total_pending,
                    "can_approve_delete": actor.get("role") == "admin",
                },
            },
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/hdhive-search")
    async def ai_hdhive_search(payload: AiHdhiveSearchPayload, user=Depends(ai_auth)):
        from .refiner_engine.services.hdhive import HDHiveClient

        tmdb_id = int(payload.tmdb_id or 0)
        keyword = str(payload.keyword or "").strip()
        media_type = str(payload.media_type or "").strip().lower()
        year = str(payload.year or "").strip()

        if not keyword and (tmdb_id > 0 or payload.feedback_id > 0):
            with contextlib.suppress(HTTPException):
                ticket = _load_ticket_from_db(
                    payload.ticket_type,
                    tmdb_id=tmdb_id,
                    season=payload.season,
                    feedback_id=payload.feedback_id,
                )
                keyword = keyword or str(ticket.get("title") or "")
                media_type = media_type or str(ticket.get("media_type") or "")
                year = year or str(ticket.get("year") or "")

        media_type = "movie" if media_type == "movie" else "tv"
        client = HDHiveClient()
        try:
            raw_items = await client.search(
                keyword=keyword,
                tmdb_id=tmdb_id,
                media_type=media_type,
                year=year,
            )
            if not raw_items and tmdb_id and keyword:
                raw_items = await client.search(keyword=keyword, tmdb_id=0, media_type=media_type, year=year)
        except Exception as exc:
            LOG.warning("[REQUEST-AI] hdhive_search err=%s", type(exc).__name__)
            raise HTTPException(502, f"影巢检索失败: {exc}") from None
        finally:
            with contextlib.suppress(Exception):
                await client.close()

        items = _rank_hdhive_115_candidates(raw_items)
        return JSONResponse(
            {
                "status": "success",
                "data": {
                    "keyword": keyword,
                    "tmdb_id": tmdb_id,
                    "media_type": media_type,
                    "count": len(items),
                    "items": items[:30],
                },
            },
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.get("/tmdb-lookup")
    async def ai_tmdb_lookup(
        tmdb_id: int = Query(..., gt=0),
        media_type: Literal["movie", "tv"] = Query(default="tv"),
        user=Depends(ai_auth),
    ):
        try:
            info = await lookup_tmdb_official_info(tmdb_id, media_type)
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from None
        except Exception as exc:
            LOG.warning("[REQUEST-AI] tmdb_lookup err=%s", type(exc).__name__)
            raise HTTPException(502, f"TMDB 查询失败: {type(exc).__name__}") from None
        data = {k: v for k, v in info.items() if k != "raw_detail"}
        return JSONResponse(
            {"status": "success", "data": data},
            headers={"Cache-Control": "no-store"},
        )

    async def _build_frozen_preview_plan(
        *,
        ticket_type: str,
        tmdb_id: int,
        ticket_tmdb_id: int,
        season: int,
        feedback_id: int,
        media_type: str,
        title: str,
        share_url: str,
        receive_code: str,
        hdhive_slug: str,
        library_name: str,
        hint: str,
        skip_existing: bool,
        auto_fix_emby_tmdb: bool,
        record_ticket_event: bool,
        allow_auto_discover: bool,
        auto_create_delete_review: bool,
        actor: dict[str, str],
    ) -> dict[str, Any]:
        from . import gaps_ai_import

        # 1. Load ticket context (optional if user switched to another TMDB ID)
        ticket: dict[str, Any] = {}
        lookup_ticket_tmdb = int(ticket_tmdb_id or tmdb_id or 0)
        if (ticket_type == "feedback" and int(feedback_id or 0) > 0) or (ticket_type == "request" and lookup_ticket_tmdb > 0):
            with contextlib.suppress(Exception):
                ticket = _load_ticket_from_db(
                    ticket_type,
                    tmdb_id=lookup_ticket_tmdb,
                    season=season,
                    feedback_id=feedback_id,
                )

        target_tmdb_id = int(tmdb_id or ticket.get("tmdb_id") or 0)
        target_media_type = str(media_type or ticket.get("media_type") or "tv").strip().lower()
        target_media_type = "movie" if target_media_type == "movie" else "tv"
        ticket_orig_title = str(ticket.get("title") or "").strip()

        if target_tmdb_id <= 0 and ticket_orig_title:
            tmdb_search = await _fetch_tmdb_detail_and_candidates(title=ticket_orig_title)
            if tmdb_search.get("candidates"):
                top = tmdb_search["candidates"][0]
                target_tmdb_id = int(top.get("tmdb_id") or 0)
                if not media_type:
                    target_media_type = "movie" if top.get("media_type") == "movie" else "tv"

        if target_tmdb_id <= 0:
            raise ValueError("请先确认有效的目标 TMDB ID")

        # 2. Fetch TMDB official metadata & auto-sync official title when TMDB ID changed or title omitted
        tmdb_info: dict[str, Any] = {}
        with contextlib.suppress(Exception):
            tmdb_info = await lookup_tmdb_official_info(target_tmdb_id, target_media_type)

        effective_title, official_title, title_auto_synced = resolve_effective_title(
            submitted_title=title,
            target_tmdb_id=target_tmdb_id,
            ticket_tmdb_id=int(ticket_tmdb_id or ticket.get("tmdb_id") or 0),
            tmdb_info=tmdb_info,
            ticket_orig_title=ticket_orig_title,
        )
        if not effective_title:
            effective_title = ticket_orig_title or f"tmdb_{target_tmdb_id}"

        # 3. Resolve source link (explicit input or one-click auto-discovery)
        if allow_auto_discover:
            resolved = await discover_source_for_one_click(
                share_url=share_url,
                receive_code=receive_code,
                hdhive_slug=hdhive_slug,
                ticket=ticket,
                tmdb_id=target_tmdb_id,
                media_type=target_media_type,
                title=effective_title,
                year=str(tmdb_info.get("year") or ticket.get("year") or ""),
            )
        else:
            resolved = await resolve_source_link(
                share_url,
                receive_code=receive_code,
                hdhive_slug=hdhive_slug,
                tmdb_id=target_tmdb_id,
                media_type=target_media_type,
            )
            resolved["source_discovery"] = "manual_input"
            resolved["source_discovery_label"] = "手动输入链接"

        # 4. Inspect Emby inventory, auto-select library, detect missing/wrong TMDB ID & duplicate/mis-scraped items
        resolved_library = str(library_name or "").strip()
        cms_cfg = await gaps_ai_import._cms_get_full_sync_config()
        emby_ctx = await gaps_ai_import._fetch_emby_context(target_tmdb_id, target_media_type, resolved_library)
        avail_libs = _list_115_libraries(emby_ctx.get("libraries") or [], cms_cfg)
        if not emby_ctx.get("series_path") and not resolved_library:
            resolved_library = _auto_select_library(
                emby_ctx.get("libraries") or [],
                cms_cfg,
                media_type=target_media_type,
                tmdb_detail=tmdb_info.get("raw_detail") if isinstance(tmdb_info.get("raw_detail"), dict) else None,
            )

        planned_emby_tmdb_fix: dict[str, Any] = {
            "needed": False,
            "emby_item_id": "",
            "emby_name": "",
            "old_tmdb_id": 0,
            "new_tmdb_id": target_tmdb_id,
            "reason": "",
        }
        delete_review_candidates: list[dict[str, Any]] = []
        delete_review_approval: dict[str, Any] | None = None

        if allow_auto_discover:
            emby_info: dict[str, Any] = {}
            with contextlib.suppress(Exception):
                emby_info = await _inspect_emby_for_ticket(
                    tmdb_id=target_tmdb_id,
                    media_type=target_media_type,
                    title=effective_title,
                    cms_cfg=cms_cfg,
                )
            if emby_info:
                planned_emby_tmdb_fix, delete_review_candidates = _detect_emby_fix_and_delete_candidates(
                    emby_info=emby_info,
                    target_tmdb_id=target_tmdb_id,
                    media_type=target_media_type,
                )

        # 5. Generate AI / pre-filtered / batched mapping plan (with Season 0 support)
        tmdb_meta_for_plan = None
        if tmdb_info.get("seasons") or target_media_type == "movie":
            tmdb_meta_for_plan = {
                "name": tmdb_info.get("title") or effective_title,
                "original_name": tmdb_info.get("original_title") or "",
                "year": tmdb_info.get("year") or "",
                "seasons": tmdb_info.get("seasons") or [],
            }

        raw_plan = await gaps_ai_import.generate_ai_plan(
            share_code=resolved["share_code"],
            receive_code=resolved["receive_code"],
            media_type=target_media_type,
            tmdb_id=target_tmdb_id,
            series_id=emby_ctx.get("series_id") or "",
            title=effective_title,
            library_name=resolved_library,
            hint=hint,
            skip_existing=skip_existing,
            tmdb_meta=tmdb_meta_for_plan,
            emby_ctx=emby_ctx,
            cms_cfg=cms_cfg,
        )

        live_existing_episodes = emby_ctx.get("existing_episodes") or {}
        has_emby_movie = bool(target_media_type == "movie" and emby_ctx.get("series_id"))
        prefiltered_mappings, _prefilter_applied = _apply_live_existing_prefilter(
            raw_plan.get("mappings") or [],
            media_type=target_media_type,
            existing_episodes=live_existing_episodes,
            has_emby_movie=has_emby_movie,
            skip_existing=bool(skip_existing),
        )
        enriched_mappings = _enrich_plan_mappings(
            prefiltered_mappings,
            media_type=target_media_type,
            target_115_path=raw_plan["target_115_path"],
            local_emby_path=raw_plan["local_emby_path"],
        )
        prefiltered_existing = _count_existing_skips(
            enriched_mappings,
            media_type=target_media_type,
            existing_episodes=live_existing_episodes,
            has_emby_movie=has_emby_movie,
        )

        plan_tmdb_seasons = (
            (raw_plan.get("tmdb_meta") or {}).get("seasons")
            or tmdb_info.get("seasons")
            or []
        )
        completeness_before = _compute_completeness_snapshot(
            media_type=target_media_type,
            tmdb_seasons=plan_tmdb_seasons,
            existing_episodes=emby_ctx.get("existing_episodes") or {},
            mappings=enriched_mappings,
            has_emby_movie=bool(target_media_type == "movie" and emby_ctx.get("series_id")),
        )

        tkey = _ticket_key(
            ticket_type,
            tmdb_id=target_tmdb_id,
            season=season,
            feedback_id=feedback_id,
        )

        if allow_auto_discover and auto_create_delete_review and delete_review_candidates:
            with contextlib.suppress(Exception):
                delete_review_approval = _ensure_pending_delete_review(
                    store,
                    ticket_type=ticket_type,
                    ticket_key=tkey,
                    tmdb_id=target_tmdb_id,
                    season=season,
                    feedback_id=feedback_id,
                    title=effective_title,
                    candidates=delete_review_candidates,
                    actor=actor,
                )

        plan_id = f"plan_{uuid4().hex[:16]}"
        specials_import_count = sum(
            1 for m in enriched_mappings if m["action"] == "import" and m.get("is_special")
        )
        frozen = {
            "plan_id": plan_id,
            "ticket_type": ticket_type,
            "ticket_key": tkey,
            "tmdb_id": int(target_tmdb_id),
            "season": int(season or 0),
            "feedback_id": int(feedback_id or 0),
            "media_type": target_media_type,
            "title": effective_title,
            "tmdb_official_title": official_title or effective_title,
            "tmdb_year": str(tmdb_info.get("year") or (raw_plan.get("tmdb_meta") or {}).get("year") or ""),
            "title_auto_synced": title_auto_synced,
            "source_kind": resolved["source_kind"],
            "source_discovery": resolved.get("source_discovery", "manual_input"),
            "source_discovery_label": resolved.get("source_discovery_label", "手动输入链接"),
            "selected_hdhive_candidate": resolved.get("selected_hdhive_candidate"),
            "original_input": resolved["original_input"],
            "resolved_share_url": resolved["resolved_share_url"],
            "share_code": resolved["share_code"],
            "receive_code": resolved["receive_code"],
            "hdhive_slug": resolved["hdhive_slug"],
            "library_name": resolved_library,
            "available_libraries": avail_libs,
            "engine": raw_plan.get("engine", "ai"),
            "model": raw_plan.get("model", ""),
            "title_match": raw_plan.get("title_match", True),
            "detected_title": raw_plan.get("detected_title", ""),
            "mismatch_reason": raw_plan.get("mismatch_reason", ""),
            "summary": raw_plan.get("summary", ""),
            "warnings": raw_plan.get("warnings") or [],
            "target_115_path": raw_plan["target_115_path"],
            "local_emby_path": raw_plan["local_emby_path"],
            "target_115_segments": raw_plan["target_115_segments"],
            "series_id": raw_plan.get("series_id") or "",
            "total_videos": len(enriched_mappings),
            "import_count": sum(1 for m in enriched_mappings if m["action"] == "import"),
            "skip_count": sum(1 for m in enriched_mappings if m["action"] != "import"),
            "specials_import_count": specials_import_count,
            "pre_filtered_count": prefiltered_existing,
            "prefiltered_existing": prefiltered_existing,
            "prefilter_applied_at": _utc_now_iso(),
            "llm_sent_count": int(raw_plan.get("llm_sent_count") or 0),
            "llm_batch_count": int(raw_plan.get("llm_batch_count") or 0),
            "completeness_before": completeness_before,
            "planned_emby_tmdb_fix": planned_emby_tmdb_fix,
            "auto_fix_emby_tmdb": bool(auto_fix_emby_tmdb),
            "record_ticket_event": bool(record_ticket_event),
            "delete_review_candidates": delete_review_candidates,
            "delete_review_approval": delete_review_approval,
            "mappings": enriched_mappings,
            "created_at": _utc_now_iso(),
        }
        frozen["plan_hash"] = _compute_plan_hash(frozen)
        store.save_plan(frozen, actor)
        return frozen

    async def _execute_frozen_plan(payload: AiTransferExecutePayload, actor: dict[str, str]) -> dict[str, Any]:
        frozen = store.get_plan(payload.plan_id)
        if not frozen:
            raise HTTPException(404, "未找到对应的入库预览快照，请重新生成预览")
        if payload.plan_hash and payload.plan_hash != frozen.get("plan_hash"):
            raise HTTPException(409, "预览快照哈希不一致，请重新确认最新预览")
        if frozen.get("title_match") is False:
            raise HTTPException(400, frozen.get("mismatch_reason") or "分享内容与目标作品不符，已拦截执行")

        completed_existing = store.find_completed_job(
            str(frozen.get("plan_id") or ""),
            str(frozen.get("plan_hash") or ""),
        )
        if completed_existing:
            raise HTTPException(
                409,
                detail={
                    "code": "PLAN_ALREADY_COMPLETED",
                    "message": (
                        f"该预览快照已完成入库并验收（任务 #{completed_existing['job_id']}），"
                        "无需重复执行；如需继续补全，请重新生成新预览"
                    ),
                    "plan_id": str(frozen.get("plan_id") or ""),
                    "job_id": int(completed_existing["job_id"]),
                },
            )

        try:
            locked = apply_plan_action_overrides(frozen, payload.overrides)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None

        if payload.auto_fix_emby_tmdb is not None:
            locked["auto_fix_emby_tmdb"] = bool(payload.auto_fix_emby_tmdb)
        if payload.record_ticket_event is not None:
            locked["record_ticket_event"] = bool(payload.record_ticket_event)

        planned_fix = locked.get("planned_emby_tmdb_fix") if isinstance(locked.get("planned_emby_tmdb_fix"), dict) else {}
        if int(locked.get("import_count") or 0) <= 0 and not planned_fix.get("needed"):
            raise HTTPException(400, "预览快照中没有勾选任何待入库文件")

        job = store.enqueue_transfer_job(locked_plan=locked, actor=actor)
        if not job.get("created") and str(job.get("status") or "") == "completed":
            raise HTTPException(
                409,
                detail={
                    "code": "PLAN_ALREADY_COMPLETED",
                    "message": (
                        f"该预览快照已完成入库并验收（任务 #{job['job_id']}），"
                        "无需重复执行；如需继续补全，请重新生成新预览"
                    ),
                    "plan_id": str(locked.get("plan_id") or ""),
                    "job_id": int(job["job_id"]),
                },
            )
        if job.get("created") and locked.get("ticket_type") == "request":
            _record_request_event_safe(
                int(locked["tmdb_id"]),
                int(locked.get("season") or 0),
                "ai_transfer_started",
                actor_id=actor.get("id", ""),
                actor_name=actor.get("name", ""),
                message=f"AI 助手已按预览快照 {locked['plan_id']} 提交一键补全入库（共 {locked['import_count']} 项）",
                details={"job_id": job["job_id"], "plan_id": locked["plan_id"], "source_kind": locked["source_kind"]},
            )
        _start_worker()
        return job

    @ai_router.post("/one-click/preview")
    async def ai_one_click_preview(payload: AiOneClickPreviewPayload, user=Depends(ai_auth)):
        actor = _actor_from_user(user)
        try:
            frozen = await _build_frozen_preview_plan(
                ticket_type=payload.ticket_type,
                tmdb_id=payload.tmdb_id,
                ticket_tmdb_id=payload.ticket_tmdb_id,
                season=payload.season,
                feedback_id=payload.feedback_id,
                media_type=payload.media_type,
                title=payload.title,
                share_url=payload.share_url,
                receive_code=payload.receive_code,
                hdhive_slug=payload.hdhive_slug,
                library_name=payload.library_name,
                hint=payload.hint,
                skip_existing=payload.skip_existing,
                auto_fix_emby_tmdb=payload.auto_fix_emby_tmdb,
                record_ticket_event=payload.record_ticket_event,
                allow_auto_discover=True,
                auto_create_delete_review=payload.auto_create_delete_review,
                actor=actor,
            )
        except HTTPException:
            raise
        except (ValueError, TypeError) as exc:
            raise HTTPException(400, str(exc)) from None
        except Exception as exc:
            LOG.warning("[REQUEST-AI] one_click_preview err=%s", type(exc).__name__)
            raise HTTPException(502, f"一键生成入库预览失败: {exc}") from None
        return JSONResponse(
            {"status": "success", "data": frozen},
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/one-click/execute")
    async def ai_one_click_execute(payload: AiTransferExecutePayload, user=Depends(ai_auth)):
        actor = _actor_from_user(user)
        job = await _execute_frozen_plan(payload, actor)
        return JSONResponse(
            {"status": "success", "data": job},
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/transfer/preview")
    async def ai_transfer_preview(payload: AiTransferPreviewPayload, user=Depends(ai_auth)):
        actor = _actor_from_user(user)
        try:
            frozen = await _build_frozen_preview_plan(
                ticket_type=payload.ticket_type,
                tmdb_id=payload.tmdb_id,
                ticket_tmdb_id=payload.ticket_tmdb_id,
                season=payload.season,
                feedback_id=payload.feedback_id,
                media_type=payload.media_type,
                title=payload.title,
                share_url=payload.share_url,
                receive_code=payload.receive_code,
                hdhive_slug=payload.hdhive_slug,
                library_name=payload.library_name,
                hint=payload.hint,
                skip_existing=payload.skip_existing,
                auto_fix_emby_tmdb=payload.auto_fix_emby_tmdb,
                record_ticket_event=payload.record_ticket_event,
                allow_auto_discover=False,
                auto_create_delete_review=False,
                actor=actor,
            )
        except HTTPException:
            raise
        except (ValueError, TypeError) as exc:
            raise HTTPException(400, str(exc)) from None
        except Exception as exc:
            LOG.warning("[REQUEST-AI] transfer_preview err=%s", type(exc).__name__)
            raise HTTPException(502, f"生成 Emby 入库预览失败: {exc}") from None
        return JSONResponse(
            {"status": "success", "data": frozen},
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/transfer/execute")
    async def ai_transfer_execute(payload: AiTransferExecutePayload, user=Depends(ai_auth)):
        actor = _actor_from_user(user)
        job = await _execute_frozen_plan(payload, actor)
        return JSONResponse(
            {"status": "success", "data": job},
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.get("/ticket-state")
    async def ai_ticket_state(
        ticket_type: str = Query(default="request"),
        tmdb_id: int = Query(default=0, ge=0),
        season: int = Query(default=0, ge=0),
        feedback_id: int = Query(default=0, ge=0),
        user=Depends(ai_auth),
    ):
        ttype = str(ticket_type or "request").strip().lower()
        if ttype not in ("request", "feedback"):
            raise HTTPException(400, "工单类型无效")
        state = store.get_ticket_state(
            ticket_type=ttype,
            tmdb_id=int(tmdb_id or 0),
            season=int(season or 0),
            feedback_id=int(feedback_id or 0),
        )
        plan = state.get("plan") if isinstance(state.get("plan"), dict) else None
        if plan:
            completed_job = store.find_completed_job(
                str(plan.get("plan_id") or ""),
                str(plan.get("plan_hash") or ""),
            )
            verification, verify_error = await _live_verify_plan(plan)
            state["snapshot"] = _build_snapshot_state(
                plan,
                completed_job,
                verification,
                verification_error=verify_error,
            )
        else:
            state["snapshot"] = None
        return JSONResponse(
            {"status": "success", "data": state},
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.get("/jobs/{job_id}")
    async def ai_job_status(job_id: int, user=Depends(ai_auth)):
        if job_id < 1:
            raise HTTPException(400, "任务编号无效")
        _start_worker()
        job = store.get_job(job_id)
        if not job:
            raise HTTPException(404, "AI 转存任务不存在")
        return JSONResponse(
            {"status": "success", "data": job},
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/fix/apply")
    async def ai_fix_apply(payload: AiFixApplyPayload, user=Depends(ai_auth)):
        actor = _actor_from_user(user)
        try:
            result = await apply_tmdb_emby_fix(payload, actor)
        except HTTPException:
            raise
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None
        except Exception as exc:
            LOG.warning("[REQUEST-AI] fix_apply err=%s", type(exc).__name__)
            raise HTTPException(502, f"修正 TMDB / Emby 失败: {exc}") from None
        return JSONResponse(
            {"status": "success", "message": "TMDB / Emby 修正已应用", "data": result},
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.get("/approvals")
    async def list_delete_approvals(
        status: str = Query(default="all"),
        ticket_key: str = Query(default=""),
        limit: int = Query(default=50, ge=1, le=200),
        user=Depends(ai_auth),
    ):
        actor = _actor_from_user(user)
        items, pending_count = store.list_approvals(status=status, ticket_key=ticket_key, limit=limit)
        return JSONResponse(
            {
                "status": "success",
                "data": {
                    "items": items,
                    "pending_count": pending_count,
                    "can_approve_delete": actor.get("role") == "admin",
                },
            },
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/approvals")
    async def submit_delete_approval(payload: DeleteApprovalCreatePayload, user=Depends(ai_auth)):
        actor = _actor_from_user(user)
        try:
            targets = _validate_and_normalize_delete_targets(payload.targets)
        except ValueError as exc:
            raise HTTPException(400, str(exc)) from None
        tkey = _ticket_key(
            payload.ticket_type,
            tmdb_id=payload.tmdb_id,
            season=payload.season,
            feedback_id=payload.feedback_id,
        )
        approval = store.create_approval(
            ticket_type=payload.ticket_type,
            ticket_key=tkey,
            tmdb_id=payload.tmdb_id,
            season=payload.season,
            feedback_id=payload.feedback_id,
            title=payload.title,
            reason=payload.reason,
            targets=targets,
            actor=actor,
        )
        if payload.ticket_type == "request" and payload.tmdb_id > 0:
            _record_request_event_safe(
                payload.tmdb_id,
                payload.season,
                "ai_delete_review_requested",
                actor_id=actor.get("id", ""),
                actor_name=actor.get("name", ""),
                message=f"已提交删除类待审核单 #{approval['approval_id']}（共 {len(targets)} 项，等待主管理员审批）",
                details={"approval_id": approval["approval_id"], "reason": payload.reason, "target_count": len(targets)},
            )
        return JSONResponse(
            {
                "status": "success",
                "message": "已生成删除类待审核变更单，等待主管理员审批执行",
                "data": approval,
            },
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/approvals/{approval_id}/approve")
    async def approve_delete_approval(
        approval_id: int,
        payload: DeleteApprovalExecutePayload,
        admin=Depends(admin_auth),
    ):
        actor = _actor_from_user(admin)
        existing = store.get_approval(approval_id)
        if not existing:
            raise HTTPException(404, "待审核变更单不存在")
        if existing["status"] != "pending":
            raise HTTPException(409, f"该审核单已处理（当前状态: {existing['status']}），不可重复执行")

        selected = select_delete_targets(
            existing["targets"],
            delete_emby=payload.delete_emby,
            delete_115=payload.delete_115,
            target_ids=payload.target_ids,
        )
        if not selected:
            raise HTTPException(400, "请至少勾选一个要删除的 Emby 条目或 115 文件")

        if payload.dry_run:
            exec_res = await execute_delete_targets(selected, dry_run=True)
            return JSONResponse(
                {
                    "status": "success",
                    "message": "干跑校验通过（未执行真实删除，审核单保持待审核状态）",
                    "data": {
                        "approval": existing,
                        "selected_target_ids": [t["target_id"] for t in selected],
                        "execution": exec_res,
                    },
                },
                headers={"Cache-Control": "no-store"},
            )

        # Atomically claim pending -> executing (anti-double-execution)
        claimed = store.claim_approval_for_execution(approval_id, actor, payload.note)
        selected_spec = {
            "delete_emby": payload.delete_emby,
            "delete_115": payload.delete_115,
            "target_ids": [t["target_id"] for t in selected],
        }
        exec_res = await execute_delete_targets(selected, dry_run=False)
        if exec_res["failed"] == 0:
            final_status = "approved"
        elif exec_res["succeeded"] > 0:
            final_status = "partial"
        else:
            final_status = "failed"
        final_approval = store.finalize_approval_execution(
            approval_id,
            status=final_status,
            selected=selected_spec,
            execution=exec_res,
        )
        if claimed.get("ticket_type") == "request" and int(claimed.get("tmdb_id") or 0) > 0:
            _record_request_event_safe(
                int(claimed["tmdb_id"]),
                int(claimed.get("season") or 0),
                "ai_delete_approved",
                actor_id=actor.get("id", ""),
                actor_name=actor.get("name", ""),
                message=f"主管理员已批准执行删除单 #{approval_id}（成功 {exec_res['succeeded']}/{exec_res['total']}）",
                details={"approval_id": approval_id, "selected": selected_spec, "execution": exec_res},
            )
        return JSONResponse(
            {
                "status": "success" if final_status in {"approved", "partial"} else "error",
                "message": f"删除执行完成：成功 {exec_res['succeeded']} 项，失败 {exec_res['failed']} 项",
                "data": final_approval,
            },
            headers={"Cache-Control": "no-store"},
        )

    @ai_router.post("/approvals/{approval_id}/reject")
    async def reject_delete_approval(
        approval_id: int,
        payload: DeleteApprovalRejectPayload,
        admin=Depends(admin_auth),
    ):
        actor = _actor_from_user(admin)
        updated = store.reject_approval(approval_id, actor, payload.note)
        if updated.get("ticket_type") == "request" and int(updated.get("tmdb_id") or 0) > 0:
            _record_request_event_safe(
                int(updated["tmdb_id"]),
                int(updated.get("season") or 0),
                "ai_delete_rejected",
                actor_id=actor.get("id", ""),
                actor_name=actor.get("name", ""),
                message=f"主管理员已驳回删除单 #{approval_id}" + (f"（{payload.note}）" if payload.note else ""),
                details={"approval_id": approval_id, "note": payload.note},
            )
        return JSONResponse(
            {"status": "success", "message": "已驳回该删除审核单", "data": updated},
            headers={"Cache-Control": "no-store"},
        )

    app.include_router(llm_router)
    app.include_router(ai_router)
    _enable_subadmin_feedback_read(app)

    if enable_worker:
        previous_lifespan = app.router.lifespan_context

        @contextlib.asynccontextmanager
        async def lifespan(application):
            async with previous_lifespan(application) as state:
                _start_worker()
                try:
                    yield state
                finally:
                    await _stop_worker()

        app.router.lifespan_context = lifespan

    app.state.request_ai_assistant_installed = True
    app.state.request_ai_store = store
    LOG.info("[REQUEST-AI] installed routes=/api/manage/requests/ai/*,/api/settings/ai-llm* worker=%s", enable_worker)
