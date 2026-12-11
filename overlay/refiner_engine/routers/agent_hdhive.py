"""Hermes/agent-facing HDHive search + unlock/ingest API.

Browser refine APIs stay behind EmbyPulse admin session auth.  This router is a
narrow machine API for Hermes agents:

- token auth (Bearer / X-EP-Agent-Token)
- search via current HDHive mode (live: Symedia)
- unlock + transfer into the configured 115 folder (symlink/STRM pipeline stays
  with Symedia sync tasks; this API never requests force_strm generation)
"""

from __future__ import annotations

import os
import secrets
import time
from typing import Any, Optional

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request
from pydantic import BaseModel, ConfigDict, Field, field_validator

from overlay.refiner_engine.config import settings
from overlay.refiner_engine.services.hdhive import HDHiveClient
from overlay.refiner_engine.services.transfer_verify import verify_hdhive_transfer_visible
from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder


router = APIRouter(prefix="/api/agent/hdhive", tags=["Hermes影巢"])


def _configured_agent_token() -> str:
    for key in (
        "EP_AGENT_API_TOKEN",
        "REFINER_AGENT_API_TOKEN",
        "HERMES_AGENT_API_TOKEN",
    ):
        value = str(os.getenv(key) or "").strip()
        if value:
            return value
    return str(getattr(settings, "agent_api_token", "") or "").strip()


def require_agent_token(
    request: Request,
    authorization: Optional[str] = Header(default=None),
    x_ep_agent_token: Optional[str] = Header(default=None, alias="X-EP-Agent-Token"),
    x_api_key: Optional[str] = Header(default=None, alias="X-API-Key"),
) -> str:
    expected = _configured_agent_token()
    if not expected:
        raise HTTPException(
            status_code=503,
            detail="Agent API token 未配置（EP_AGENT_API_TOKEN / REFINER_AGENT_API_TOKEN）",
        )

    candidates: list[str] = []
    if isinstance(x_ep_agent_token, str) and x_ep_agent_token.strip():
        candidates.append(x_ep_agent_token.strip())
    if isinstance(x_api_key, str) and x_api_key.strip():
        candidates.append(x_api_key.strip())
    if isinstance(authorization, str) and authorization.strip():
        raw = authorization.strip()
        if raw.lower().startswith("bearer "):
            candidates.append(raw[7:].strip())
        else:
            candidates.append(raw)
    query_token = str(request.query_params.get("token") or "").strip()
    if query_token:
        candidates.append(query_token)

    for token in candidates:
        if secrets.compare_digest(token, expected):
            return token
    raise HTTPException(status_code=401, detail="无效的 Agent Token")


def _public_resource(item: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(item, dict):
        return {}
    keys = (
        "title",
        "name",
        "subtitle",
        "slug",
        "resource_url",
        "page_url",
        "detail_url",
        "media_type",
        "year",
        "resolution",
        "size",
        "size_bytes",
        "source",
        "source_type",
        "video_encode",
        "codec",
        "hdr",
        "audio",
        "remark",
        "seeders",
        "is_unlocked",
        "unlock_points",
        "cloud_type",
        "score",
        "labels",
        "tags",
    )
    out: dict[str, Any] = {}
    for key in keys:
        if key in item and item.get(key) is not None:
            out[key] = item.get(key)
    handle = (
        str(item.get("resource_url") or "").strip()
        or str(item.get("slug") or "").strip()
        or str(item.get("page_url") or "").strip()
    )
    if handle:
        out["ingest_id"] = handle
    return out


class IngestBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    resource: str = Field(min_length=3, max_length=2048, description="影巢资源 URL / slug")
    folder_id: str = Field(default="", max_length=64, description="115 目标目录，空=配置默认")
    force: bool = Field(default=False, description="强制重新转存")
    verify: bool = Field(default=True, description="是否等待 115 目标目录可见校验")
    title: str = Field(default="", max_length=512, description="可选标题，便于校验匹配")
    tmdb_id: int = Field(default=0, ge=0, description="可选 TMDB ID")
    media_type: str = Field(default="", max_length=16)

    @field_validator("resource", "folder_id", "title", "media_type", mode="before")
    @classmethod
    def strip_text(cls, value: Any) -> Any:
        if value is None:
            return ""
        if not isinstance(value, str):
            raise ValueError("invalid string")
        return value.strip()


async def _search_resources(
    *,
    keyword: str = "",
    tmdb_id: int = 0,
    emby_id: str = "",
    media_type: str = "movie",
    limit: int = 20,
) -> dict[str, Any]:
    if not keyword.strip() and not tmdb_id and not str(emby_id or "").strip():
        raise HTTPException(status_code=422, detail="keyword / tmdb_id / emby_id 至少提供一个")

    hd = HDHiveClient()
    started = time.time()
    try:
        results = await hd.search(
            keyword=keyword.strip(),
            tmdb_id=tmdb_id,
            emby_item_id=str(emby_id or "").strip(),
            media_type=(media_type or "movie").strip() or "movie",
        )
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"影巢搜索异常: {exc}") from exc
    finally:
        await hd.close()

    items = [_public_resource(item) for item in (results or []) if isinstance(item, dict)]
    items = [item for item in items if item.get("ingest_id")]
    return {
        "status": "success",
        "source": "hdhive",
        "mode": settings.hdhive_mode,
        "count": len(items[:limit]),
        "elapsed_ms": int((time.time() - started) * 1000),
        "data": items[:limit],
    }


async def _ingest_resource(body: IngestBody) -> dict[str, Any]:
    folder_path = ""
    try:
        folder_info = await resolve_hdhive_category_folder(
            body.media_type,
            explicit_folder_id=body.folder_id,
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"解析 115 转存目录失败: {exc}") from exc
    folder_id = str(folder_info.get("folder_id") or "").strip()
    folder_path = str(folder_info.get("path") or "").strip()
    if not folder_id:
        raise HTTPException(status_code=502, detail="解析 115 转存目录失败: 未返回目录 ID")
    resource = body.resource
    hd = HDHiveClient()
    started = time.time()
    try:
        result = await hd.unlock_and_transfer(
            resource,
            folder_id=folder_id,
            force_transfer=bool(body.force),
        )
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"影巢入库异常: {exc}") from exc
    finally:
        await hd.close()

    if not isinstance(result, dict):
        raise HTTPException(status_code=502, detail="影巢入库无响应")

    status = str(result.get("status") or "error")
    message = str(result.get("message") or "")
    if status == "error":
        raise HTTPException(status_code=502, detail=message or "影巢入库失败")
    if status == "not_115":
        raise HTTPException(status_code=400, detail=message or "非 115 资源，无法入库")
    if status == "password_error":
        raise HTTPException(status_code=400, detail=message or "分享密码无效")

    verify_info: dict[str, Any] | None = None
    if body.verify and status in {"transferred", "already_owned", "submitted"}:
        fake_result = {
            "title": body.title or resource,
            "slug": resource,
            "resource_url": resource,
            "tmdb_id": body.tmdb_id or None,
        }
        try:
            verify_info = await verify_hdhive_transfer_visible(
                fake_result,
                result,
                attempts=4 if status != "already_owned" else 2,
                delay_seconds=1.5,
                account_search_after=0.0 if status == "already_owned" else time.time() - 30,
            )
        except Exception as exc:
            verify_info = {"ok": False, "message": f"落地校验异常: {exc}"}

    data = result.get("data") if isinstance(result.get("data"), dict) else {}
    return {
        "status": "success" if status in {"transferred", "already_owned", "submitted"} else status,
        "ingest_status": status,
        "message": message or "已提交入库",
        "folder_id": folder_id,
        "folder_path": folder_path,
        "resource": resource,
        "mode": settings.hdhive_mode,
        "elapsed_ms": int((time.time() - started) * 1000),
        "verify": verify_info,
        "data": {
            "success": data.get("success") if isinstance(data, dict) else result.get("success"),
            "transfer_mode": data.get("transfer_mode") if isinstance(data, dict) else None,
            "target_folder": folder_id,
        },
        "policy": {
            "force_strm": False,
            "uses_symedia_transfer_only": settings.hdhive_mode == "symedia",
            "landing": "symedia symlink/checker pipeline",
        },
    }


@router.get("/health")
async def agent_health(_: str = Depends(require_agent_token)) -> dict[str, Any]:
    hd = HDHiveClient()
    try:
        connectivity = await hd.check_connectivity()
    finally:
        await hd.close()
    return {
        "status": "success",
        "service": "emby-pulse-agent-hdhive",
        "hdhive_mode": settings.hdhive_mode,
        "symedia_url": settings.symedia_url,
        "parent_id": settings.symedia_parent_id or settings.cloud115_folder_id or "0",
        "connectivity": connectivity,
        "notes": [
            "search/unlock/transfer only",
            "does not request Symedia force_strm generation",
            "media landing relies on Symedia symlink/checker pipeline",
        ],
    }


@router.get("/search")
async def agent_search(
    _: str = Depends(require_agent_token),
    keyword: str = Query("", max_length=200),
    tmdb_id: int = Query(0, ge=0),
    emby_id: str = Query("", max_length=128),
    media_type: str = Query("movie", max_length=16),
    limit: int = Query(20, ge=1, le=100),
) -> dict[str, Any]:
    return await _search_resources(
        keyword=keyword,
        tmdb_id=tmdb_id,
        emby_id=emby_id,
        media_type=media_type,
        limit=limit,
    )


@router.post("/ingest")
async def agent_ingest(
    body: IngestBody,
    _: str = Depends(require_agent_token),
) -> dict[str, Any]:
    """Unlock + transfer one HDHive resource into the 115 ingest folder."""

    return await _ingest_resource(body)


@router.post("/search-ingest")
async def agent_search_and_ingest_first(
    _: str = Depends(require_agent_token),
    keyword: str = Query("", max_length=200),
    tmdb_id: int = Query(0, ge=0),
    media_type: str = Query("movie", max_length=16),
    folder_id: str = Query("", max_length=64),
    force: bool = Query(False),
    verify: bool = Query(True),
    pick: int = Query(0, ge=0, le=50, description="选择第 N 条搜索结果入库，默认 0"),
) -> dict[str, Any]:
    """Convenience endpoint: search then ingest one chosen result."""

    search_payload = await _search_resources(
        keyword=keyword,
        tmdb_id=tmdb_id,
        media_type=media_type,
        limit=max(pick + 1, 10),
    )
    items = search_payload.get("data") or []
    if not items:
        raise HTTPException(status_code=404, detail="未找到可入库影巢资源")
    if pick >= len(items):
        raise HTTPException(status_code=404, detail=f"pick={pick} 超出结果数量 {len(items)}")
    chosen = items[pick]
    ingest_id = str(chosen.get("ingest_id") or "")
    if not ingest_id:
        raise HTTPException(status_code=502, detail="搜索结果缺少 ingest_id")
    ingest_payload = await _ingest_resource(
        IngestBody(
            resource=ingest_id,
            folder_id=folder_id,
            force=force,
            verify=verify,
            title=str(chosen.get("title") or chosen.get("name") or ""),
            tmdb_id=tmdb_id,
            media_type=media_type,
        )
    )
    return {
        "status": "success",
        "selected": chosen,
        "search_count": search_payload.get("count"),
        "ingest": ingest_payload,
    }
