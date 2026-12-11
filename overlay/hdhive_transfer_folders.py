"""Resolve the dedicated 115 folders used by HDHive transfers."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Mapping
from typing import Any


HDHIVE_TRANSFER_ROOT = "/115转存"
HDHIVE_TRANSFER_MOVIE = f"{HDHIVE_TRANSFER_ROOT}/电影"
HDHIVE_TRANSFER_SERIES = f"{HDHIVE_TRANSFER_ROOT}/剧集"
_CACHE_TTL_SECONDS = 600.0
_folder_cache: dict[tuple[str, str], tuple[float, str]] = {}
_folder_cache_lock = asyncio.Lock()
_folder_resolve_lock = asyncio.Lock()


def normalize_hdhive_media_type(value: Any, *, default: str = "tv") -> str:
    normalized = str(value or "").strip().lower()
    if normalized in {"movie", "film", "影片", "电影"}:
        return "movie"
    if normalized in {"tv", "series", "show", "episode", "剧集", "电视剧"}:
        return "tv"
    return "movie" if str(default or "tv").strip().lower() in {"movie", "film"} else "tv"


def hdhive_transfer_path(media_type: Any, *, default: str = "tv") -> str:
    return HDHIVE_TRANSFER_MOVIE if normalize_hdhive_media_type(media_type, default=default) == "movie" else HDHIVE_TRANSFER_SERIES


def _item_name(item: dict[str, Any]) -> str:
    return str(item.get("n") or item.get("file_name") or item.get("name") or "").strip()


def _folder_id(item: dict[str, Any]) -> str:
    return str(item.get("cid") or item.get("file_id") or item.get("id") or "").strip()


def _is_folder(item: dict[str, Any]) -> bool:
    fc = item.get("fc")
    return fc == 0 or str(fc).strip() == "0" or bool(item.get("cid") and not item.get("fid"))


def _listing_items(response: Any) -> list[dict[str, Any]]:
    if not isinstance(response, dict):
        return []
    data = response.get("data")
    if isinstance(data, dict):
        data = data.get("data") or data.get("list") or data.get("items") or []
    if not isinstance(data, list):
        return []
    return [item for item in data if isinstance(item, dict)]


def _response_folder_id(response: Any) -> str:
    if not isinstance(response, dict):
        return ""
    candidates = [response]
    data = response.get("data")
    if isinstance(data, dict):
        candidates.append(data)
    elif isinstance(data, list):
        candidates.extend(item for item in data if isinstance(item, dict))
    for item in candidates:
        value = _folder_id(item)
        if value:
            return value
    return ""


async def _list_children(client: Any, parent_id: str) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    offset = 0
    limit = 115
    while True:
        response = await client.list_files(str(parent_id or "0"), limit=limit, offset=offset)
        if not isinstance(response, dict) or not response.get("state"):
            message = ""
            if isinstance(response, dict):
                message = str(response.get("error") or response.get("message") or response.get("msg") or "").strip()
            raise RuntimeError(message or "115 目录读取失败")
        page = _listing_items(response)
        items.extend(page)
        if len(page) < limit:
            break
        offset += len(page)
        if offset > 10000:
            break
    return items


async def _ensure_child(client: Any, parent_id: str, name: str) -> str:
    children = await _list_children(client, parent_id)
    for item in children:
        if _is_folder(item) and _item_name(item) == name:
            folder_id = _folder_id(item)
            if folder_id:
                return folder_id

    created = await client.create_folder(name, str(parent_id or "0"))
    folder_id = _response_folder_id(created)
    if folder_id:
        return folder_id

    # Concurrent callers or 115's duplicate-name response may omit the cid.
    for item in await _list_children(client, parent_id):
        if _is_folder(item) and _item_name(item) == name:
            folder_id = _folder_id(item)
            if folder_id:
                return folder_id

    message = ""
    if isinstance(created, dict):
        message = str(created.get("error") or created.get("message") or created.get("msg") or "").strip()
    raise RuntimeError(message or f"115 创建目录失败: {name}")


async def _resolve_transfer_path(path: str) -> tuple[str, bool]:
    cache_key = ("__path__", path)
    async with _folder_resolve_lock:
        now = time.monotonic()
        async with _folder_cache_lock:
            cached = _folder_cache.get(cache_key)
            if cached and now - cached[0] < _CACHE_TTL_SECONDS:
                return cached[1], True

        from overlay.refiner_engine.services.cloud115 import Cloud115Client

        client = Cloud115Client()
        try:
            parent_id = "0"
            for component in path.strip("/").split("/"):
                parent_id = await _ensure_child(client, parent_id, component)
        finally:
            await client.close()

        async with _folder_cache_lock:
            _folder_cache[cache_key] = (time.monotonic(), parent_id)
        return parent_id, False


async def resolve_hdhive_transfer_folder(
    media_type: Any,
    *,
    explicit_folder_id: str = "",
    default_media_type: str = "tv",
) -> dict[str, Any]:
    """Return the 115 folder ID for a movie or series HDHive transfer.

    An explicitly selected folder remains authoritative for the folder-picker
    flow. Otherwise the exact `/115转存/{电影,剧集}` path is found or
    created through the existing 115 API.
    """
    explicit = str(explicit_folder_id or "").strip()
    if explicit:
        return {
            "ok": True,
            "folder_id": explicit,
            "path": "",
            "media_type": normalize_hdhive_media_type(media_type, default=default_media_type),
            "explicit": True,
        }

    normalized = normalize_hdhive_media_type(media_type, default=default_media_type)
    path = hdhive_transfer_path(normalized, default=default_media_type)
    folder_id, cached = await _resolve_transfer_path(path)
    return {
        "ok": True,
        "folder_id": folder_id,
        "path": path,
        "media_type": normalized,
        "cached": cached,
    }


async def resolve_hdhive_transfer_root_folder() -> dict[str, Any]:
    folder_id, cached = await _resolve_transfer_path(HDHIVE_TRANSFER_ROOT)
    return {
        "ok": True,
        "folder_id": folder_id,
        "path": HDHIVE_TRANSFER_ROOT,
        "media_type": "",
        "cached": cached,
    }


async def _resolve_category_fallback(
    media_type: str,
    reason: str,
) -> dict[str, Any]:
    try:
        result = await resolve_hdhive_transfer_root_folder()
    except Exception:
        from overlay.transfer_settings_patch import sync_cloud115_runtime_settings

        folder_id = str(sync_cloud115_runtime_settings().folder_id or "").strip()
        if not folder_id:
            raise
        result = {
            "ok": True,
            "folder_id": folder_id,
            "path": HDHIVE_TRANSFER_ROOT,
            "media_type": "",
            "cached": False,
            "runtime_fallback": True,
        }
    result.update({
        "media_type": media_type,
        "fallback": True,
        "fallback_reason": reason,
    })
    return result


async def resolve_hdhive_category_folder(
    media_type: Any,
    *,
    explicit_folder_id: str = "",
) -> dict[str, Any]:
    """Resolve a category, falling back to the shared 115 transfer root."""
    explicit = str(explicit_folder_id or "").strip()
    if explicit:
        return {
            "ok": True,
            "folder_id": explicit,
            "path": "",
            "media_type": normalize_hdhive_media_type(media_type),
            "explicit": True,
            "fallback": False,
        }

    normalized = str(media_type or "").strip().lower()
    if normalized in {"movie", "film", "影片", "电影"}:
        normalized = "movie"
    elif normalized in {"tv", "series", "show", "episode", "剧集", "电视剧"}:
        normalized = "tv"
    else:
        return await _resolve_category_fallback("", "invalid_media_type")

    expected_path = hdhive_transfer_path(normalized, default=normalized)
    try:
        result = await resolve_hdhive_transfer_folder(
            normalized,
            default_media_type=normalized,
        )
    except Exception:
        return await _resolve_category_fallback(normalized, "category_resolution_failed")
    if not isinstance(result, Mapping) or not result.get("ok"):
        return await _resolve_category_fallback(normalized, "category_resolution_failed")
    folder_id = str(result.get("folder_id") or "").strip()
    path = str(result.get("path") or "").strip()
    resolved_type = str(result.get("media_type") or "").strip().lower()
    if not folder_id or path != expected_path or resolved_type != normalized:
        return await _resolve_category_fallback(normalized, "category_validation_failed")
    return {
        "ok": True,
        "folder_id": folder_id,
        "path": path,
        "media_type": normalized,
        "fallback": False,
    }


def clear_hdhive_transfer_folder_cache() -> None:
    _folder_cache.clear()
