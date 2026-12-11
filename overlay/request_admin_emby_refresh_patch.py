"""Refresh one Emby library item and re-run request completion verification."""
from __future__ import annotations

import asyncio
import logging
import re
import sqlite3
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from urllib.parse import quote

import requests
from fastapi import Depends, Path as ApiPath, Request
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute

from .request_completion_guard import CompletionService, LibraryReader, Unverified


logger = logging.getLogger(__name__)
_WORKSPACE = Path(__file__).resolve().parents[1]
_STATIC = _WORKSPACE / "static/js/requests-admin.js"
_TEMPLATE = _WORKSPACE / "templates/requests_admin.html"
_SCRIPT_QUERY = "request-emby-refresh-icon-v458-20261119"
_ROUTE_PATH = "/api/manage/requests/{tmdb_id}/{season}/refresh-emby"
_ACTIVE_STATUSES = {0, 1, 4, 7}
_MEDIA_TYPES = {"movie", "tv"}
_EMBY_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_BUTTON_MARKER = "ep-request-emby-refresh"
_LEGACY_BUTTON_RE = re.compile(
    r"[ \t]*<!-- ep-request-emby-refresh:[^\n]*-->\n"
    r"[ \t]*<template x-if=\"canApproveRequests && \[0, 1, 4, 7\]\.includes\(item\.status\)\">\n"
    r"(?P<body>.*?)"
    r"[ \t]*</template>\n",
    re.S,
)


class RefreshError(RuntimeError):
    """A safe, non-sensitive failure while refreshing one library item."""


def _safe_int(value: Any, *, minimum: int = 0) -> int:
    if isinstance(value, bool):
        raise ValueError("invalid number")
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        raise ValueError("invalid number") from None
    if parsed < minimum:
        raise ValueError("invalid number")
    return parsed


def _row_dict(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    if isinstance(row, Mapping):
        return dict(row)
    try:
        return dict(row)
    except (TypeError, ValueError):
        return None


def _open_runtime_db() -> Any:
    from app.core.database import SYSTEM_DB_PATH, get_db_connection

    return get_db_connection(SYSTEM_DB_PATH)


def _load_request(
    tmdb_id: int,
    season: int,
    connection_factory: Callable[[], Any] | None = None,
) -> dict[str, Any] | None:
    connection = (connection_factory or _open_runtime_db)()
    try:
        row = connection.execute(
            """
            SELECT tmdb_id, season, media_type, title, status
            FROM media_requests
            WHERE tmdb_id = ? AND season = ?
            LIMIT 1
            """,
            (tmdb_id, season),
        ).fetchone()
        return _row_dict(row)
    except sqlite3.Error as exc:
        raise RefreshError("request_db_unavailable") from exc
    finally:
        try:
            connection.close()
        except Exception:
            pass


def _runtime_config() -> Mapping[str, Any]:
    from app.core.config import cfg

    return {
        "emby_host": cfg.get("emby_host"),
        "emby_api_key": cfg.get("emby_api_key"),
        "tmdb_api_key": cfg.get("tmdb_api_key"),
        "proxy_url": cfg.get("proxy_url"),
    }


def _emby_context(config: Mapping[str, Any]) -> tuple[str, str]:
    host = str(config.get("emby_host") or "").strip().rstrip("/")
    key = str(config.get("emby_api_key") or "").strip()
    if not host or not key:
        raise RefreshError("emby_not_configured")
    return host, key


def _provider_matches_tmdb(item: Mapping[str, Any], tmdb_id: int) -> bool:
    providers = item.get("ProviderIds")
    if not isinstance(providers, Mapping):
        return False
    target = str(tmdb_id)
    return any(
        str(value).strip() == target
        and str(key).lower().replace("_", "") in {"tmdb", "tmdbid", "themoviedb", "themoviedbid"}
        for key, value in providers.items()
    )


def _find_items(reader: Any, tmdb_id: int, media_type: str) -> list[dict[str, Any]]:
    item_type = "Movie" if media_type == "movie" else "Series"
    rows = reader.items(
        AnyProviderIdEquals=f"tmdb.{tmdb_id}",
        IncludeItemTypes=item_type,
        Recursive="true",
        Fields="ProviderIds,Path",
    )
    found: list[dict[str, Any]] = []
    for item in rows:
        if (
            isinstance(item, Mapping)
            and item.get("Type") == item_type
            and _provider_matches_tmdb(item, tmdb_id)
            and _EMBY_ID_RE.fullmatch(str(item.get("Id") or ""))
        ):
            found.append(dict(item))
    return found


def _refresh_item(http: Any, host: str, key: str, item_id: str) -> None:
    if not _EMBY_ID_RE.fullmatch(item_id):
        raise RefreshError("emby_item_invalid")
    response = http.post(
        f"{host}/emby/Items/{quote(item_id, safe='')}/Refresh",
        params={
            "Recursive": "true",
            "MetadataRefreshMode": "Default",
            "ImageRefreshMode": "Default",
            "ReplaceAllMetadata": "false",
            "ReplaceAllImages": "false",
        },
        headers={"X-Emby-Token": key},
        timeout=12,
    )
    response.raise_for_status()


def _refresh_library(http: Any, host: str, key: str) -> None:
    response = http.post(
        f"{host}/emby/Library/Refresh",
        headers={"X-Emby-Token": key},
        timeout=12,
    )
    response.raise_for_status()


def _completion_service_factory(
    config: Mapping[str, Any],
    http: Any,
) -> tuple[Any, CompletionService]:
    from app.services import bot_service

    reader = LibraryReader(config, http)
    service = CompletionService(
        bot_service.SYSTEM_DB_PATH,
        reader,
        bot_service.record_request_event,
    )
    return bot_service.bot, service


def _verdict_payload(
    verdict: Any,
    *,
    found: bool,
    refreshed_count: int,
    library_refresh: bool,
) -> dict[str, Any]:
    expected = tuple(int(value) for value in (getattr(verdict, "expected", ()) or ()))
    present = tuple(int(value) for value in (getattr(verdict, "present", ()) or ()))
    missing = sorted(set(expected) - set(present))
    complete = bool(getattr(verdict, "complete", False))
    reason = str(getattr(verdict, "reason", "") or ("item_not_found" if not found else "verification_failed"))
    return {
        "found": found,
        "refreshed_count": max(0, int(refreshed_count)),
        "library_refresh": bool(library_refresh),
        "complete": complete,
        "reason": reason,
        "expected_count": len(expected),
        "present_count": len(present),
        "missing_count": len(missing),
        "missing_episodes": missing[:100],
    }


def _refresh_request_emby_sync(
    tmdb_id: int,
    season: int,
    requested_media_type: str = "",
    *,
    connection_factory: Callable[[], Any] | None = None,
    config: Mapping[str, Any] | None = None,
    http: Any | None = None,
    reader_factory: Callable[[Mapping[str, Any], Any], Any] = LibraryReader,
    completion_factory: Callable[[Mapping[str, Any], Any], tuple[Any, CompletionService]] = _completion_service_factory,
) -> dict[str, Any]:
    """Refresh exact Emby matches, then run the existing bounded verifier."""

    tmdb_id = _safe_int(tmdb_id, minimum=1)
    season = _safe_int(season)
    row = _load_request(tmdb_id, season, connection_factory)
    if row is None:
        raise RefreshError("request_not_found")
    try:
        status = _safe_int(row.get("status"))
    except ValueError as exc:
        raise RefreshError("request_state_invalid") from exc
    if status not in _ACTIVE_STATUSES:
        raise RefreshError("request_not_active")

    media_type = str(row.get("media_type") or "").strip().lower()
    if media_type not in _MEDIA_TYPES:
        raise RefreshError("request_media_type_invalid")
    requested = str(requested_media_type or "").strip().lower()
    if requested and requested != media_type:
        raise RefreshError("request_media_type_mismatch")

    resolved_config = dict(config or _runtime_config())
    host, key = _emby_context(resolved_config)
    http = http or requests
    reader = reader_factory(resolved_config, http)
    items = _find_items(reader, tmdb_id, media_type)
    library_refresh = False

    if not items:
        try:
            _refresh_library(http, host, key)
            library_refresh = True
        except Exception as exc:
            logger.warning(
                "[REQUEST-EMBY-REFRESH] library_refresh_failed tmdb=%s season=%s type=%s",
                tmdb_id,
                season,
                type(exc).__name__,
            )
        deadline = time.monotonic() + 8
        while not items and time.monotonic() < deadline:
            time.sleep(1.5)
            items = _find_items(reader_factory(resolved_config, http), tmdb_id, media_type)

    if not items:
        return _verdict_payload(
            None,
            found=False,
            refreshed_count=0,
            library_refresh=library_refresh,
        )

    refreshed = 0
    for item in items:
        _refresh_item(http, host, key, str(item["Id"]))
        refreshed += 1

    bot, service = completion_factory(resolved_config, http)
    try:
        verdict = service.complete_one(bot, tmdb_id, season, "request_admin_emby_refresh")
    except Unverified as exc:
        raise RefreshError(str(exc) or "verification_failed") from exc
    return _verdict_payload(
        verdict,
        found=True,
        refreshed_count=refreshed,
        library_refresh=library_refresh,
    )


def _error_response(message: str, status_code: int = 400) -> JSONResponse:
    return JSONResponse(
        {"status": "error", "message": message},
        status_code=status_code,
        headers={"Cache-Control": "no-store"},
    )


def _build_endpoint(require_admin: Callable[..., Any]) -> Callable[..., Any]:
    async def request_emby_refresh(
        request: Request,
        tmdb_id: int = ApiPath(..., gt=0),
        season: int = ApiPath(..., ge=0),
        user=Depends(require_admin),
    ) -> Any:
        del user
        media_type = ""
        try:
            body = await request.json()
        except Exception:
            body = {}
        if isinstance(body, Mapping):
            media_type = str(body.get("media_type") or "").strip().lower()
        try:
            data = await asyncio.to_thread(
                _refresh_request_emby_sync,
                tmdb_id,
                season,
                media_type,
            )
        except RefreshError as exc:
            reason = str(exc)
            safe_messages = {
                "request_not_found": "工单不存在",
                "request_not_active": "工单已结束，不能刷新入库检测",
                "request_media_type_invalid": "工单媒体类型无效",
                "request_media_type_mismatch": "工单媒体类型已变化，请刷新页面",
                "emby_not_configured": "Emby 未配置",
                "emby_item_invalid": "Emby 条目 ID 无效",
            }
            return _error_response(
                safe_messages.get(reason, "Emby 刷新或入库核验失败"),
                404 if reason == "request_not_found" else 409 if reason == "request_not_active" else 502,
            )
        except Exception as exc:
            logger.warning(
                "[REQUEST-EMBY-REFRESH] failed tmdb=%s season=%s type=%s",
                tmdb_id,
                season,
                type(exc).__name__,
            )
            return _error_response("Emby 刷新或入库核验失败", 502)

        if data["complete"]:
            message = "已刷新 Emby 条目，确认目标范围已入库"
        elif not data["found"]:
            message = "Emby 暂未找到目标条目，已触发一次媒体库刷新"
        elif data["missing_count"]:
            message = (
                f"已刷新 Emby 条目，当前 {data['present_count']}/"
                f"{data['expected_count']} 集，仍有 {data['missing_count']} 集缺失"
            )
        else:
            message = "已刷新 Emby 条目，入库核验未完成"
        return {"status": "success", "message": message, "data": data}

    return request_emby_refresh


def _install_route(app: Any) -> None:
    from app.core.deps import require_admin

    app.router.routes = [
        route
        for route in app.router.routes
        if not (
            isinstance(route, APIRoute)
            and route.path == _ROUTE_PATH
            and "POST" in (route.methods or [])
        )
    ]
    app.add_api_route(
        _ROUTE_PATH,
        _build_endpoint(require_admin),
        methods=["POST"],
        include_in_schema=False,
    )


_STATIC_METHODS = """            async refreshEmbyItem(item) {
                if (!this.canApproveRequests) {
                    this.showToast('没有工单审核与处理权限', 'error');
                    return;
                }
                const tmdbId = Number(item?.tmdb_id);
                const season = Number(item?.season || 0);
                if (!Number.isSafeInteger(tmdbId) || tmdbId <= 0) return;
                const key = `${tmdbId}_${season}`;
                if (this.embyRefreshBusy[key]) return;
                this.embyRefreshBusy[key] = true;
                try {
                    const response = await fetch(
                        `/api/manage/requests/${encodeURIComponent(tmdbId)}/${encodeURIComponent(season)}/refresh-emby`,
                        {
                            method: 'POST',
                            headers: {
                                'Content-Type': 'application/json',
                                'Accept': 'application/json',
                            },
                            cache: 'no-store',
                            body: JSON.stringify({
                                media_type: String(item?.media_type || '').toLowerCase(),
                            }),
                        },
                    );
                    const body = await response.json();
                    if (!response.ok || body.status !== 'success') {
                        throw new Error(body.message || 'Emby 刷新失败');
                    }
                    const data = body.data || {};
                    let message = body.message || '已刷新 Emby 条目';
                    if (!data.complete && data.found && Number(data.expected_count) > 0) {
                        const missing = Array.isArray(data.missing_episodes) && data.missing_episodes.length
                            ? `，缺 E${data.missing_episodes.slice(0, 8).join('/E')}${data.missing_count > 8 ? '…' : ''}`
                            : '';
                        message = `已刷新，当前 ${Number(data.present_count || 0)}/${Number(data.expected_count || 0)} 集${missing}`;
                    }
                    this.showToast(message, data.complete ? 'success' : 'error');
                    await this.loadData();
                } catch (error) {
                    this.showToast(error?.message || 'Emby 刷新失败', 'error');
                } finally {
                    this.embyRefreshBusy[key] = false;
                }
            },

"""


def _icon_button_block() -> str:
    return """                                <!-- ep-request-emby-refresh: refresh exact library item and verify coverage. -->
                                <template x-if="canApproveRequests && [0, 1, 4, 7].includes(item.status)">
                                    <button type="button" @click="refreshEmbyItem(item)" title="刷新 Emby 条目并检测入库情况" aria-label="刷新 Emby 条目并检测入库情况" class="request-action-icon text-sky-500 hover:text-sky-700 hover:bg-sky-50 dark:hover:bg-sky-500/10 rounded-lg transition shrink-0">
                                        <i class="fa-solid fa-arrows-rotate text-sm" :class="embyRefreshBusy[item.tmdb_id + '_' + item.season] ? 'animate-spin' : ''"></i>
                                    </button>
                                </template>
"""


def _patch_static_text(text: str) -> tuple[str, bool]:
    changed = False
    if "embyRefreshBusy: {}" not in text:
        anchor = "            quickApprovalBusy: {},\n"
        if text.count(anchor) != 1:
            raise ValueError("expected one request-admin quickApprovalBusy state")
        text = text.replace(anchor, anchor + "            embyRefreshBusy: {},\n", 1)
        changed = True
    if "async refreshEmbyItem(item)" not in text:
        anchor = "            async loadData() {"
        if text.count(anchor) != 1:
            raise ValueError("expected one request-admin loadData method")
        text = text.replace(anchor, _STATIC_METHODS + anchor, 1)
        changed = True
    return text, changed


def _patch_template_text(text: str) -> tuple[str, bool]:
    changed = False
    matches = list(_LEGACY_BUTTON_RE.finditer(text))
    if len(matches) > 1 or (matches and "refreshEmbyItem(item)" not in matches[0].group("body")):
        raise ValueError("expected one legacy request-admin Emby refresh button")
    if matches:
        match = matches[0]
        already_before_delete = (
            "request-action-icon" in match.group("body")
            and re.match(
                r'\s*<button x-show="canApproveRequests" @click="confirmDelete\(item\.tmdb_id, item\.season\)"',
                text[match.end():],
            )
        )
        if not already_before_delete:
            text = text[:match.start()] + text[match.end():]
            changed = True
    if _BUTTON_MARKER not in text:
        anchor = '<button x-show="canApproveRequests" @click="confirmDelete(item.tmdb_id, item.season)"'
        if text.count(anchor) != 1:
            raise ValueError("expected one request-admin delete button")
        index = text.index(anchor)
        line_start = text.rfind("\n", 0, index) + 1
        text = text[:line_start] + _icon_button_block() + text[line_start:]
        changed = True

    pattern = re.compile(r'(/static/js/requests-admin\.js\?v=)[^"\']+')
    if len(pattern.findall(text)) != 1:
        raise ValueError("expected one requests-admin script URL")
    if f"v={_SCRIPT_QUERY}" not in text:
        text = pattern.sub(r"\g<1>" + _SCRIPT_QUERY, text, count=1)
        changed = True
    return text, changed


def patch_files(static_path: Path = _STATIC, template_path: Path = _TEMPLATE) -> bool:
    static_text, static_changed = _patch_static_text(static_path.read_text(encoding="utf-8"))
    template_text, template_changed = _patch_template_text(template_path.read_text(encoding="utf-8"))
    if static_changed:
        static_path.write_text(static_text, encoding="utf-8")
    if template_changed:
        template_path.write_text(template_text, encoding="utf-8")
    return static_changed or template_changed


def install_request_admin_emby_refresh_patch(app: Any | None = None) -> bool:
    if app is None:
        from app.main import app as main_app

        app = main_app
    try:
        changed = patch_files()
        _install_route(app)
    except Exception:
        logger.exception("[REQUEST-EMBY-REFRESH] install failed")
        return False
    logger.info(
        "[REQUEST-EMBY-REFRESH] %s",
        "installed" if changed else "already-installed",
    )
    return True


__all__ = [
    "RefreshError",
    "_refresh_request_emby_sync",
    "install_request_admin_emby_refresh_patch",
    "patch_files",
]
