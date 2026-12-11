"""Sync HDHive request tickets after a confirmed Cloud115 transfer.

The vendor HDHive plugin unlocks a 115 share and publishes the bare link to
``bot.admin_message``. Cloud115 then performs the transfer independently, so
the original request ticket never learns that the transfer succeeded.

This patch keeps the vendor unlock and transfer implementations intact:

* capture the exact request context behind ``req_hdhive_*``;
* attach that context to the 115 link when HDHive publishes it;
* use Cloud115's structured ``_do_transfer_sync`` result for linked requests;
* set the precise ``(tmdb_id, season)`` ticket to status 7 only on success.
"""

from __future__ import annotations

import functools
import hashlib
import html
import inspect
import logging
import re
import threading
import time
from collections.abc import Mapping
from typing import Any


logger = logging.getLogger(__name__)

_INSTALLED = False
_INSTALL_LOCK = threading.Lock()
_CONTEXT_LOCK = threading.Lock()
_THREAD_CONTEXT = threading.local()
_CONTEXT_TTL_SECONDS = 30 * 60
_ELIGIBLE_STATUSES = (0, 1, 4, 7)
_SHARE_CODE_RE = re.compile(
    r"https?://(?:www\.)?115(?:cdn)?\.com/s/([A-Za-z0-9]+)",
    re.IGNORECASE,
)

_REQUEST_CONTEXTS: dict[tuple[str, str], dict[str, Any]] = {}
_LINK_CONTEXTS: dict[tuple[str, str], dict[str, Any]] = {}


def _vendor_queue_manages_request_completion(module: Any) -> bool:
    """Detect the 1.3.74+ durable unlock queue before installing legacy hooks."""

    plugin_cls = getattr(module, "HDHivePlugin", None)
    handler = getattr(module, "handle_request_hdhive_callback", None)
    if plugin_cls is None or not callable(handler):
        return False

    enqueue = getattr(plugin_cls, "enqueue_unlock", None)
    unlock_and_transfer = getattr(plugin_cls, "_unlock_and_transfer", None)
    transfer = getattr(plugin_cls, "_transfer_unlocked_data", None)
    unlock_loop = getattr(plugin_cls, "_unlock_loop", None)
    complete_request = getattr(plugin_cls, "_complete_request_job", None)
    if not all(
        callable(candidate)
        for candidate in (
            enqueue,
            unlock_and_transfer,
            transfer,
            unlock_loop,
            complete_request,
        )
    ):
        return False

    try:
        enqueue_parameters = inspect.signature(enqueue).parameters
    except (TypeError, ValueError):
        return False
    if "request_data" not in enqueue_parameters:
        return False

    handler_consts = getattr(getattr(handler, "__code__", None), "co_consts", ())
    unlock_names = getattr(
        getattr(unlock_and_transfer, "__code__", None),
        "co_names",
        (),
    )
    transfer_names = getattr(getattr(transfer, "__code__", None), "co_names", ())
    loop_names = getattr(getattr(unlock_loop, "__code__", None), "co_names", ())
    return (
        "request_context" in handler_consts
        and "enqueue_unlock" in unlock_names
        and "_do_transfer_sync" in transfer_names
        and "_complete_request_job" in loop_names
    )


def _now() -> float:
    return time.time()


def _cleanup_contexts_locked(now: float | None = None) -> None:
    current = _now() if now is None else now
    for store in (_REQUEST_CONTEXTS, _LINK_CONTEXTS):
        expired = [
            key
            for key, value in store.items()
            if float(value.get("expires_at") or 0) <= current
        ]
        for key in expired:
            store.pop(key, None)


def _request_search_key(tmdb_id: int) -> str:
    return hashlib.md5(f"req_{tmdb_id}".encode()).hexdigest()[:8]


def _resource_search_key(title: str, tmdb_id: int) -> str:
    return hashlib.md5(f"{title}_{tmdb_id}".encode()).hexdigest()[:8]


def _link_key(link: Any) -> str:
    value = str(link or "").strip()
    match = _SHARE_CODE_RE.search(value)
    if match:
        return f"share:{match.group(1).lower()}"
    return f"url:{hashlib.sha256(value.encode()).hexdigest()}"


def _eligible_seasons(tmdb_id: int, media_type: str) -> list[int]:
    from app.core.database import SYSTEM_DB_PATH, get_db_connection

    with get_db_connection(SYSTEM_DB_PATH) as conn:
        rows = conn.execute(
            """
            SELECT season
            FROM media_requests
            WHERE tmdb_id = ?
              AND media_type = ?
              AND status IN (0, 1, 4, 7)
            ORDER BY season
            """,
            (tmdb_id, media_type),
        ).fetchall()
    return [int(row[0]) for row in rows]


def _resolve_request_season(
    tmdb_id: int,
    media_type: str,
    callback_season: int,
) -> int | None:
    if media_type == "movie":
        return 0

    try:
        seasons = _eligible_seasons(tmdb_id, media_type)
    except Exception as exc:
        logger.warning(
            "[EP-HDHIVE-REQUEST] season_lookup_failed tmdb_id=%s err=%s",
            tmdb_id,
            type(exc).__name__,
        )
        return callback_season if callback_season > 0 else None

    if callback_season > 0 and callback_season in seasons:
        return callback_season
    if len(seasons) == 1:
        return seasons[0]
    return None


def _parse_request_callback(
    data: Any,
    chat_id: Any,
    platform: Any,
) -> dict[str, Any] | None:
    value = str(data or "")
    if not value.startswith("req_hdhive_"):
        return None

    parts = value.split("_")
    callback_kind = parts[2] if len(parts) > 2 else ""
    try:
        if callback_kind == "ep":
            if len(parts) < 6:
                return None
            tmdb_id = int(parts[3])
            media_type = "tv"
            callback_season = int(parts[4])
            title_parts = parts[6:]
        elif callback_kind == "page":
            if len(parts) < 6:
                return None
            tmdb_id = int(parts[3])
            media_type = "movie" if parts[4] == "movie" else "tv"
            callback_season = 0
            title_parts = parts[6:]
        else:
            if len(parts) < 5:
                return None
            tmdb_id = int(parts[2])
            media_type = "movie" if parts[3] == "movie" else "tv"
            callback_season = int(parts[4])
            title_parts = parts[5:]
    except (TypeError, ValueError):
        return None
    if tmdb_id <= 0:
        return None

    season = _resolve_request_season(tmdb_id, media_type, callback_season)
    title = "_".join(title_parts).replace("-", " ").strip()
    request_key = _request_search_key(tmdb_id)
    search_keys = [request_key]
    if title:
        search_keys.append(_resource_search_key(title, tmdb_id))
    return {
        "source": "request_hdhive",
        "tmdb_id": tmdb_id,
        "media_type": media_type,
        "season": season,
        "title": title,
        "chat_id": str(chat_id),
        "platform": str(platform or ""),
        "search_key": request_key,
        "search_keys": search_keys,
        "created_at": _now(),
        "expires_at": _now() + _CONTEXT_TTL_SECONDS,
    }


def _register_request_context(context: Mapping[str, Any]) -> None:
    with _CONTEXT_LOCK:
        _cleanup_contexts_locked()
        for search_key in context.get("search_keys") or [context["search_key"]]:
            key = (str(search_key), str(context["chat_id"]))
            _REQUEST_CONTEXTS[key] = dict(context)


def _request_context(search_key: Any, chat_id: Any) -> dict[str, Any] | None:
    key = (str(search_key), str(chat_id))
    with _CONTEXT_LOCK:
        _cleanup_contexts_locked()
        value = _REQUEST_CONTEXTS.get(key)
        return dict(value) if value else None


def _register_link_context(link: Any, chat_id: Any, context: Mapping[str, Any]) -> None:
    key = (_link_key(link), str(chat_id))
    with _CONTEXT_LOCK:
        _cleanup_contexts_locked()
        _LINK_CONTEXTS[key] = dict(context)


def _link_context(link: Any, chat_id: Any) -> dict[str, Any] | None:
    key = (_link_key(link), str(chat_id))
    with _CONTEXT_LOCK:
        _cleanup_contexts_locked()
        value = _LINK_CONTEXTS.get(key)
        return dict(value) if value else None


def _consume_context(context: Mapping[str, Any], link: Any, chat_id: Any) -> None:
    link_key = (_link_key(link), str(chat_id))
    with _CONTEXT_LOCK:
        for search_key in context.get("search_keys") or [context.get("search_key")]:
            request_key = (str(search_key or ""), str(context.get("chat_id") or ""))
            _REQUEST_CONTEXTS.pop(request_key, None)
        _LINK_CONTEXTS.pop(link_key, None)


def _mark_request_transferred(context: Mapping[str, Any]) -> bool:
    tmdb_id = int(context["tmdb_id"])
    season = context.get("season")
    if season is None:
        logger.warning(
            "[EP-HDHIVE-REQUEST] status_sync_skipped tmdb_id=%s reason=ambiguous_season",
            tmdb_id,
        )
        return False

    from app.core.database import SYSTEM_DB_PATH, get_db_connection

    with get_db_connection(SYSTEM_DB_PATH) as conn:
        cursor = conn.execute(
            """
            UPDATE media_requests
            SET status = 7,
                updated_at = datetime('now', 'localtime')
            WHERE tmdb_id = ?
              AND season = ?
              AND status IN (0, 1, 4, 7)
            """,
            (tmdb_id, int(season)),
        )
        conn.commit()
        updated = int(cursor.rowcount or 0) > 0

    if updated:
        logger.info(
            "[EP-HDHIVE-REQUEST] status_synced tmdb_id=%s season=%s status=7",
            tmdb_id,
            season,
        )
    else:
        logger.warning(
            "[EP-HDHIVE-REQUEST] status_sync_missed tmdb_id=%s season=%s",
            tmdb_id,
            season,
        )
    return updated


def _publish_completion(
    bus: Any,
    context: Mapping[str, Any],
    cid: Any,
    folder_name: Any,
    files: list[str],
    status_updated: bool,
) -> None:
    bus.publish(
        "cloud115.transfer.completed",
        {
            "source": "request_hdhive",
            "tmdb_id": int(context["tmdb_id"]),
            "season": context.get("season"),
            "cid": str(cid or ""),
            "folder_name": str(folder_name or ""),
            "files": files[:10],
            "request_status_updated": status_updated,
        },
    )


def _patch_request_callback(module: Any) -> None:
    original = getattr(module, "handle_request_hdhive_callback", None)
    if original is None or getattr(original, "__ep_request_context__", False):
        return

    @functools.wraps(original)
    def wrapped(
        data: Any,
        chat_id: Any,
        cq_id: Any,
        platform: Any,
        tmdb_info: Any = None,
    ) -> Any:
        context = _parse_request_callback(data, chat_id, platform)
        if context is not None:
            _register_request_context(context)
            logger.info(
                "[EP-HDHIVE-REQUEST] context_registered tmdb_id=%s season=%s",
                context["tmdb_id"],
                context["season"],
            )
        return original(data, chat_id, cq_id, platform, tmdb_info)

    wrapped.__ep_request_context__ = True  # type: ignore[attr-defined]
    module.handle_request_hdhive_callback = wrapped


def _patch_hdhive_unlock(plugin_cls: type[Any]) -> None:
    original = getattr(plugin_cls, "_unlock_and_transfer", None)
    if original is None or getattr(original, "__ep_request_context__", False):
        return

    @functools.wraps(original)
    def wrapped(
        self: Any,
        search_key: Any,
        index: Any,
        chat_id: Any,
        platform: Any,
    ) -> Any:
        context = _request_context(search_key, chat_id)
        previous = getattr(_THREAD_CONTEXT, "value", None)
        _THREAD_CONTEXT.value = context
        try:
            return original(self, search_key, index, chat_id, platform)
        finally:
            _THREAD_CONTEXT.value = previous

    wrapped.__ep_request_context__ = True  # type: ignore[attr-defined]
    plugin_cls._unlock_and_transfer = wrapped


def _patch_event_bus(bus: Any) -> None:
    original = getattr(bus, "publish", None)
    if original is None or getattr(original, "__ep_request_context__", False):
        return

    @functools.wraps(original)
    def publish(event_type: str, *args: Any, **kwargs: Any) -> Any:
        context = getattr(_THREAD_CONTEXT, "value", None)
        if (
            context
            and event_type == "bot.admin_message"
            and len(args) >= 2
            and _SHARE_CODE_RE.search(str(args[0] or ""))
        ):
            _register_link_context(args[0], args[1], context)
            logger.info(
                "[EP-HDHIVE-REQUEST] transfer_link_attached tmdb_id=%s season=%s",
                context["tmdb_id"],
                context["season"],
            )
        return original(event_type, *args, **kwargs)

    publish.__ep_request_context__ = True  # type: ignore[attr-defined]
    bus.publish = publish


def _success_message(folder_name: Any, files: list[str]) -> str:
    names = "\n".join(f"  📄 {html.escape(name)}" for name in files[:10])
    return (
        "✅ <b>[115转存] 转存成功！</b>\n\n"
        f"📁 目标：{html.escape(str(folder_name or '默认'))}\n"
        f"{names}"
    ).rstrip()


def _patch_cloud115_transfer(plugin_cls: type[Any], bus: Any) -> None:
    original = getattr(plugin_cls, "_do_transfer", None)
    if original is None or getattr(original, "__ep_request_context__", False):
        return

    @functools.wraps(original)
    def wrapped(
        self: Any,
        link: Any,
        cid: Any,
        folder_name: Any,
        cookie: Any,
        chat_id: Any,
        platform: Any,
    ) -> Any:
        context = _link_context(link, chat_id)
        transfer_sync = getattr(self, "_do_transfer_sync", None)
        if context is None or not callable(transfer_sync):
            return original(self, link, cid, folder_name, cookie, chat_id, platform)

        result = transfer_sync(link, cid, folder_name, cookie)
        if not isinstance(result, Mapping) or result.get("status") != "success":
            message = (
                str(result.get("message") or "转存失败")
                if isinstance(result, Mapping)
                else "转存失败"
            )
            self._log(f"转存失败：{message}")
            self._notify(
                chat_id,
                f"❌ [115转存] 转存失败：{html.escape(message)}",
                platform,
            )
            return None

        files = [str(item) for item in (result.get("files") or [])]
        self._notify(chat_id, _success_message(folder_name, files), platform)
        status_updated = False
        try:
            status_updated = _mark_request_transferred(context)
        except Exception as exc:
            logger.exception(
                "[EP-HDHIVE-REQUEST] status_sync_failed tmdb_id=%s err=%s",
                context.get("tmdb_id"),
                type(exc).__name__,
            )
        _publish_completion(bus, context, cid, folder_name, files, status_updated)
        _consume_context(context, link, chat_id)
        return None

    wrapped.__ep_request_context__ = True  # type: ignore[attr-defined]
    plugin_cls._do_transfer = wrapped


def install_hdhive_request_sync_patch(app: Any | None = None) -> bool:
    """Install the request-to-Cloud115 completion bridge once."""
    global _INSTALLED
    with _INSTALL_LOCK:
        if _INSTALLED:
            return True
        try:
            from app.core.event_bus import bus
            from app.plugins.cloud115.plugin import Cloud115Plugin
            from app.plugins.hdhive import plugin as hdhive_module
        except Exception as exc:
            logger.warning(
                "[EP-HDHIVE-REQUEST] install_import_failed err=%s",
                type(exc).__name__,
            )
            return False

        if _vendor_queue_manages_request_completion(hdhive_module):
            _INSTALLED = True
            if app is not None:
                app.state.ep_hdhive_request_sync = "vendor_queue"
            logger.info(
                "[EP-HDHIVE-REQUEST] "
                "vendor_queue_detected legacy_patch_skipped"
            )
            return True

        _patch_request_callback(hdhive_module)
        _patch_hdhive_unlock(hdhive_module.HDHivePlugin)
        _patch_event_bus(bus)
        _patch_cloud115_transfer(Cloud115Plugin, bus)
        _INSTALLED = True
        if app is not None:
            app.state.ep_hdhive_request_sync = "installed"
        logger.info("[EP-HDHIVE-REQUEST] installed")
        return True


__all__ = ["install_hdhive_request_sync_patch"]
