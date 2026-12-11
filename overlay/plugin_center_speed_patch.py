"""Keep the plugin center responsive when Emby is slow.

The vendor view-report plugin builds its config schema by synchronously fetching
the Emby library list.  ``PluginBase.get_meta()`` invokes that schema twice, so
a single 5-second Emby timeout becomes a 10-second ``/api/plugins`` request.

This patch serves a cached or lightweight schema immediately and refreshes the
real library options once in the background.
"""

from __future__ import annotations

import copy
import logging
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any


logger = logging.getLogger(__name__)

SCHEMA_CACHE_TTL_SECONDS = 600.0
_INSTALL_LOCK = threading.Lock()
_INSTALLED = False


def _library_options(libraries: Any) -> list[dict[str, str]]:
    if not isinstance(libraries, Sequence) or isinstance(
        libraries, (str, bytes, bytearray)
    ):
        return []
    options: list[dict[str, str]] = []
    for library in libraries:
        if not isinstance(library, Mapping):
            continue
        library_id = str(library.get("id") or "").strip()
        name = str(library.get("name") or "").strip()
        if library_id:
            options.append({"value": library_id, "label": name or library_id})
    return options


def _static_schema(library_options: list[dict[str, str]]) -> list[dict[str, Any]]:
    """Mirror the vendor schema without making an Emby request."""
    return [
        {
            "key": "top_users_limit",
            "label": "用户排行数量",
            "type": "text",
            "default": "10",
            "hint": "文字报告中显示的用户排行数量",
            "group": "基础设置",
        },
        {
            "key": "top_content_limit",
            "label": "内容排行数量",
            "type": "text",
            "default": "10",
            "hint": "文字报告中显示的内容排行数量",
            "group": "基础设置",
        },
        {
            "key": "exclude_types",
            "label": "排除媒体类型",
            "type": "multiselect",
            "options": [
                {"value": "Audio", "label": "🎵 音乐"},
                {"value": "MusicVideo", "label": "🎬 MV"},
                {"value": "Book", "label": "📚 书籍"},
                {"value": "Photo", "label": "📷 照片"},
                {"value": "Trailer", "label": "🎞️ 预告片"},
                {"value": "LiveTvChannel", "label": "📺 直播频道"},
            ],
            "default": ["Audio", "MusicVideo"],
            "hint": "排除的音乐和其他媒体类型，不参与统计",
            "group": "基础设置",
        },
        {
            "key": "exclude_libraries",
            "label": "排除媒体库",
            "type": "multiselect",
            "options": library_options,
            "default": [],
            "hint": "排除的媒体库，不参与排行统计",
            "group": "基础设置",
        },
    ]


def _cached_libraries(vendor_module: Any) -> list[dict[str, Any]]:
    libraries = getattr(vendor_module, "_libraries_cache", None)
    if not isinstance(libraries, list):
        return []
    return [dict(item) for item in libraries if isinstance(item, Mapping)]


def install_plugin_center_speed_patch(
    app: Any | None = None,
    *,
    vendor_module: Any | None = None,
    background_runner: Callable[[Callable[[], None]], Any] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
) -> bool:
    """Install a non-blocking config-schema cache for the plugin center."""
    global _INSTALLED

    with _INSTALL_LOCK:
        if _INSTALLED:
            return True
        if vendor_module is None:
            from app.plugins.view_report import plugin as vendor_module

        plugin_class = getattr(vendor_module, "ViewReportPlugin", None)
        original = getattr(plugin_class, "get_config_schema", None)
        if plugin_class is None or not callable(original):
            logger.error(
                "[EP-PLUGIN-CENTER] install_failed reason=schema_method_missing"
            )
            return False
        if getattr(original, "_ep_plugin_center_speed_patch", False):
            return True

        state_lock = threading.RLock()
        refresh_lock = threading.Lock()
        cached_schema: list[dict[str, Any]] | None = None
        cached_at = 0.0
        refreshing = False

        def initial_schema() -> list[dict[str, Any]]:
            options = _library_options(_cached_libraries(vendor_module))
            return _static_schema(options)

        def schedule_refresh(context: Any) -> None:
            nonlocal refreshing

            def refresh() -> None:
                nonlocal cached_schema, cached_at, refreshing
                if not refresh_lock.acquire(blocking=False):
                    return
                try:
                    schema = original(context)
                    if isinstance(schema, list) and schema:
                        with state_lock:
                            cached_schema = copy.deepcopy(schema)
                            cached_at = monotonic()
                except Exception as exc:
                    logger.warning(
                        "[EP-PLUGIN-CENTER] schema_refresh_failed error=%s",
                        type(exc).__name__,
                    )
                finally:
                    with state_lock:
                        refreshing = False
                    refresh_lock.release()

            with state_lock:
                if refreshing:
                    return
                refreshing = True
            try:
                if background_runner is not None:
                    background_runner(refresh)
                else:
                    threading.Thread(
                        target=refresh,
                        name="ep-plugin-center-schema",
                        daemon=True,
                    ).start()
            except Exception:
                with state_lock:
                    refreshing = False
                logger.exception("[EP-PLUGIN-CENTER] refresh_schedule_failed")

        def cached_get_config_schema(self: Any) -> list[dict[str, Any]]:
            nonlocal cached_schema, cached_at

            now = monotonic()
            with state_lock:
                schema = copy.deepcopy(cached_schema) if cached_schema is not None else None
                fresh = bool(schema) and now - cached_at < SCHEMA_CACHE_TTL_SECONDS
            if schema:
                if not fresh:
                    schedule_refresh(self)
                return schema

            schema = initial_schema()
            with state_lock:
                cached_schema = copy.deepcopy(schema)
                cached_at = now
            schedule_refresh(self)
            return schema

        cached_get_config_schema._ep_plugin_center_speed_patch = True
        cached_get_config_schema._ep_plugin_center_original = original
        plugin_class.get_config_schema = cached_get_config_schema

        if app is not None:
            try:
                app.state.ep_plugin_center_speed_patch = "installed"
            except Exception:
                pass
        _INSTALLED = True
        logger.info(
            "[EP-PLUGIN-CENTER] installed schema_ttl=%s",
            SCHEMA_CACHE_TTL_SECONDS,
        )
        return True


__all__ = [
    "SCHEMA_CACHE_TTL_SECONDS",
    "install_plugin_center_speed_patch",
]
