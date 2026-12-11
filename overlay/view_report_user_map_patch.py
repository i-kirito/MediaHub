"""Keep view-report usernames stable during transient Emby failures.

The vendor report plugin fetches ``/emby/Users`` with a single three-second
request.  When that request times out, it returns an empty map and renders the
first eight characters of every Emby user ID.  This patch retries the request,
keeps the last good map, and uses read-only local history as a final fallback.
"""

from __future__ import annotations

import logging
import re
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import requests

from .plugin_center_speed_patch import install_plugin_center_speed_patch


logger = logging.getLogger(__name__)

DEFAULT_TIMEOUTS = (3.0, 6.0)
DEFAULT_RETRY_DELAY_SECONDS = 0.2
DEFAULT_ITEM_PATH_LOOKBACK_DAYS = 45
ITEM_PATH_CACHE_TTL_SECONDS = 300.0
ITEM_PATH_RETRY_TTL_SECONDS = 30.0
_INSTALL_LOCK = threading.Lock()
_EMBY_ID_RE = re.compile(r"^[0-9a-fA-F]{16,64}$")

_SYSTEM_DB_QUERIES = (
    (
        "tg_user_bindings",
        "SELECT emby_user_id, emby_username "
        "FROM tg_user_bindings ORDER BY bound_at DESC",
    ),
    (
        "point_logs",
        "SELECT user_id, username FROM point_logs ORDER BY id DESC",
    ),
    (
        "msg_conversations",
        "SELECT user_id, username FROM msg_conversations ORDER BY id DESC",
    ),
    (
        "audit_logs",
        "SELECT user_id, user_name FROM audit_logs ORDER BY id DESC",
    ),
    (
        "request_users",
        "SELECT user_id, username FROM request_users ORDER BY id DESC",
    ),
    (
        "frontend_events",
        "SELECT user_id, username FROM frontend_events ORDER BY last_seen DESC",
    ),
    (
        "media_feedback",
        "SELECT user_id, username FROM media_feedback ORDER BY id DESC",
    ),
    (
        "tg_reg_logs",
        "SELECT emby_user_id, emby_username "
        "FROM tg_reg_logs ORDER BY id DESC",
    ),
)


def _clean_user_map(payload: Any) -> dict[str, str]:
    if isinstance(payload, Mapping):
        payload = payload.get("Items", payload.get("items", []))
    if not isinstance(payload, Sequence) or isinstance(
        payload, (str, bytes, bytearray)
    ):
        return {}

    users: dict[str, str] = {}
    for item in payload:
        if not isinstance(item, Mapping):
            continue
        user_id = str(item.get("Id", item.get("id")) or "").strip()
        username = str(item.get("Name", item.get("name")) or "").strip()
        if user_id and username:
            users[user_id] = username
    return users


def _safe_cached_map(value: Any) -> dict[str, str]:
    if not isinstance(value, Mapping):
        return {}
    return {
        str(user_id).strip(): str(username).strip()
        for user_id, username in value.items()
        if str(user_id).strip() and str(username).strip()
    }


def _add_rows(
    result: dict[str, str],
    rows: Sequence[Sequence[Any]],
) -> None:
    for row in rows:
        if len(row) < 2:
            continue
        user_id = str(row[0] or "").strip()
        username = str(row[1] or "").strip()
        if not _EMBY_ID_RE.fullmatch(user_id) or not username:
            continue
        result.setdefault(user_id, username)


def _open_read_only(path: str) -> sqlite3.Connection:
    connection = sqlite3.connect(
        f"file:{path}?mode=ro",
        uri=True,
        timeout=1.0,
    )
    connection.execute("PRAGMA query_only = ON")
    return connection


def _load_local_user_map(
    *,
    system_db_path: str | None,
    reporting_db_path: str | None,
) -> dict[str, str]:
    users: dict[str, str] = {}

    if system_db_path:
        try:
            with _open_read_only(system_db_path) as connection:
                for table, query in _SYSTEM_DB_QUERIES:
                    try:
                        _add_rows(users, connection.execute(query).fetchall())
                    except sqlite3.Error as exc:
                        logger.debug(
                            "[EP-REPORT-USERS] local_source_skipped "
                            "table=%s error=%s",
                            table,
                            type(exc).__name__,
                        )
        except sqlite3.Error as exc:
            logger.warning(
                "[EP-REPORT-USERS] system_db_fallback_failed error=%s",
                type(exc).__name__,
            )

    if reporting_db_path and reporting_db_path != system_db_path:
        try:
            with _open_read_only(reporting_db_path) as connection:
                rows = connection.execute(
                    "SELECT UserId, UserName FROM UserList"
                ).fetchall()
                _add_rows(users, rows)
        except sqlite3.Error as exc:
            logger.debug(
                "[EP-REPORT-USERS] reporting_db_fallback_skipped error=%s",
                type(exc).__name__,
            )

    return users


def _library_id_for_path(item_path: Any, libraries: Any) -> str | None:
    path = str(item_path or "").replace("\\", "/").strip()
    if not path or not isinstance(libraries, Sequence):
        return None

    matches: list[tuple[int, str]] = []
    for library in libraries:
        if not isinstance(library, Mapping):
            continue
        library_id = str(library.get("id") or "").strip()
        locations = library.get("locations") or []
        if not library_id or not isinstance(locations, Sequence) or isinstance(
            locations, (str, bytes, bytearray)
        ):
            continue
        for value in locations:
            location = str(value or "").replace("\\", "/").strip().rstrip("/")
            if not location:
                continue
            if path != location and not path.startswith(f"{location}/"):
                continue
            matches.append((len(location), library_id))

    if not matches:
        return None
    longest = max(length for length, _ in matches)
    candidates = {library_id for length, library_id in matches if length == longest}
    return next(iter(candidates)) if len(candidates) == 1 else None


def _load_webhook_item_paths(
    *,
    system_db_path: str | None,
    lookback_days: int,
) -> dict[str, str]:
    if not system_db_path:
        return {}

    query = """
        SELECT
            json_extract(payload, '$.Item.Id') AS item_id,
            json_extract(payload, '$.Item.Path') AS item_path
        FROM webhook_events
        WHERE received_at >= datetime('now', ?)
          AND event_name IN ('playback.start', 'playback.stop', 'library.new')
          AND json_extract(payload, '$.Item.Id') IS NOT NULL
          AND json_extract(payload, '$.Item.Path') IS NOT NULL
        ORDER BY received_at ASC
    """
    result: dict[str, str] = {}
    try:
        with _open_read_only(system_db_path) as connection:
            rows = connection.execute(
                query,
                (f"-{max(1, int(lookback_days))} days",),
            ).fetchall()
            for item_id, item_path in rows:
                item_id_text = str(item_id or "").strip()
                item_path_text = str(item_path or "").strip()
                if item_id_text and item_path_text:
                    result[item_id_text] = item_path_text
    except sqlite3.Error as exc:
        logger.debug(
            "[EP-REPORT-LIBRARY] webhook_history_skipped error=%s",
            type(exc).__name__,
        )
    return result


def _install_item_library_fallback(
    plugin_class: Any,
    *,
    system_db_path: str | None,
) -> bool:
    current = getattr(plugin_class, "_get_item_library", None)
    if not callable(current):
        logger.error(
            "[EP-REPORT-LIBRARY] install_failed reason=vendor_method_missing"
        )
        return False
    if getattr(current, "_ep_report_item_library_patch", False):
        return True

    refresh_lock = threading.RLock()
    cache: dict[str, str] = {}
    loaded_at = 0.0
    attempted_at = 0.0

    def item_paths() -> dict[str, str]:
        nonlocal cache, loaded_at, attempted_at
        now = time.monotonic()
        if loaded_at and now - loaded_at < ITEM_PATH_CACHE_TTL_SECONDS:
            return cache
        if attempted_at and now - attempted_at < ITEM_PATH_RETRY_TTL_SECONDS:
            return cache

        with refresh_lock:
            now = time.monotonic()
            if loaded_at and now - loaded_at < ITEM_PATH_CACHE_TTL_SECONDS:
                return cache
            if attempted_at and now - attempted_at < ITEM_PATH_RETRY_TTL_SECONDS:
                return cache
            attempted_at = now
            refreshed = _load_webhook_item_paths(
                system_db_path=system_db_path,
                lookback_days=DEFAULT_ITEM_PATH_LOOKBACK_DAYS,
            )
            if refreshed:
                cache = refreshed
                loaded_at = now
                logger.info(
                    "[EP-REPORT-LIBRARY] webhook_history_ready items=%d",
                    len(cache),
                )
            return cache

    def resilient_get_item_library(
        self: Any,
        item_id: Any,
        libraries: Any,
    ) -> str | None:
        item_id_text = str(item_id or "").strip()
        if item_id_text:
            recorded_path = item_paths().get(item_id_text)
            library_id = _library_id_for_path(recorded_path, libraries)
            if library_id:
                return library_id
        return current(self, item_id, libraries)

    resilient_get_item_library._ep_report_item_library_patch = True  # type: ignore[attr-defined]
    resilient_get_item_library._ep_report_item_library_original = current  # type: ignore[attr-defined]
    plugin_class._get_item_library = resilient_get_item_library
    return True


def _fetch_emby_user_map(
    vendor_module: Any,
    *,
    request_get: Callable[..., Any],
    timeouts: Sequence[float],
    retry_delay_seconds: float,
) -> tuple[dict[str, str], str | None]:
    key = vendor_module.cfg.get("emby_api_key")
    host = str(vendor_module.cfg.get("emby_host") or "").strip().rstrip("/")
    if not key or not host:
        return {}, "config_missing"

    try:
        from app.core.media_adapter import get_emby_auth_headers
    except Exception:
        return {}, "auth_headers_unavailable"

    last_error = "empty_response"
    for attempt, timeout in enumerate(timeouts, start=1):
        response = None
        try:
            response = request_get(
                f"{host}/emby/Users",
                headers=get_emby_auth_headers(),
                timeout=float(timeout),
            )
            if getattr(response, "status_code", None) != 200:
                last_error = f"http_{getattr(response, 'status_code', 'unknown')}"
                continue
            users = _clean_user_map(response.json())
            if users:
                return users, None
            last_error = "empty_response"
        except Exception as exc:
            last_error = type(exc).__name__
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                close()

        if attempt < len(timeouts) and retry_delay_seconds > 0:
            time.sleep(retry_delay_seconds)

    return {}, last_error


def install_view_report_user_map_patch(
    app: Any | None = None,
    *,
    vendor_module: Any | None = None,
    request_get: Callable[..., Any] | None = None,
    timeouts: Sequence[float] = DEFAULT_TIMEOUTS,
    retry_delay_seconds: float = DEFAULT_RETRY_DELAY_SECONDS,
    system_db_path: str | None = None,
    reporting_db_path: str | None = None,
) -> bool:
    """Replace the vendor report user-map lookup with a resilient version."""

    selected_timeouts = tuple(float(value) for value in timeouts if value > 0)
    if not selected_timeouts:
        raise ValueError("at least one positive timeout is required")

    with _INSTALL_LOCK:
        if vendor_module is None:
            from app.plugins.view_report import plugin as vendor_module

        plugin_class = getattr(vendor_module, "ViewReportPlugin", None)
        current = getattr(plugin_class, "_get_user_map", None)
        if plugin_class is None or not callable(current):
            logger.error(
                "[EP-REPORT-USERS] install_failed reason=vendor_method_missing"
            )
            return False

        try:
            schema_speed = install_plugin_center_speed_patch(
                app,
                vendor_module=vendor_module,
            )
        except Exception:
            schema_speed = False
            logger.exception("[EP-PLUGIN-CENTER] install_failed")

        if getattr(current, "_ep_report_user_map_patch", False):
            if app is not None:
                app.state.ep_view_report_user_map_patch = "installed"
                app.state.ep_plugin_center_speed_patch = (
                    "installed" if schema_speed else "failed"
                )
            return True

        if system_db_path is None or reporting_db_path is None:
            try:
                from app.core import database
            except Exception:
                database = None
            if system_db_path is None:
                system_db_path = str(
                    getattr(database, "SYSTEM_DB_PATH", "") or ""
                )
            if reporting_db_path is None:
                reporting_db_path = str(
                    getattr(database, "DB_PATH", "") or ""
                )

        selected_get = request_get or requests.get
        refresh_lock = threading.RLock()
        last_good = _safe_cached_map(
            getattr(vendor_module, "_user_map_cache", {})
        )

        def resilient_get_user_map(self: Any) -> dict[str, str]:
            nonlocal last_good

            now = time.time()
            cached = _safe_cached_map(
                getattr(vendor_module, "_user_map_cache", {})
            )
            cached_at = getattr(vendor_module, "_user_map_cache_time", None)
            ttl = float(
                getattr(vendor_module, "USER_MAP_CACHE_TTL", 300) or 300
            )
            if cached and cached_at and now - float(cached_at) < ttl:
                last_good = cached
                return dict(cached)

            with refresh_lock:
                now = time.time()
                cached = _safe_cached_map(
                    getattr(vendor_module, "_user_map_cache", {})
                )
                cached_at = getattr(
                    vendor_module, "_user_map_cache_time", None
                )
                if cached and cached_at and now - float(cached_at) < ttl:
                    last_good = cached
                    return dict(cached)

                users, error = _fetch_emby_user_map(
                    vendor_module,
                    request_get=selected_get,
                    timeouts=selected_timeouts,
                    retry_delay_seconds=retry_delay_seconds,
                )
                if users:
                    vendor_module._user_map_cache = dict(users)
                    vendor_module._user_map_cache_time = now
                    last_good = dict(users)
                    logger.info(
                        "[EP-REPORT-USERS] emby_map_ready users=%d",
                        len(users),
                    )
                    return users

                fallback = dict(last_good or cached)
                local_users = _load_local_user_map(
                    system_db_path=system_db_path,
                    reporting_db_path=reporting_db_path,
                )
                for user_id, username in local_users.items():
                    fallback.setdefault(user_id, username)

                if fallback:
                    vendor_module._user_map_cache = dict(fallback)
                    vendor_module._user_map_cache_time = now
                    last_good = dict(fallback)
                    logger.warning(
                        "[EP-REPORT-USERS] emby_map_degraded "
                        "error=%s users=%d",
                        error or "unknown",
                        len(fallback),
                    )
                    return fallback

                logger.error(
                    "[EP-REPORT-USERS] emby_map_unavailable error=%s",
                    error or "unknown",
                )
                return {}

        resilient_get_user_map._ep_report_user_map_patch = True
        resilient_get_user_map._ep_report_user_map_original = current
        plugin_class._get_user_map = resilient_get_user_map

        try:
            library_fallback = _install_item_library_fallback(
                plugin_class,
                system_db_path=system_db_path,
            )
        except Exception:
            library_fallback = False
            logger.exception("[EP-REPORT-LIBRARY] install_failed")

        if app is not None:
            app.state.ep_view_report_user_map_patch = "installed"
            app.state.ep_view_report_library_fallback_patch = (
                "installed" if library_fallback else "failed"
            )
            app.state.ep_plugin_center_speed_patch = (
                "installed" if schema_speed else "failed"
            )

        logger.info(
            "[EP-REPORT-USERS] installed attempts=%d local_fallback=%s "
            "library_history_fallback=%s",
            len(selected_timeouts),
            bool(system_db_path or reporting_db_path),
            library_fallback,
        )
        return True


__all__ = [
    "install_view_report_user_map_patch",
]
