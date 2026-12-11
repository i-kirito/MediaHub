"""Reliability fixes for the vendor Telegram notification pipeline.

The vendor service is bytecode-only, so the fixes are installed at import
time instead of modifying its ``.pyc`` files. This patch keeps one worker per
service, publishes from the original webhook item instead of waiting on slow
Emby enrichment calls, and verifies Telegram delivery before logging success.
"""

from __future__ import annotations

import datetime as dt
import json
import logging
import os
import re
import sqlite3
import threading
import time
from collections import defaultdict
from collections.abc import Mapping
from functools import wraps
from importlib import import_module
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator


logger = logging.getLogger("uvicorn")
_PREFIX = "[EP-NOTIFY]"
_QUIET_SECONDS = 120.0
try:
    _EPISODE_QUIET_SECONDS = max(
        _QUIET_SECONDS,
        min(
            15 * 60.0,
            float(os.getenv("EP_LIBRARY_NOTIFY_EPISODE_QUIET_SECONDS", "300")),
        ),
    )
except (TypeError, ValueError):
    _EPISODE_QUIET_SECONDS = 300.0
_MAX_WAIT_SECONDS = 600.0
_MAX_RETRIES = 3
_SEND_ATTEMPTS = 3
_SEND_TIMEOUT_SECONDS = 20
_RETRYABLE_STATUS = {408, 425, 429, 500, 502, 503, 504}
try:
    _DELETE_AFTER_SECONDS = max(
        0,
        min(
            48 * 60 * 60,
            int(os.getenv("EP_LIBRARY_NOTIFY_DELETE_AFTER_SECONDS", "1800")),
        ),
    )
except (TypeError, ValueError):
    _DELETE_AFTER_SECONDS = 1800
_DELETE_DB_PATH = Path(
    os.getenv(
        "EP_LIBRARY_NOTIFY_DELETE_DB_PATH",
        "/workspace/data/ep_library_notification_deletes.sqlite3",
    )
)
_DELETE_POLL_SECONDS = 15.0
_DELETE_MAX_ATTEMPTS = 6
_DELETE_DB_LOCK = threading.Lock()
_DELETE_WORKER_LOCK = threading.Lock()
_DELETE_WAKE = threading.Event()
_DELETE_WORKER_STARTED = False
_LIBRARY_NOTIFY_ROUTE_PATH = "/api/bot/library-notify/libraries"
_LIBRARY_NOTIFY_CONFIG_KEY = "library_notify_mosaic_library_ids"
_LEGACY_LIBRARY_NOTIFY_CONFIG_KEY = "library_notify_excluded_library_ids"
_LIBRARY_NOTIFY_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,256}$")
_MAX_LIBRARY_NOTIFY_MOSAIC_LIBRARIES = 250
_LIBRARY_NOTIFY_CONTEXT = threading.local()
_LIBRARY_NOTIFY_REQUESTS_PROXY_LOCK = threading.RLock()
_REPORT_NOTIFY_CONTEXT = threading.local()
_BEIJING_TIMEZONE = dt.timezone(dt.timedelta(hours=8), "Asia/Shanghai")
_DELETE_TOKEN_KEYS = {"tg_bot_token", "tg_user_bot_token"}


class LibraryNotifyExcludedLibraryIdsPayload(BaseModel):
    """Validate the TG ingress notification mosaic list.

    ``excluded_library_ids`` remains the wire field for compatibility with the
    first UI revision.  The values are now used to add a Telegram spoiler
    overlay, never to suppress delivery.
    """

    model_config = ConfigDict(extra="forbid")

    excluded_library_ids: list[str] = Field(default_factory=list)
    mosaic_library_ids: list[str] | None = None

    @field_validator("excluded_library_ids", mode="before")
    @classmethod
    def normalize_ids(cls, value: Any) -> list[str]:
        return normalize_library_notify_ids(value)

    @field_validator("mosaic_library_ids", mode="before")
    @classmethod
    def normalize_mosaic_ids(cls, value: Any) -> list[str] | None:
        if value is None:
            return None
        return normalize_library_notify_ids(value)


def normalize_library_notify_ids(value: Any) -> list[str]:
    """Validate and stably deduplicate ingress notification library IDs."""

    raw_values: Any = value
    if isinstance(raw_values, str):
        try:
            raw_values = json.loads(raw_values)
        except (TypeError, ValueError, json.JSONDecodeError):
            raw_values = []
    if raw_values is None:
        return []
    if not isinstance(raw_values, (list, tuple, set, frozenset)):
        raise ValueError("媒体库选择格式无效")

    values: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        candidate = str(raw or "").strip()
        if not _LIBRARY_NOTIFY_ID_RE.fullmatch(candidate):
            raise ValueError("媒体库标识无效")
        if candidate in seen:
            continue
        seen.add(candidate)
        values.append(candidate)
        if len(values) > _MAX_LIBRARY_NOTIFY_MOSAIC_LIBRARIES:
            raise ValueError("最多可设置 250 个媒体库")
    return values


def _thread_alive(thread: Any) -> bool:
    try:
        return bool(thread and thread.is_alive())
    except Exception:
        return False


def _instance_lock(instance: Any, name: str) -> threading.Lock:
    lock = getattr(instance, name, None)
    if lock is None:
        lock = threading.Lock()
        setattr(instance, name, lock)
    return lock


def _library_notify_mosaic_ids(cfg: Any) -> set[str]:
    """Read the independent TG-only ingress notification mosaic list.

    The legacy exclusion key is read only when the new key has not been
    persisted yet, allowing an existing deployment to migrate without losing
    the administrator's selections.
    """

    try:
        raw = cfg.get(_LIBRARY_NOTIFY_CONFIG_KEY, None)
    except Exception:
        raw = None
    if raw in (None, ""):
        try:
            raw = cfg.get(_LEGACY_LIBRARY_NOTIFY_CONFIG_KEY, [])
        except Exception:
            raw = []
    try:
        return set(normalize_library_notify_ids(raw))
    except (ValueError, TypeError):
        logger.warning("%s invalid_library_notify_mosaic_ignored", _PREFIX)
        return set()


def _save_library_notify_mosaic_ids(cfg: Any, ids: Any) -> list[str]:
    normalized = normalize_library_notify_ids(ids)
    setter = getattr(cfg, "set", None)
    if not callable(setter):
        raise RuntimeError("机器人配置存储不可用")
    setter(_LIBRARY_NOTIFY_CONFIG_KEY, normalized)
    # Clear the old suppressing key when it exists so a rollback to an older
    # overlay cannot silently drop these notifications again.
    try:
        legacy = cfg.get(_LEGACY_LIBRARY_NOTIFY_CONFIG_KEY, None)
    except Exception:
        legacy = None
    if legacy not in (None, "", [], (), {}):
        setter(_LEGACY_LIBRARY_NOTIFY_CONFIG_KEY, [])
    return normalized


# Compatibility aliases for callers/tests from the first implementation.
def _library_notify_excluded_ids(cfg: Any) -> set[str]:
    return _library_notify_mosaic_ids(cfg)


def _save_library_notify_excluded_ids(cfg: Any, ids: Any) -> list[str]:
    return _save_library_notify_mosaic_ids(cfg, ids)


def _library_event_item(data: Any, event_type: str) -> dict[str, Any]:
    """Build an Emby-like item for the shared virtual-library resolver."""

    if not isinstance(data, Mapping):
        return {}
    if event_type == "episode":
        episodes = data.get("episodes")
        first_episode = (
            dict(episodes[0])
            if isinstance(episodes, (list, tuple))
            and episodes
            and isinstance(episodes[0], Mapping)
            else {}
        )
        series_info = (
            dict(data.get("series_info"))
            if isinstance(data.get("series_info"), Mapping)
            else {}
        )
        # Episode paths/IDs are more precise, while series metadata often
        # carries the library ID or location when the webhook omits it.
        merged = dict(series_info)
        merged.update({key: value for key, value in first_episode.items() if value is not None})
        if not merged.get("Id"):
            merged["Id"] = data.get("series_id") or ""
        return merged
    return dict(data)


def _resolve_library_for_event(data: Any, event_type: str) -> str | None:
    """Resolve one webhook event to an Emby virtual-library ID.

    Resolution is deliberately best-effort and fail-open: an Emby outage must
    not suppress a notification that cannot be confidently attributed.
    """

    item = _library_event_item(data, event_type)
    if not item:
        return None
    try:
        from .playback_library_filter_patch import _runtime_resolver

        return _runtime_resolver().resolve({"Item": item})
    except Exception as exc:
        logger.warning(
            "%s library_notify_resolve_failed event=%s error=%s",
            _PREFIX,
            event_type,
            type(exc).__name__,
        )
        return None


def _library_notify_context_masked() -> bool:
    return bool(getattr(_LIBRARY_NOTIFY_CONTEXT, "masked", False))


def _library_notify_context_suppressed() -> bool:
    """Return the legacy suppression flag without conflating it with masking."""

    return bool(getattr(_LIBRARY_NOTIFY_CONTEXT, "suppressed", False))


def _add_telegram_spoiler(
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Add Telegram's spoiler field without mutating a caller-owned payload."""

    call_args = args
    call_kwargs = dict(kwargs)
    if "data" in call_kwargs:
        data: Any = call_kwargs["data"]
        if isinstance(data, Mapping):
            data = dict(data)
            data["has_spoiler"] = "true"
            call_kwargs["data"] = data
        return call_args, call_kwargs

    # The vendor's bytecode passes ``data`` positionally to both its session
    # and module-level requests clients.
    if call_args and isinstance(call_args[0], Mapping):
        call_args = (dict(call_args[0]), *call_args[1:])
        call_args[0]["has_spoiler"] = "true"
    return call_args, call_kwargs


class _SpoilerTelegramSessionProxy:
    """Add Telegram's native spoiler flag only for the current library event."""

    def __init__(self, session: Any) -> None:
        self._session = session

    def post(self, url: Any, *args: Any, **kwargs: Any) -> Any:
        if (
            _library_notify_context_masked()
            and str(url or "").rstrip("/").endswith("/sendPhoto")
        ):
            args, kwargs = _add_telegram_spoiler(args, kwargs)
        return self._session.post(url, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)


class _SpoilerRequestsProxy:
    """Proxy the vendor module's requests object while preserving all methods."""

    def __init__(self, requests_module: Any) -> None:
        self._requests_module = requests_module

    def post(self, url: Any, *args: Any, **kwargs: Any) -> Any:
        if (
            _library_notify_context_masked()
            and str(url or "").rstrip("/").endswith("/sendPhoto")
        ):
            args, kwargs = _add_telegram_spoiler(args, kwargs)
        return self._requests_module.post(url, *args, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._requests_module, name)


def _run_library_handler_with_filter(
    handler: Any,
    data: Any,
    event_type: str,
    *args: Any,
    config: Any | None = None,
    **kwargs: Any,
) -> Any:
    """Run a vendor handler while carrying a TG-only mosaic context."""

    previous_masked = getattr(_LIBRARY_NOTIFY_CONTEXT, "masked", False)
    previous_suppressed = getattr(_LIBRARY_NOTIFY_CONTEXT, "suppressed", False)
    previous_library = getattr(_LIBRARY_NOTIFY_CONTEXT, "library_id", None)
    previous_photo_marker = getattr(
        _LIBRARY_NOTIFY_CONTEXT,
        "mosaic_enabled",
        False,
    )
    mosaic_ids = _library_notify_mosaic_ids(
        config if config is not None else _notification_cfg()
    )
    library_id = _resolve_library_for_event(data, event_type) if mosaic_ids else None
    masked = bool(library_id and library_id in mosaic_ids)
    _LIBRARY_NOTIFY_CONTEXT.masked = masked
    # Keep the legacy flag false: old suppression-aware branches must never
    # turn a selected-library event into a dropped notification.
    _LIBRARY_NOTIFY_CONTEXT.suppressed = False
    _LIBRARY_NOTIFY_CONTEXT.library_id = library_id
    _LIBRARY_NOTIFY_CONTEXT.mosaic_enabled = masked
    try:
        if masked:
            logger.info(
                "%s telegram_library_notification_mosaic event=%s library=%s",
                _PREFIX,
                event_type,
                library_id,
            )
        return handler(data, *args, **kwargs)
    finally:
        _LIBRARY_NOTIFY_CONTEXT.masked = previous_masked
        _LIBRARY_NOTIFY_CONTEXT.suppressed = previous_suppressed
        _LIBRARY_NOTIFY_CONTEXT.library_id = previous_library
        _LIBRARY_NOTIFY_CONTEXT.mosaic_enabled = previous_photo_marker


def _notification_cfg() -> Any:
    try:
        from app.core.config import cfg

        return cfg
    except Exception:
        return None


def _channel_configs(raw: Any) -> list[dict[str, Any]]:
    if isinstance(raw, str):
        try:
            raw = json.loads(raw) if raw.strip() else []
        except (TypeError, ValueError, json.JSONDecodeError):
            return []
    if not isinstance(raw, list):
        return []
    return [dict(item) for item in raw if isinstance(item, Mapping)]


def matching_channel_configs(raw: Any, item_type: Any) -> list[dict[str, Any]]:
    """Return enabled channels whose configured media types include the item."""

    media_type = {
        "movie": "movie",
        "series": "series",
        "season": "series",
        "episode": "episode",
    }.get(str(item_type or "").strip().lower(), "")

    result: list[dict[str, Any]] = []
    for channel in _channel_configs(raw):
        if not bool(channel.get("enabled", True)):
            continue
        allowed = channel.get("notify_types", ["movie", "series", "episode"])
        if isinstance(allowed, str):
            allowed = [
                part.strip().lower()
                for part in allowed.replace("，", ",").split(",")
                if part.strip()
            ]
        elif isinstance(allowed, (list, tuple, set)):
            allowed = [str(part).strip().lower() for part in allowed]
        else:
            allowed = []
        if media_type and media_type not in allowed:
            continue
        if str(channel.get("chat_id") or "").strip():
            result.append(channel)
    return result


def _dedupe_items(items: Any) -> list[dict[str, Any]]:
    unique: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for raw_item in items if isinstance(items, (list, tuple)) else []:
        if not isinstance(raw_item, Mapping):
            continue
        item = dict(raw_item)
        item_id = str(item.get("Id") or "").strip()
        if item_id and item_id in seen_ids:
            continue
        if item_id:
            seen_ids.add(item_id)
        unique.append(item)
    return unique


def _quiet_seconds_for_items(items: Any) -> float:
    """Give split episode imports a longer settle window than single items."""

    has_episode = any(
        isinstance(item, Mapping)
        and str(item.get("Type") or "").strip().lower() == "episode"
        for item in (items if isinstance(items, (list, tuple)) else [])
    )
    return _EPISODE_QUIET_SECONDS if has_episode else _QUIET_SECONDS


def _series_info_from_group(
    series_id: Any,
    group_items: list[dict[str, Any]],
) -> dict[str, Any]:
    series_item = next(
        (
            item
            for item in group_items
            if str(item.get("Type") or "").strip().lower() == "series"
        ),
        None,
    )
    source = series_item or (group_items[0] if group_items else {})
    info = dict(series_item or {})
    info.setdefault("Id", str(series_id or source.get("SeriesId") or source.get("Id") or ""))
    info.setdefault("Name", source.get("SeriesName") or source.get("Name") or "未知剧集")
    for key in (
        "ProductionYear",
        "CommunityRating",
        "Overview",
        "ServerId",
        "ImageTags",
        "BackdropImageTags",
    ):
        if info.get(key) is None and source.get(key) is not None:
            info[key] = source.get(key)

    provider_ids = (
        info.get("ProviderIds")
        or source.get("SeriesProviderIds")
        or {}
    )
    if isinstance(provider_ids, Mapping):
        info["ProviderIds"] = dict(provider_ids)
    return info


def _publish_episode_from_webhook(
    module: Any,
    daemon: Any,
    series_id: Any,
    group_items: Any,
) -> bool:
    items = _dedupe_items(group_items)
    episodes = [
        item
        for item in items
        if str(item.get("Type") or "").strip().lower() == "episode"
    ]
    if not episodes:
        return False

    from overlay.library_metadata import enrich, remember_quality, install_quality
    info = enrich(module.cfg, _series_info_from_group(series_id, items))
    episodes[0] = enrich(module.cfg, episodes[0], probe=True)
    remember_quality(episodes[0], series_id)
    install_quality(module)
    if not info.get("CommunityRating"): info["CommunityRating"] = "暂无评分"
    module.bus.publish(
        "notify.library.new_episode",
        {
            "series_id": str(series_id),
            "episodes": episodes,
            "series_info": info,
        },
    )
    logger.info(
        "%s publish_done event=episode series=%s count=%d source=webhook",
        _PREFIX,
        series_id,
        len(episodes),
    )

    # Keep the vendor request-completion behavior after the notification has
    # already been published. The runtime overlay makes this call asynchronous.
    provider_ids = info.get("ProviderIds")
    tmdb_id = provider_ids.get("Tmdb") if isinstance(provider_ids, Mapping) else None
    if tmdb_id:
        seasons = {
            item.get("ParentIndexNumber")
            for item in episodes
            if item.get("ParentIndexNumber") is not None
        }
        for season in seasons or {None}:
            try:
                daemon._auto_finish_request(tmdb_id, season=season)
            except Exception:
                logger.exception(
                    "%s request_side_effect_failed series=%s",
                    _PREFIX,
                    series_id,
                )
    return True


def _publish_single_from_webhook(module: Any, daemon: Any, item: Any) -> bool:
    if not isinstance(item, Mapping):
        return False
    from overlay.library_metadata import enrich, remember_quality, install_quality
    payload = enrich(module.cfg, item, probe=True)
    remember_quality(payload)
    install_quality(module)
    if not payload.get("CommunityRating"): payload["CommunityRating"] = "暂无评分"
    module.bus.publish("notify.library.new_item", payload)
    logger.info(
        "%s publish_done event=item item=%s type=%s source=webhook",
        _PREFIX,
        payload.get("Id"),
        payload.get("Type"),
    )
    provider_ids = payload.get("ProviderIds")
    tmdb_id = provider_ids.get("Tmdb") if isinstance(provider_ids, Mapping) else None
    if tmdb_id:
        try:
            daemon._auto_finish_request(tmdb_id)
        except Exception:
            logger.exception(
                "%s request_side_effect_failed item=%s",
                _PREFIX,
                payload.get("Id"),
            )
    return True


def _response_payload(response: Any) -> dict[str, Any]:
    try:
        payload = response.json()
    except Exception:
        payload = {}
    return payload if isinstance(payload, dict) else {}


def _telegram_response_ok(response: Any) -> bool:
    return (
        int(getattr(response, "status_code", 0) or 0) == 200
        and _response_payload(response).get("ok") is True
    )


def _telegram_retry_after(response: Any) -> float:
    parameters = _response_payload(response).get("parameters")
    if not isinstance(parameters, Mapping):
        return 0.0
    try:
        return max(0.0, min(5.0, float(parameters.get("retry_after") or 0)))
    except (TypeError, ValueError):
        return 0.0


def _next_beijing_midnight_timestamp(now: dt.datetime | None = None) -> float:
    current = now or dt.datetime.now(_BEIJING_TIMEZONE)
    if current.tzinfo is None:
        current = current.replace(tzinfo=_BEIJING_TIMEZONE)
    else:
        current = current.astimezone(_BEIJING_TIMEZONE)
    next_date = current.date() + dt.timedelta(days=1)
    return dt.datetime.combine(
        next_date,
        dt.time.min,
        tzinfo=_BEIJING_TIMEZONE,
    ).timestamp()


def _report_delete_due_at() -> float | None:
    try:
        due_at = float(getattr(_REPORT_NOTIFY_CONTEXT, "due_at", 0.0) or 0.0)
    except (TypeError, ValueError):
        return None
    return due_at if due_at > 0 else None


def _report_context_active() -> bool:
    return _report_delete_due_at() is not None


def _schedule_context_message_delete(
    module: Any,
    chat_id: Any,
    message_id: Any,
    *,
    bot_token_key: str = "tg_bot_token",
) -> bool:
    due_at = _report_delete_due_at()
    if due_at is None:
        return _schedule_message_delete(module, chat_id, message_id)

    scheduled = getattr(_REPORT_NOTIFY_CONTEXT, "scheduled", None)
    if not isinstance(scheduled, set):
        scheduled = set()
        _REPORT_NOTIFY_CONTEXT.scheduled = scheduled
    try:
        message_key = (str(chat_id or "").strip(), int(message_id), bot_token_key)
    except (TypeError, ValueError):
        return False
    if (
        not message_key[0]
        or isinstance(message_id, bool)
        or message_key[1] <= 0
        or message_key in scheduled
    ):
        return False

    source = str(
        getattr(_REPORT_NOTIFY_CONTEXT, "source", None) or "view_report:report"
    )
    if not _schedule_message_delete(
        module,
        message_key[0],
        message_key[1],
        due_at=due_at,
        source=source,
        bot_token_key=bot_token_key,
    ):
        return False
    scheduled.add(message_key)
    return True


def _message_ids_from_result(result: Any) -> list[tuple[str, int]]:
    if not isinstance(result, (list, tuple)):
        return []
    values: list[tuple[str, int]] = []
    for entry in result:
        if not isinstance(entry, (list, tuple)) or len(entry) < 2:
            continue
        if isinstance(entry[1], bool):
            continue
        chat_id = str(entry[0] or "").strip()
        try:
            message_id = int(entry[1])
        except (TypeError, ValueError):
            continue
        if chat_id and message_id > 0:
            values.append((chat_id, message_id))
    return values


def _schedule_report_result_messages(module: Any, result: Any) -> None:
    for chat_id, message_id in _message_ids_from_result(result):
        _schedule_context_message_delete(module, chat_id, message_id)


class _ReportRequestsProxy:
    """Capture successful report group sends without storing bot tokens."""

    def __init__(self, requests_module: Any, module: Any) -> None:
        self._requests_module = requests_module
        self._module = module

    def post(self, url: Any, *args: Any, **kwargs: Any) -> Any:
        response = self._requests_module.post(url, *args, **kwargs)
        if (
            _report_context_active()
            and str(url or "").rstrip("/").endswith(("/sendPhoto", "/sendMessage"))
            and _telegram_response_ok(response)
        ):
            payload = _response_payload(response)
            result = payload.get("result")
            message_id = result.get("message_id") if isinstance(result, Mapping) else None
            data = kwargs.get("data")
            if data is None and args and isinstance(args[0], Mapping):
                data = args[0]
            chat_id = data.get("chat_id") if isinstance(data, Mapping) else None
            _schedule_context_message_delete(
                self._module,
                chat_id,
                message_id,
                bot_token_key="tg_user_bot_token",
            )
        return response

    def __getattr__(self, name: str) -> Any:
        return getattr(self._requests_module, name)


def _run_with_report_delete_context(
    handler: Any,
    report_type: Any,
    *args: Any,
    **kwargs: Any,
) -> Any:
    previous_due_at = getattr(_REPORT_NOTIFY_CONTEXT, "due_at", None)
    previous_source = getattr(_REPORT_NOTIFY_CONTEXT, "source", None)
    previous_scheduled = getattr(_REPORT_NOTIFY_CONTEXT, "scheduled", None)
    _REPORT_NOTIFY_CONTEXT.due_at = _next_beijing_midnight_timestamp()
    normalized_type = re.sub(
        r"[^a-z0-9_-]+",
        "",
        str(report_type or "report").strip().lower(),
    )
    _REPORT_NOTIFY_CONTEXT.source = f"view_report:{normalized_type or 'report'}"
    _REPORT_NOTIFY_CONTEXT.scheduled = set()
    try:
        return handler(report_type, *args, **kwargs)
    finally:
        for name, value in (
            ("due_at", previous_due_at),
            ("source", previous_source),
            ("scheduled", previous_scheduled),
        ):
            if value is None:
                try:
                    delattr(_REPORT_NOTIFY_CONTEXT, name)
                except AttributeError:
                    pass
            else:
                setattr(_REPORT_NOTIFY_CONTEXT, name, value)


def _notification_delivery_recorder(module: Any) -> Any | None:
    recorder = getattr(module, "record_notification_delivery", None)
    if callable(recorder):
        return recorder

    cached = getattr(module, "_ep_notification_delivery_recorder", None)
    if callable(cached):
        return cached
    if cached is False:
        return None

    try:
        service = import_module("app.services.notification_delivery_service")
        recorder = getattr(service, "record_notification_delivery", None)
    except Exception:
        recorder = None

    try:
        setattr(
            module,
            "_ep_notification_delivery_recorder",
            recorder if callable(recorder) else False,
        )
    except Exception:
        pass
    return recorder if callable(recorder) else None


def _record_channel_delivery(
    module: Any,
    *,
    chat_id: Any,
    message_type: str,
    status: str,
    content: Any,
    error: Any = "",
    response_code: Any = "",
    retry_payload: dict[str, Any] | None = None,
    source: str = "library_notify",
) -> None:
    recorder = _notification_delivery_recorder(module)
    if recorder is None:
        return
    try:
        recorder(
            channel="tg_admin_bot",
            target=chat_id,
            message_type=message_type,
            status=status,
            content=content,
            error=error,
            response_code=response_code,
            retry_payload=retry_payload if status == "failed" else None,
            source=str(source or "system")[:64],
        )
    except Exception as exc:
        logger.warning(
            "%s delivery_ledger_failed error=%s",
            _PREFIX,
            type(exc).__name__,
        )


def _open_delete_db() -> sqlite3.Connection:
    _DELETE_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(str(_DELETE_DB_PATH), timeout=5)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 5000")
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS library_notification_deletes (
            chat_id TEXT NOT NULL,
            message_id INTEGER NOT NULL,
            due_at REAL NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,
            last_error TEXT NOT NULL DEFAULT '',
            source TEXT NOT NULL DEFAULT 'library_notify',
            bot_token_key TEXT NOT NULL DEFAULT 'tg_bot_token',
            PRIMARY KEY (chat_id, message_id)
        )
        """
    )
    columns = {
        str(row[1])
        for row in connection.execute(
            "PRAGMA table_info(library_notification_deletes)"
        ).fetchall()
    }
    if "source" not in columns:
        connection.execute(
            "ALTER TABLE library_notification_deletes "
            "ADD COLUMN source TEXT NOT NULL DEFAULT 'library_notify'"
        )
    if "bot_token_key" not in columns:
        connection.execute(
            "ALTER TABLE library_notification_deletes "
            "ADD COLUMN bot_token_key TEXT NOT NULL DEFAULT 'tg_bot_token'"
        )
    connection.commit()
    return connection


def _schedule_message_delete(
    module: Any,
    chat_id: Any,
    message_id: Any,
    *,
    delay_seconds: float | None = None,
    due_at: float | None = None,
    source: str = "library_notify",
    bot_token_key: str = "tg_bot_token",
) -> bool:
    if not isinstance(message_id, int) or isinstance(message_id, bool):
        return False
    chat_id_text = str(chat_id or "").strip()
    if not chat_id_text:
        return False
    if bot_token_key not in _DELETE_TOKEN_KEYS:
        return False
    now = time.time()
    if due_at is not None:
        try:
            delete_at = float(due_at)
        except (TypeError, ValueError):
            return False
        delay = max(0.0, delete_at - now)
    else:
        delay = (
            float(_DELETE_AFTER_SECONDS)
            if delay_seconds is None
            else max(0.0, float(delay_seconds))
        )
        delete_at = now + delay
    if delay <= 0:
        return False

    source_text = str(source or "system")[:64]
    try:
        with _DELETE_DB_LOCK:
            connection = _open_delete_db()
            try:
                connection.execute(
                    """
                    INSERT INTO library_notification_deletes
                        (chat_id, message_id, due_at, attempts, last_error,
                         source, bot_token_key)
                    VALUES (?, ?, ?, 0, '', ?, ?)
                    ON CONFLICT(chat_id, message_id) DO UPDATE SET
                        due_at = excluded.due_at,
                        attempts = 0,
                        last_error = '',
                        source = excluded.source,
                        bot_token_key = excluded.bot_token_key
                    """,
                    (
                        chat_id_text,
                        message_id,
                        delete_at,
                        source_text,
                        bot_token_key,
                    ),
                )
                connection.commit()
            finally:
                connection.close()
        logger.info(
            "%s telegram_delete_scheduled message_id=%d delay=%ds source=%s",
            _PREFIX,
            message_id,
            int(delay),
            source_text,
        )
        _ensure_delete_worker(module)
        _DELETE_WAKE.set()
        return True
    except Exception as exc:
        logger.warning(
            "%s telegram_delete_schedule_failed message_id=%d error=%s",
            _PREFIX,
            message_id,
            type(exc).__name__,
        )
        return False


def _delete_telegram_message(
    module: Any,
    chat_id: str,
    message_id: int,
    bot_token_key: str = "tg_bot_token",
) -> tuple[str, str]:
    if bot_token_key not in _DELETE_TOKEN_KEYS:
        return "drop", "invalid_bot_token_key"
    token = str(module.cfg.get(bot_token_key) or "").strip()
    if not token:
        return "retry", "missing_token"

    proxy = str(module.cfg.get("proxy_url") or "").strip()
    proxies = {"http": proxy, "https": proxy} if proxy else None
    endpoint = f"https://api.telegram.org/bot{token}/deleteMessage"
    try:
        response = module.requests.post(
            endpoint,
            data={"chat_id": chat_id, "message_id": message_id},
            proxies=proxies,
            timeout=_SEND_TIMEOUT_SECONDS,
        )
    except Exception as exc:
        return "retry", type(exc).__name__

    if _telegram_response_ok(response):
        return "deleted", ""

    status = int(getattr(response, "status_code", 0) or 0)
    payload = _response_payload(response)
    description = str(payload.get("description") or "").strip()
    description_lower = description.lower()
    if status in {400, 401, 403, 404}:
        if (
            "message to delete not found" in description_lower
            or "message can't be deleted" in description_lower
            or "message identifier is not specified" in description_lower
            or status in {401, 403, 404}
        ):
            return "drop", description or f"http_{status}"
    if status in _RETRYABLE_STATUS:
        return "retry", description or f"http_{status}"
    return "drop", description or f"http_{status}"


def _load_due_deletes(now: float) -> list[dict[str, Any]]:
    with _DELETE_DB_LOCK:
        connection = _open_delete_db()
        try:
            rows = connection.execute(
                """
                SELECT chat_id, message_id, due_at, attempts,
                       source, bot_token_key
                FROM library_notification_deletes
                WHERE due_at <= ?
                ORDER BY due_at
                LIMIT 50
                """,
                (now,),
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            connection.close()


def _complete_message_delete(chat_id: str, message_id: int) -> None:
    with _DELETE_DB_LOCK:
        connection = _open_delete_db()
        try:
            connection.execute(
                """
                DELETE FROM library_notification_deletes
                WHERE chat_id = ? AND message_id = ?
                """,
                (chat_id, message_id),
            )
            connection.commit()
        finally:
            connection.close()


def _retry_message_delete(
    chat_id: str,
    message_id: int,
    attempts: int,
    error: str,
) -> None:
    delay = min(300.0, 15.0 * (2 ** max(0, attempts - 1)))
    with _DELETE_DB_LOCK:
        connection = _open_delete_db()
        try:
            connection.execute(
                """
                UPDATE library_notification_deletes
                SET due_at = ?, attempts = ?, last_error = ?
                WHERE chat_id = ? AND message_id = ?
                """,
                (
                    time.time() + delay,
                    attempts,
                    str(error or "")[:240],
                    chat_id,
                    message_id,
                ),
            )
            connection.commit()
        finally:
            connection.close()


def _delete_worker(module: Any) -> None:
    logger.info(
        "%s telegram_delete_worker_started ttl=%ds",
        _PREFIX,
        _DELETE_AFTER_SECONDS,
    )
    while True:
        try:
            rows = _load_due_deletes(time.time())
            if not rows:
                _DELETE_WAKE.wait(_DELETE_POLL_SECONDS)
                _DELETE_WAKE.clear()
                continue

            for row in rows:
                chat_id = str(row.get("chat_id") or "")
                message_id = int(row.get("message_id") or 0)
                attempts = int(row.get("attempts") or 0) + 1
                source = str(row.get("source") or "library_notify")
                bot_token_key = str(
                    row.get("bot_token_key") or "tg_bot_token"
                )
                result, error = _delete_telegram_message(
                    module,
                    chat_id,
                    message_id,
                    bot_token_key,
                )
                if result == "deleted":
                    _complete_message_delete(chat_id, message_id)
                    logger.info(
                        "%s telegram_delete_ok message_id=%d source=%s",
                        _PREFIX,
                        message_id,
                        source,
                    )
                elif result == "drop" or attempts >= _DELETE_MAX_ATTEMPTS:
                    _complete_message_delete(chat_id, message_id)
                    error_text = str(error or "unknown")
                    already_gone = any(
                        marker in error_text.lower()
                        for marker in (
                            "message to delete not found",
                            "message can't be deleted",
                            "message identifier is not specified",
                        )
                    )
                    log_method = logger.info if already_gone else logger.warning
                    log_method(
                        "%s %s message_id=%d attempts=%d error=%s source=%s",
                        _PREFIX,
                        "telegram_delete_already_gone"
                        if already_gone
                        else "telegram_delete_dropped",
                        message_id,
                        attempts,
                        error_text,
                        source,
                    )
                else:
                    _retry_message_delete(
                        chat_id,
                        message_id,
                        attempts,
                        error,
                    )
                    logger.warning(
                        "%s telegram_delete_retry message_id=%d "
                        "attempt=%d error=%s source=%s",
                        _PREFIX,
                        message_id,
                        attempts,
                        error or "unknown",
                        source,
                    )
        except Exception:
            logger.exception("%s telegram_delete_worker_error", _PREFIX)
            _DELETE_WAKE.wait(_DELETE_POLL_SECONDS)
            _DELETE_WAKE.clear()


def _ensure_delete_worker(module: Any) -> None:
    global _DELETE_WORKER_STARTED
    if _DELETE_AFTER_SECONDS <= 0 or _DELETE_WORKER_STARTED:
        return
    with _DELETE_WORKER_LOCK:
        if _DELETE_WORKER_STARTED:
            return
        worker = threading.Thread(
            target=_delete_worker,
            args=(module,),
            name="ep-library-notification-delete",
            daemon=True,
        )
        worker.start()
        _DELETE_WORKER_STARTED = True


def _send_channel_reliably(
    module: Any,
    chat_id: Any,
    photo_io: Any,
    caption: Any,
    keyboard: Any,
    *,
    source: str = "library_notify",
    schedule_delete: bool = True,
) -> bool:
    keyboard_json = (
        json.dumps(keyboard, ensure_ascii=False, separators=(",", ":"))
        if keyboard
        else None
    )
    caption_text = str(caption or "")
    is_file = hasattr(photo_io, "seek") and hasattr(photo_io, "read")
    is_bytes = isinstance(photo_io, (bytes, bytearray))
    is_url = isinstance(photo_io, str) and photo_io.strip().lower().startswith(
        ("http://", "https://")
    )
    initial_message_type = (
        "photo" if photo_io and (is_file or is_bytes or is_url) else "text"
    )
    retry_payload = {
        "channel": "tg_admin_bot",
        "target": str(chat_id or "").strip(),
        "text": caption_text,
        "parse_mode": "HTML",
        "reply_markup": keyboard,
    }

    token = str(module.cfg.get("tg_bot_token") or "").strip()
    if not token:
        logger.error("%s channel_send_failed reason=missing_token", _PREFIX)
        _record_channel_delivery(
            module,
            chat_id=chat_id,
            message_type=initial_message_type,
            status="failed",
            content=caption_text,
            error="Telegram Bot Token 未配置",
            retry_payload=retry_payload,
            source=source,
        )
        return False

    proxy = str(module.cfg.get("proxy_url") or "").strip()
    proxies = {"http": proxy, "https": proxy} if proxy else None
    last_error = "Telegram 频道发送失败"
    last_response_code: Any = ""
    last_message_type = initial_message_type

    for attempt in range(1, _SEND_ATTEMPTS + 1):
        method = "sendPhoto" if photo_io and (is_file or is_bytes or is_url) else "sendMessage"
        last_message_type = "photo" if method == "sendPhoto" else "text"
        endpoint = f"https://api.telegram.org/bot{token}/{method}"
        data: dict[str, Any] = {"chat_id": chat_id, "parse_mode": "HTML"}
        files: dict[str, Any] | None = None

        if method == "sendPhoto":
            data["caption"] = caption_text
            if _library_notify_context_masked():
                # Telegram renders this as a tap-to-reveal mosaic/spoiler
                # overlay while keeping the underlying poster untouched.
                data["has_spoiler"] = "true"
            if is_url:
                data["photo"] = photo_io
            elif is_file:
                try:
                    photo_io.seek(0)
                except Exception:
                    is_file = False
                    continue
                files = {"photo": ("photo.jpg", photo_io, "image/jpeg")}
            else:
                files = {"photo": ("photo.jpg", bytes(photo_io), "image/jpeg")}
        else:
            data["text"] = caption_text
        if keyboard_json:
            data["reply_markup"] = keyboard_json

        try:
            response = module.requests.post(
                endpoint,
                data=data,
                files=files,
                proxies=proxies,
                timeout=_SEND_TIMEOUT_SECONDS,
            )
            if _telegram_response_ok(response):
                payload = _response_payload(response)
                result = payload.get("result")
                message_id = result.get("message_id") if isinstance(result, Mapping) else None
                logger.info(
                    "%s telegram_send_ok method=%s attempt=%d message_id=%s",
                    _PREFIX,
                    method,
                    attempt,
                    message_id or "unknown",
                )
                if (
                    schedule_delete
                    and isinstance(message_id, int)
                    and not isinstance(
                        message_id,
                        bool,
                    )
                ):
                    _schedule_context_message_delete(
                        module,
                        chat_id,
                        message_id,
                    )
                _record_channel_delivery(
                    module,
                    chat_id=chat_id,
                    message_type=last_message_type,
                    status="success",
                    content=caption_text,
                    response_code=getattr(response, "status_code", ""),
                    source=source,
                )
                return True

            status = int(getattr(response, "status_code", 0) or 0)
            payload = _response_payload(response)
            last_error = str(
                payload.get("description") or "Telegram 频道发送失败"
            )
            last_response_code = status
            retryable = status in _RETRYABLE_STATUS
            logger.warning(
                "%s telegram_send_failed method=%s attempt=%d status=%d retryable=%s",
                _PREFIX,
                method,
                attempt,
                status,
                retryable,
            )
            if not retryable:
                _record_channel_delivery(
                    module,
                    chat_id=chat_id,
                    message_type=last_message_type,
                    status="failed",
                    content=caption_text,
                    error=last_error,
                    response_code=last_response_code,
                    retry_payload=retry_payload,
                    source=source,
                )
                return False
            delay = _telegram_retry_after(response) or min(2.0, attempt * 0.5)
        except Exception as exc:
            last_error = f"Telegram 频道发送网络异常: {type(exc).__name__}"
            last_response_code = ""
            logger.warning(
                "%s telegram_send_error method=%s attempt=%d error=%s",
                _PREFIX,
                method,
                attempt,
                type(exc).__name__,
            )
            delay = min(2.0, attempt * 0.5)

        if attempt < _SEND_ATTEMPTS:
            time.sleep(delay)
    _record_channel_delivery(
        module,
        chat_id=chat_id,
        message_type=last_message_type,
        status="failed",
        content=caption_text,
        error=last_error,
        response_code=last_response_code,
        retry_payload=retry_payload,
        source=source,
    )
    return False


def _item_retry_key(item: Any) -> str:
    if isinstance(item, Mapping):
        return str(
            item.get("Id")
            or item.get("SeriesId")
            or item.get("Name")
            or repr(sorted(item.keys()))
        )
    return f"{type(item).__name__}:{repr(item)[:120]}"


def _clear_retry_counts(instance: Any, items: list[Any]) -> None:
    retry_counts = getattr(instance, "_ep_library_retry_counts", None)
    if not isinstance(retry_counts, dict):
        return
    for item in items:
        retry_counts.pop(_item_retry_key(item), None)


def _requeue_items(instance: Any, items: list[Any], reason: str) -> int:
    retry_counts = getattr(instance, "_ep_library_retry_counts", None)
    if not isinstance(retry_counts, dict):
        retry_counts = {}
        instance._ep_library_retry_counts = retry_counts

    retryable: list[Any] = []
    for item in items:
        key = _item_retry_key(item)
        count = int(retry_counts.get(key, 0)) + 1
        retry_counts[key] = count
        if count <= _MAX_RETRIES:
            retryable.append(item)
        else:
            logger.error(
                "%s item_dropped retries=%d key=%s reason=%s",
                _PREFIX,
                count - 1,
                key,
                reason,
            )

    if retryable:
        lock = getattr(instance, "library_lock", None)
        if lock is None:
            instance.library_queue = retryable + list(
                getattr(instance, "library_queue", [])
            )
        else:
            with lock:
                instance.library_queue = retryable + list(
                    getattr(instance, "library_queue", [])
                )
        logger.warning(
            "%s batch_requeued count=%d reason=%s",
            _PREFIX,
            len(retryable),
            reason,
        )
    return len(retryable)


def _install_handler_logging(module: Any) -> None:
    bus = getattr(module, "bus", None)
    orchestrator = getattr(module, "bot", None)
    notifier = getattr(orchestrator, "notifier", None)
    subscribers = getattr(bus, "subscribers", None)
    lock = getattr(bus, "lock", None)
    if notifier is None or not isinstance(subscribers, Mapping):
        return

    targets = {
        "notify.library.new_episode": "on_library_new_episode",
        "notify.library.new_item": "on_library_new_item",
    }

    def replace() -> None:
        for event_type, method_name in targets.items():
            handlers = list(subscribers.get(event_type, []))
            changed = False
            for index, handler in enumerate(handlers):
                if getattr(handler, "__ep_notify_handler_logging__", False):
                    continue
                if (
                    getattr(handler, "__self__", None) is notifier
                    and getattr(handler, "__name__", "") == method_name
                ):

                    @wraps(handler)
                    def logged_handler(
                        *args: Any,
                        __handler: Any = handler,
                        __event_type: str = event_type,
                        **kwargs: Any,
                    ) -> Any:
                        logger.info("%s handler_begin event=%s", _PREFIX, __event_type)
                        try:
                            result = __handler(*args, **kwargs)
                        except Exception:
                            logger.exception(
                                "%s handler_failed event=%s",
                                _PREFIX,
                                __event_type,
                            )
                            raise
                        logger.info("%s handler_done event=%s", _PREFIX, __event_type)
                        return result

                    logged_handler.__ep_notify_handler_logging__ = True
                    handlers[index] = logged_handler
                    changed = True
            if changed:
                subscribers[event_type] = handlers

    if lock is None:
        replace()
    else:
        with lock:
            replace()


class _SpoilerNotifierProxy:
    """Expose a notifier with a thread-local spoiler Telegram session."""

    def __init__(self, notifier: Any) -> None:
        self._notifier = notifier
        self._tg_session = _SpoilerTelegramSessionProxy(
            getattr(notifier, "_tg_session", None)
        )

    def __getattr__(self, name: str) -> Any:
        return getattr(self._notifier, name)


def _wrap_library_notification_methods(
    notification_bot: Any,
    cfg: Any,
) -> None:
    """Keep vendor formatting while masking selected Telegram posters."""

    handler_specs = (
        ("on_library_new_episode", "episode"),
        ("on_library_new_item", "item"),
    )
    for method_name, event_type in handler_specs:
        original = getattr(notification_bot, method_name, None)
        if not callable(original) or getattr(
            original,
            "__ep_library_notify_filter__",
            False,
        ):
            continue

        @wraps(original)
        def filtered_handler(
            self: Any,
            data: Any,
            *args: Any,
            __original: Any = original,
            __event_type: str = event_type,
            **kwargs: Any,
        ) -> Any:
            return _run_library_handler_with_filter(
                lambda payload, *inner_args, **inner_kwargs: __original(
                    self,
                    payload,
                    *inner_args,
                    **inner_kwargs,
                ),
                data,
                __event_type,
                *args,
                config=cfg,
                **kwargs,
            )

        filtered_handler.__ep_library_notify_filter__ = True  # type: ignore[attr-defined]
        filtered_handler.__ep_library_notify_filter_original__ = original  # type: ignore[attr-defined]
        setattr(notification_bot, method_name, filtered_handler)

    original_send_photo = getattr(notification_bot, "send_photo", None)
    if callable(original_send_photo) and not getattr(
        original_send_photo,
        "__ep_library_notify_send_photo_filter__",
        False,
    ):

        @wraps(original_send_photo)
        def filtered_send_photo(
            self: Any,
            chat_id: Any,
            photo_io: Any,
            caption: Any,
            parse_mode: Any = "HTML",
            reply_markup: Any = None,
            platform: Any = None,
            wecom_photo_io: Any = None,
        ) -> Any:
            if _library_notify_context_masked():
                logger.info(
                    "%s telegram_photo_spoiler chat=%s platform=%s",
                    _PREFIX,
                    chat_id,
                    platform or "all",
                )
                # The vendor already keeps TG and WeCom image inputs separate
                # (``tg_img``/``wecom_img``).  A proxy session adds
                # ``has_spoiler=true`` only to the Telegram sendPhoto call,
                # leaving the WeCom branch and original bytes untouched.
                return original_send_photo(
                    _SpoilerNotifierProxy(self),
                    chat_id,
                    photo_io,
                    caption,
                    parse_mode,
                    reply_markup,
                    platform,
                    wecom_photo_io,
                )
            return original_send_photo(
                self,
                chat_id,
                photo_io,
                caption,
                parse_mode,
                reply_markup,
                platform,
                wecom_photo_io,
            )

        filtered_send_photo.__ep_library_notify_send_photo_filter__ = True  # type: ignore[attr-defined]
        filtered_send_photo.__ep_library_notify_send_photo_filter_original__ = original_send_photo  # type: ignore[attr-defined]
        notification_bot.send_photo = filtered_send_photo

    original_notify_groups = getattr(notification_bot, "_notify_groups", None)
    if callable(original_notify_groups) and not getattr(
        original_notify_groups,
        "__ep_library_notify_groups_filter__",
        False,
    ):

        @wraps(original_notify_groups)
        def filtered_notify_groups(
            self: Any,
            photo_io: Any,
            caption: Any,
        ) -> Any:
            if _library_notify_context_masked():
                module = _notification_module()
                requests_module = getattr(module, "requests", None)
                if requests_module is not None:
                    # ``_notify_groups`` resolves ``requests`` from the
                    # vendor module globals.  Swap in a delegating proxy for
                    # this short call so only sendPhoto receives the spoiler
                    # field; all other behavior stays byte-for-byte vendor
                    # compatible.
                    with _LIBRARY_NOTIFY_REQUESTS_PROXY_LOCK:
                        try:
                            setattr(
                                module,
                                "requests",
                                _SpoilerRequestsProxy(requests_module),
                            )
                            return original_notify_groups(
                                self,
                                photo_io,
                                caption,
                            )
                        finally:
                            try:
                                setattr(module, "requests", requests_module)
                            except Exception:
                                logger.warning(
                                    "%s telegram_group_requests_restore_failed",
                                    _PREFIX,
                                )
            return original_notify_groups(self, photo_io, caption)

        filtered_notify_groups.__ep_library_notify_groups_filter__ = True  # type: ignore[attr-defined]
        filtered_notify_groups.__ep_library_notify_groups_filter_original__ = original_notify_groups  # type: ignore[attr-defined]
        notification_bot._notify_groups = filtered_notify_groups

    # EventBus stores bound methods captured by NotificationBot.__init__, so
    # replacing class attributes alone is insufficient for the live instance.
    bus = getattr(_notification_module(), "bus", None)
    subscribers = getattr(bus, "subscribers", None)
    if not isinstance(subscribers, Mapping):
        return
    lock = getattr(bus, "lock", None)

    def replace_subscribers() -> None:
        for event_name, event_type, method_name in (
            ("notify.library.new_episode", "episode", "on_library_new_episode"),
            ("notify.library.new_item", "item", "on_library_new_item"),
        ):
            handlers = list(subscribers.get(event_name, []))
            changed = False
            replaced: list[Any] = []
            for handler in handlers:
                if getattr(handler, "__ep_library_notify_filter_subscriber__", False):
                    replaced.append(handler)
                    continue
                if (
                    getattr(handler, "__self__", None) is not None
                    and getattr(handler, "__name__", "") == method_name
                ):

                    @wraps(handler)
                    def filtered_subscriber(
                        data: Any,
                        *args: Any,
                        __handler: Any = handler,
                        __event_type: str = event_type,
                        **kwargs: Any,
                    ) -> Any:
                        return _run_library_handler_with_filter(
                            __handler,
                            data,
                            __event_type,
                            *args,
                            config=cfg,
                            **kwargs,
                        )

                    filtered_subscriber.__ep_library_notify_filter_subscriber__ = True  # type: ignore[attr-defined]
                    filtered_subscriber.__ep_library_notify_filter__ = True  # type: ignore[attr-defined]
                    replaced.append(filtered_subscriber)
                    changed = True
                else:
                    replaced.append(handler)
            if changed:
                subscribers[event_name] = replaced

    if lock is None:
        replace_subscribers()
    else:
        with lock:
            replace_subscribers()


def _notification_module() -> Any:
    try:
        return import_module("app.services.bot_service")
    except Exception:
        return None


def _install_report_notification_cleanup(module: Any) -> None:
    """Route every Telegram report copy to the shared midnight delete queue."""

    report_wrapped = False
    sender_wrapped: list[str] = []
    requests_wrapped = False
    try:
        report_module = import_module("app.plugins.view_report.plugin")
        report_class = getattr(report_module, "ViewReportPlugin", None)
        original_generate = getattr(report_class, "generate_and_send", None)
        if callable(original_generate) and not getattr(
            original_generate,
            "__ep_report_delete_context__",
            False,
        ):

            @wraps(original_generate)
            def report_generate_and_send(
                self: Any,
                report_type: Any,
                *args: Any,
                **kwargs: Any,
            ) -> Any:
                return _run_with_report_delete_context(
                    lambda current_type, *inner_args, **inner_kwargs: original_generate(
                        self,
                        current_type,
                        *inner_args,
                        **inner_kwargs,
                    ),
                    report_type,
                    *args,
                    **kwargs,
                )

            report_generate_and_send.__ep_report_delete_context__ = True  # type: ignore[attr-defined]
            report_generate_and_send.__ep_report_delete_original__ = original_generate  # type: ignore[attr-defined]
            report_class.generate_and_send = report_generate_and_send
            report_wrapped = True
    except Exception:
        logger.exception("%s report_cleanup_install_failed", _PREFIX)

    orchestrator_class = getattr(module, "EmbyPulseOrchestrator", None)
    if orchestrator_class is not None:
        for method_name in ("send_photo", "send_message"):
            original = getattr(orchestrator_class, method_name, None)
            if not callable(original) or getattr(
                original,
                "__ep_report_delete_sender__",
                False,
            ):
                continue

            @wraps(original)
            def report_sender(
                self: Any,
                *args: Any,
                __original: Any = original,
                **kwargs: Any,
            ) -> Any:
                result = __original(self, *args, **kwargs)
                if _report_context_active():
                    _schedule_report_result_messages(module, result)
                return result

            report_sender.__ep_report_delete_sender__ = True  # type: ignore[attr-defined]
            report_sender.__ep_report_delete_original__ = original  # type: ignore[attr-defined]
            setattr(orchestrator_class, method_name, report_sender)
            sender_wrapped.append(method_name)

    requests_module = getattr(module, "requests", None)
    if requests_module is not None and not isinstance(
        requests_module,
        _ReportRequestsProxy,
    ):
        module.requests = _ReportRequestsProxy(requests_module, module)
        requests_wrapped = True

    logger.info(
        "%s report_cleanup_installed generate=%s senders=%s groups_proxy=%s",
        _PREFIX,
        str(report_wrapped).lower(),
        ",".join(sender_wrapped) or "none",
        str(requests_wrapped).lower(),
    )


def _route_methods(app: Any, path: str) -> set[str]:
    methods: set[str] = set()
    for route in getattr(app, "routes", ()) or ():
        if getattr(route, "path", None) == path:
            methods.update(getattr(route, "methods", None) or set())
    return methods


def _install_library_notify_routes(app: Any, cfg: Any) -> None:
    methods = _route_methods(app, _LIBRARY_NOTIFY_ROUTE_PATH)
    if "GET" not in methods:
        from fastapi import Depends
        from fastapi.responses import JSONResponse
        from app.core.deps import require_admin

        def get_library_notify_libraries() -> JSONResponse:
            try:
                from .playback_library_filter_patch import _runtime_resolver

                libraries = _runtime_resolver().libraries()
            except Exception as exc:
                logger.warning(
                    "%s library_notify_list_failed error=%s",
                    _PREFIX,
                    type(exc).__name__,
                )
                return JSONResponse(
                    {
                        "status": "error",
                        "message": "媒体库列表暂不可读取，请稍后重试",
                    },
                    status_code=503,
                    headers={"Cache-Control": "no-store"},
                )
            return JSONResponse(
                {
                    "status": "success",
                    "data": {
                        "libraries": [
                            library.as_public_dict() for library in libraries
                        ],
                        "mosaic_library_ids": sorted(
                            _library_notify_mosaic_ids(cfg)
                        ),
                        # Keep the first UI/API revision readable while it
                        # rolls forward to the clearer mosaic terminology.
                        "excluded_library_ids": sorted(
                            _library_notify_mosaic_ids(cfg)
                        ),
                    },
                },
                headers={"Cache-Control": "no-store"},
            )

        app.add_api_route(
            _LIBRARY_NOTIFY_ROUTE_PATH,
            get_library_notify_libraries,
            methods=["GET"],
            dependencies=[Depends(require_admin)],
            include_in_schema=False,
            name="get_library_notify_libraries",
        )

    if "POST" not in methods:
        from fastapi import Depends
        from fastapi.responses import JSONResponse
        from app.core.deps import require_admin

        def save_library_notify_libraries(
            payload: LibraryNotifyExcludedLibraryIdsPayload,
        ) -> JSONResponse:
            try:
                selected_ids = (
                    payload.mosaic_library_ids
                    if payload.mosaic_library_ids is not None
                    else payload.excluded_library_ids
                )
                mosaic_ids = _save_library_notify_mosaic_ids(
                    cfg,
                    selected_ids,
                )
                return JSONResponse(
                    {
                        "status": "success",
                        "data": {
                            "mosaic_library_ids": mosaic_ids,
                            "excluded_library_ids": mosaic_ids,
                        },
                    },
                    headers={"Cache-Control": "no-store"},
                )
            except ValueError as exc:
                return JSONResponse(
                    {"status": "error", "message": str(exc)},
                    status_code=422,
                    headers={"Cache-Control": "no-store"},
                )
            except Exception:
                logger.exception("%s library_notify_save_failed", _PREFIX)
                return JSONResponse(
                    {"status": "error", "message": "TG 入库通知马赛克规则保存失败"},
                    status_code=503,
                    headers={"Cache-Control": "no-store"},
                )

        app.add_api_route(
            _LIBRARY_NOTIFY_ROUTE_PATH,
            save_library_notify_libraries,
            methods=["POST"],
            dependencies=[Depends(require_admin)],
            include_in_schema=False,
            name="save_library_notify_libraries",
        )


def install_notification_fix_patch(app: Any | None = None) -> bool:
    """Install the notification reliability patch once for this process."""

    try:
        from app.services import bot_service as module

        if getattr(module, "_ep_notification_fix_installed", False):
            _install_report_notification_cleanup(module)
            return True

        SystemDaemon = module.SystemDaemon
        NotificationBot = module.NotificationBot
        original_add_library_task = SystemDaemon.add_library_task
        original_process_library_group = SystemDaemon._process_library_group

        def daemon_start(self: Any) -> None:
            with _instance_lock(self, "_ep_daemon_start_lock"):
                self.running = True
                started: list[str] = []
                if not _thread_alive(getattr(self, "schedule_thread", None)):
                    self.schedule_thread = threading.Thread(
                        target=self._scheduler_loop,
                        name="ep-system-scheduler",
                        daemon=True,
                    )
                    self.schedule_thread.start()
                    started.append("scheduler")
                if not _thread_alive(getattr(self, "library_thread", None)):
                    self.library_thread = threading.Thread(
                        target=self._library_notify_loop,
                        name="ep-library-notify",
                        daemon=True,
                    )
                    self.library_thread.start()
                    started.append("library")
            logger.info(
                "%s daemon_started new=%s",
                _PREFIX,
                ",".join(started) if started else "none",
            )

        def daemon_stop(self: Any) -> None:
            # Bot settings are read dynamically.  The vendor save endpoint calls
            # stop/start for every field change, which races sleeping threads and
            # creates duplicates.  Container shutdown still terminates daemons.
            if not bool(module.cfg.get("enable_bot")):
                self.running = False
                logger.info("%s daemon_stopped disabled=true", _PREFIX)
                return
            logger.info("%s daemon_soft_stop_ignored", _PREFIX)

        def add_library_task(self: Any, item: Any) -> Any:
            if not isinstance(item, Mapping):
                logger.warning(
                    "%s enqueue_rejected type=%s",
                    _PREFIX,
                    type(item).__name__,
                )
                return None
            result = original_add_library_task(self, dict(item))
            with self.library_lock:
                size = len(self.library_queue)
            if size == 1 or size % 25 == 0:
                logger.info(
                    "%s queued size=%d item=%s type=%s",
                    _PREFIX,
                    size,
                    item.get("Id"),
                    item.get("Type"),
                )
            return result

        def process_library_group(self: Any, items: list[Any]) -> None:
            groups: defaultdict[str, list[dict[str, Any]]] = defaultdict(list)
            invalid = 0
            for item in items:
                if not isinstance(item, Mapping):
                    invalid += 1
                    continue
                current = dict(item)
                item_type = current.get("Type")
                if item_type in ("Episode", "Season") and current.get("SeriesId"):
                    group_id = str(current.get("SeriesId"))
                elif item_type == "Series":
                    group_id = str(current.get("Id"))
                else:
                    group_id = str(current.get("Id"))
                groups[group_id].append(current)

            if invalid:
                logger.warning("%s malformed_items_skipped count=%d", _PREFIX, invalid)

            logger.info(
                "%s grouped items=%d groups=%d",
                _PREFIX,
                len(items) - invalid,
                len(groups),
            )
            for group_id, group_items in groups.items():
                try:
                    episodes = [
                        item
                        for item in group_items
                        if str(item.get("Type") or "").strip().lower() == "episode"
                    ]
                    if episodes:
                        published = _publish_episode_from_webhook(
                            module,
                            self,
                            group_id,
                            group_items,
                        )
                    else:
                        published = _publish_single_from_webhook(
                            module,
                            self,
                            group_items[0],
                        )
                    if not published:
                        raise RuntimeError("notification_event_not_published")
                    _clear_retry_counts(self, group_items)
                except Exception:
                    logger.exception(
                        "%s group_failed group=%s count=%d",
                        _PREFIX,
                        group_id,
                        len(group_items),
                    )
                    _requeue_items(self, group_items, f"group:{group_id}")
        process_library_group.__ep_notification_process__ = True  # type: ignore[attr-defined]

        def library_notify_loop(self: Any) -> None:
            guard = _instance_lock(self, "_ep_library_worker_guard")
            if not guard.acquire(blocking=False):
                logger.warning("%s duplicate_library_worker_rejected", _PREFIX)
                return
            logger.info("%s library_worker_started", _PREFIX)
            try:
                while bool(getattr(self, "running", False)):
                    with self.library_lock:
                        has_data = bool(self.library_queue)
                    if not has_data:
                        time.sleep(1.0)
                        continue

                    started_at = time.monotonic()
                    last_change_at = started_at
                    last_len = -1
                    while bool(getattr(self, "running", False)):
                        with self.library_lock:
                            current_items = list(self.library_queue)
                        current_len = len(current_items)
                        quiet_seconds = _quiet_seconds_for_items(current_items)
                        now = time.monotonic()
                        if current_len != last_len:
                            last_len = current_len
                            last_change_at = now
                        if (
                            now - last_change_at >= quiet_seconds
                            or now - started_at >= _MAX_WAIT_SECONDS
                        ):
                            break
                        time.sleep(0.5)

                    if not bool(getattr(self, "running", False)):
                        return
                    with self.library_lock:
                        batch = list(self.library_queue)
                        self.library_queue = []
                    if not batch:
                        continue

                    logger.info(
                        "%s batch_taken count=%d quiet=%.0fs",
                        _PREFIX,
                        len(batch),
                        _quiet_seconds_for_items(batch),
                    )
                    try:
                        self._process_library_group(batch)
                    except Exception:
                        logger.exception(
                            "%s batch_failed count=%d",
                            _PREFIX,
                            len(batch),
                        )
                        _requeue_items(self, batch, "batch")
                        time.sleep(5.0)
                        continue
                    logger.info("%s batch_done count=%d", _PREFIX, len(batch))
            finally:
                guard.release()
                logger.info("%s library_worker_stopped", _PREFIX)
        library_notify_loop.__ep_notification_worker__ = True  # type: ignore[attr-defined]

        def push_episode_group(
            self: Any, series_id: Any, episodes: list[Any]
        ) -> Any:
            logger.info(
                "%s publish_begin event=episode series=%s count=%d",
                _PREFIX,
                series_id,
                len(episodes or []),
            )
            return _publish_episode_from_webhook(
                module,
                self,
                series_id,
                episodes,
            )

        def push_single_item(self: Any, item: Mapping[str, Any]) -> Any:
            logger.info(
                "%s publish_begin event=item item=%s type=%s",
                _PREFIX,
                item.get("Id"),
                item.get("Type"),
            )
            return _publish_single_from_webhook(module, self, item)

        def notifier_start(self: Any) -> None:
            cfg = module.cfg
            if not cfg.get("tg_bot_token") and not cfg.get("wecom_corpid"):
                return
            with _instance_lock(self, "_ep_notifier_start_lock"):
                if _thread_alive(getattr(self, "poll_thread", None)):
                    self.running = True
                    logger.info("%s notifier_reused", _PREFIX)
                    return
                self.running = True
                try:
                    self._set_commands()
                except Exception:
                    logger.exception("%s set_commands_failed", _PREFIX)
                try:
                    self._set_wecom_menu()
                except Exception:
                    logger.exception("%s set_wecom_menu_failed", _PREFIX)
                if cfg.get("tg_bot_token"):
                    self.poll_thread = threading.Thread(
                        target=self._polling_loop,
                        name="ep-notification-poller",
                        daemon=True,
                    )
                    self.poll_thread.start()
            logger.info("%s notifier_started", _PREFIX)

        def notifier_stop(self: Any) -> None:
            if not bool(module.cfg.get("enable_bot")):
                self.running = False
                logger.info("%s notifier_stopped disabled=true", _PREFIX)
                return
            logger.info("%s notifier_soft_stop_ignored", _PREFIX)

        def notify_channels(
            self: Any,
            photo_io: Any,
            caption: str,
            keyboard: Any,
            item_type: Any,
            item_info: Any,
        ) -> bool:
            if _library_notify_context_masked():
                logger.info(
                    "%s telegram_channel_spoiler type=%s library=%s",
                    _PREFIX,
                    item_type,
                    getattr(_LIBRARY_NOTIFY_CONTEXT, "library_id", None),
                )
            channels = matching_channel_configs(
                module.cfg.get("notify_channels", ""),
                item_type,
            )
            if not channels:
                logger.info(
                    "%s channel_skip type=%s reason=no_matching_channel",
                    _PREFIX,
                    item_type,
                )
                return False
            sent_any = False
            for channel in channels:
                chat_id = str(channel.get("chat_id") or "").strip()
                channel_name = str(channel.get("name") or chat_id)
                try:
                    logger.info(
                        "%s channel_dispatch name=%s type=%s",
                        _PREFIX,
                        channel_name,
                        item_type,
                    )
                    sent = self._send_to_channel(
                        chat_id,
                        photo_io,
                        caption,
                        keyboard,
                    )
                    if sent:
                        sent_any = True
                        logger.info(
                            "%s channel_success name=%s type=%s",
                            _PREFIX,
                            channel_name,
                            item_type,
                        )
                    else:
                        logger.warning(
                            "%s channel_failed name=%s type=%s reason=telegram_rejected",
                            _PREFIX,
                            channel_name,
                            item_type,
                        )
                except Exception:
                    logger.exception(
                        "%s channel_failed name=%s type=%s",
                        _PREFIX,
                        channel_name,
                        item_type,
                    )
            return sent_any

        def send_to_channel(
            self: Any,
            chat_id: Any,
            photo_io: Any,
            caption: Any,
            keyboard: Any,
        ) -> bool:
            del self
            return _send_channel_reliably(
                module,
                chat_id,
                photo_io,
                caption,
                keyboard,
            )

        SystemDaemon.start = daemon_start
        SystemDaemon.stop = daemon_stop
        SystemDaemon.add_library_task = add_library_task
        SystemDaemon._process_library_group = process_library_group
        SystemDaemon._library_notify_loop = library_notify_loop
        SystemDaemon._push_episode_group = push_episode_group
        SystemDaemon._push_single_item = push_single_item
        NotificationBot.start = notifier_start
        NotificationBot.stop = notifier_stop
        NotificationBot._notify_channels = notify_channels
        NotificationBot._send_to_channel = send_to_channel

        _wrap_library_notification_methods(NotificationBot, module.cfg)
        _install_library_notify_routes(app, module.cfg)
        _ensure_delete_worker(module)
        _install_handler_logging(module)
        _install_report_notification_cleanup(module)
        module._ep_notification_fix_installed = True
        if app is not None:
            app.state.ep_notification_fix_patch = "installed"
        legacy_group_replaced = bool(
            getattr(original_process_library_group, "__ep_library_group_isolated__", False)
        )
        side_effect_patch_preserved = bool(
            getattr(
                getattr(SystemDaemon, "_auto_finish_request", None),
                "__ep_library_side_effect_deferred__",
                False,
            )
        )
        logger.info(
            "%s patch_installed quiet=%ss episode_quiet=%ss max_wait=%ss retries=%d "
            "webhook_first=true legacy_group_replaced=%s "
            "side_effect_patch_preserved=%s",
            _PREFIX,
            int(_QUIET_SECONDS),
            int(_EPISODE_QUIET_SECONDS),
            int(_MAX_WAIT_SECONDS),
            _MAX_RETRIES,
            str(legacy_group_replaced).lower(),
            str(side_effect_patch_preserved).lower(),
        )
        return True
    except Exception:
        logger.exception("%s patch_install_failed", _PREFIX)
        if app is not None:
            try:
                app.state.ep_notification_fix_patch = "failed"
            except Exception:
                pass
        return False


__all__ = [
    "LibraryNotifyExcludedLibraryIdsPayload",
    "install_notification_fix_patch",
    "matching_channel_configs",
    "normalize_library_notify_ids",
]
