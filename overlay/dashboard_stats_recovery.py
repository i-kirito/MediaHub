"""Recover dashboard media counts and weekly-added stats from transient Emby failures.

The vendor endpoints intentionally degrade many Emby errors to zero.  Zero is a
valid value, so this module validates the HTTP exchange rather than guessing from
the number.  Only a complete, schema-valid read becomes the new in-memory value.
"""

from __future__ import annotations

import copy
import datetime as dt
import hashlib
import json
import logging
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable
from zoneinfo import ZoneInfo

logger = logging.getLogger(__name__)

_COUNT_KEYS = ("MovieCount", "SeriesCount", "EpisodeCount")
_LIBRARY_KEYS = ("movie", "series", "episode")
_READY_TTL = 300.0
_FAILURE_BACKOFF = 30.0
_PAGE_SIZE = 500
_MAX_LIBRARY_ITEMS = 10000
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_UTC = dt.timezone.utc


class UpstreamUnavailable(RuntimeError):
    """Raised when an Emby response cannot be trusted as a complete read."""


@dataclass
class _Value:
    data: dict[str, Any]
    ts: float


def _safe_message(exc: BaseException) -> str:
    name = type(exc).__name__
    return f"Emby 统计暂不可用（{name}）"


def _strict_json(response: Any, *, expected: type) -> Any:
    status = getattr(response, "status_code", None)
    if status != 200:
        raise UpstreamUnavailable(f"HTTP {status if status is not None else 'unknown'}")
    try:
        payload = response.json()
    except Exception as exc:
        raise UpstreamUnavailable("invalid JSON") from exc
    if not isinstance(payload, expected):
        raise UpstreamUnavailable(f"unexpected payload: {type(payload).__name__}")
    return payload


def _strict_count_payload(response: Any) -> dict[str, int]:
    payload = _strict_json(response, expected=dict)
    values: dict[str, int] = {}
    for key in _COUNT_KEYS:
        value = payload.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise UpstreamUnavailable(f"missing or invalid {key}")
        integer = int(value)
        if integer < 0 or integer != value:
            raise UpstreamUnavailable(f"invalid {key}")
        values[key] = integer
    return values


def _library(values: dict[str, int] | None) -> dict[str, int | None]:
    if values is None:
        return {key: None for key in _LIBRARY_KEYS}
    return {
        "movie": values["MovieCount"],
        "series": values["SeriesCount"],
        "episode": values["EpisodeCount"],
    }


def _scope_key(stats: Any) -> str:
    """Isolate caches when the configured Emby host or API key changes."""
    cfg = getattr(stats, "cfg", None)

    def configured(name: str) -> str:
        try:
            if cfg is not None and callable(getattr(cfg, "get", None)):
                return str(cfg.get(name) or "")
        except Exception:
            pass
        return ""

    host = configured("emby_host")
    api_key = configured("emby_api_key")
    if not host:
        media_api = getattr(stats, "media_api", None)
        for name in ("base_url", "host", "url"):
            candidate = getattr(media_api, name, None)
            if candidate:
                host = str(candidate)
                break
    material = json.dumps([host, api_key], ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(material).hexdigest()


class CountRecovery:
    def __init__(self, stats: Any, raw_get: Callable[..., Any]) -> None:
        self.stats = stats
        self.raw_get = raw_get
        self._values: dict[str, _Value] = {}
        self._responses: dict[str, Any] = {}
        self._failures: dict[str, tuple[float, str]] = {}
        self._locks: dict[str, threading.Lock] = {}
        self._meta_lock = threading.Lock()

    def _lock(self, scope: str) -> threading.Lock:
        with self._meta_lock:
            return self._locks.setdefault(scope, threading.Lock())

    def read(self, *, force: bool = False) -> tuple[dict[str, int] | None, dict[str, Any], Any | None]:
        scope = _scope_key(self.stats)
        now = time.time()
        value = self._values.get(scope)
        failure = self._failures.get(scope)
        if failure is not None and not force and now - failure[0] < _FAILURE_BACKOFF:
            state = "stale" if value is not None else "unavailable"
            data = copy.deepcopy(value.data) if value is not None else None
            return data, {"state": state, "message": failure[1]}, self._responses.get(scope)
        if value is not None and not force and now - value.ts < _READY_TTL:
            return copy.deepcopy(value.data), {"state": "ready", "message": ""}, self._responses.get(scope)

        with self._lock(scope):
            now = time.time()
            value = self._values.get(scope)
            failure = self._failures.get(scope)
            if failure is not None and not force and now - failure[0] < _FAILURE_BACKOFF:
                state = "stale" if value is not None else "unavailable"
                data = copy.deepcopy(value.data) if value is not None else None
                return data, {"state": state, "message": failure[1]}, self._responses.get(scope)
            if value is not None and not force and now - value.ts < _READY_TTL:
                return copy.deepcopy(value.data), {"state": "ready", "message": ""}, self._responses.get(scope)
            try:
                response = self.raw_get("/Items/Counts", timeout=5)
                data = _strict_count_payload(response)
                self._values[scope] = _Value(copy.deepcopy(data), time.time())
                self._responses[scope] = response
                self._failures.pop(scope, None)
                return data, {"state": "ready", "message": ""}, response
            except Exception as exc:
                message = _safe_message(exc)
                self._failures[scope] = (time.time(), message)
                value = self._values.get(scope)
                if value is not None:
                    return copy.deepcopy(value.data), {"state": "stale", "message": message}, self._responses.get(scope)
                return None, {"state": "unavailable", "message": message}, None


class WeeklyRecovery:
    def __init__(self, stats: Any, raw_get: Callable[..., Any]) -> None:
        self.stats = stats
        self.raw_get = raw_get
        self._values: dict[tuple[str, str], _Value] = {}
        self._failures: dict[tuple[str, str], tuple[float, str]] = {}
        self._locks: dict[tuple[str, str], threading.Lock] = {}
        self._meta_lock = threading.Lock()

    @staticmethod
    def _week(now: dt.datetime | None = None) -> tuple[str, dt.datetime, dt.datetime]:
        current = now or dt.datetime.now(_SHANGHAI)
        if current.tzinfo is None:
            current = current.replace(tzinfo=_SHANGHAI)
        else:
            current = current.astimezone(_SHANGHAI)
        start = (current - dt.timedelta(days=current.weekday())).replace(
            hour=0, minute=0, second=0, microsecond=0
        )
        return start.date().isoformat(), start, current

    def _lock(self, key: tuple[str, str]) -> threading.Lock:
        with self._meta_lock:
            return self._locks.setdefault(key, threading.Lock())

    @staticmethod
    def _local_created(value: Any) -> dt.datetime:
        if not isinstance(value, str) or not value:
            raise UpstreamUnavailable("missing DateCreated")
        cleaned = value.strip()
        if cleaned.endswith("Z"):
            cleaned = cleaned[:-1] + "+00:00"
        try:
            created = dt.datetime.fromisoformat(cleaned)
        except (TypeError, ValueError) as exc:
            raise UpstreamUnavailable("invalid DateCreated") from exc
        if created.tzinfo is None:
            created = created.replace(tzinfo=_UTC)
        return created.astimezone(_SHANGHAI)

    def _collect(self, start_of_week: dt.datetime, current: dt.datetime) -> dict[str, Any]:
        admin_id = self.stats.get_admin_user_id()
        if not isinstance(admin_id, str) or not admin_id:
            raise UpstreamUnavailable("admin user unavailable")
        views_response = self.raw_get(f"/Users/{admin_id}/Views", timeout=10)
        views = _strict_json(views_response, expected=dict)
        libraries = views.get("Items")
        if not isinstance(libraries, list):
            raise UpstreamUnavailable("invalid library list")

        trend = [0] * 7
        total = 0
        end_of_week = start_of_week + dt.timedelta(days=7)
        for library in libraries:
            if not isinstance(library, dict) or not isinstance(library.get("Id"), str) or not library["Id"]:
                raise UpstreamUnavailable("invalid library entry")
            start_index = 0
            complete = False
            while start_index < _MAX_LIBRARY_ITEMS:
                params = {
                    "ParentId": library["Id"],
                    "SortBy": "DateCreated",
                    "SortOrder": "Descending",
                    "IncludeItemTypes": "Movie,Series,Episode",
                    "Recursive": "true",
                    "StartIndex": start_index,
                    "Limit": _PAGE_SIZE,
                    "Fields": "DateCreated",
                }
                response = self.raw_get(
                    f"/Users/{admin_id}/Items", params=params, timeout=20
                )
                payload = _strict_json(response, expected=dict)
                items = payload.get("Items")
                if not isinstance(items, list):
                    raise UpstreamUnavailable("invalid item page")
                if not items:
                    complete = True
                    break

                reached_older = False
                for item in items:
                    if not isinstance(item, dict):
                        raise UpstreamUnavailable("invalid item")
                    created = self._local_created(item.get("DateCreated"))
                    if created < start_of_week:
                        reached_older = True
                        break
                    if created > current or created >= end_of_week:
                        continue
                    trend[created.weekday()] += 1
                    total += 1
                if reached_older or len(items) < _PAGE_SIZE:
                    complete = True
                    break
                start_index += _PAGE_SIZE
            if not complete:
                raise UpstreamUnavailable("weekly scan limit reached")
        return {"total_this_week": total, "trend": trend}

    def read(self, *, force: bool = False, now: dt.datetime | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
        week, start, current = self._week(now)
        key = (_scope_key(self.stats), week)
        clock = time.time()
        value = self._values.get(key)
        failure = self._failures.get(key)
        if failure is not None and not force and clock - failure[0] < _FAILURE_BACKOFF:
            if value is not None:
                return copy.deepcopy(value.data), {"state": "stale", "message": failure[1]}
            return {"total_this_week": None, "trend": None}, {
                "state": "unavailable", "message": failure[1]
            }
        if value is not None and not force and clock - value.ts < _READY_TTL:
            return copy.deepcopy(value.data), {"state": "ready", "message": ""}

        with self._lock(key):
            clock = time.time()
            value = self._values.get(key)
            failure = self._failures.get(key)
            if failure is not None and not force and clock - failure[0] < _FAILURE_BACKOFF:
                if value is not None:
                    return copy.deepcopy(value.data), {"state": "stale", "message": failure[1]}
                return {"total_this_week": None, "trend": None}, {
                    "state": "unavailable", "message": failure[1]
                }
            if value is not None and not force and clock - value.ts < _READY_TTL:
                return copy.deepcopy(value.data), {"state": "ready", "message": ""}
            try:
                data = self._collect(start, current)
                self._values[key] = _Value(copy.deepcopy(data), time.time())
                self._failures.pop(key, None)
                return data, {"state": "ready", "message": ""}
            except Exception as exc:
                message = _safe_message(exc)
                self._failures[key] = (time.time(), message)
                value = self._values.get(key)
                if value is not None:
                    return copy.deepcopy(value.data), {"state": "stale", "message": message}
                return {"total_this_week": None, "trend": None}, {
                    "state": "unavailable", "message": message
                }


def _replace_route(app: Any, path: str, original: Any, replacement: Any) -> None:
    if app is None:
        return
    for route in list(getattr(app, "routes", []) or []):
        if getattr(route, "endpoint", None) is original or getattr(route, "path", "") == path:
            route.endpoint = replacement
            dependant = getattr(route, "dependant", None)
            if dependant is not None:
                dependant.call = replacement


def install_dashboard_stats_recovery(app: Any, stats: Any) -> dict[str, Any]:
    """Install idempotent wrappers around all dashboard statistic entry points."""
    installed = getattr(stats, "_ep_dashboard_stats_recovery", None)
    if isinstance(installed, dict):
        return installed

    media_api = getattr(stats, "media_api", None)
    raw_get = getattr(media_api, "get", None)
    if not callable(raw_get):
        raise RuntimeError("media_api.get missing")

    counts = CountRecovery(stats, raw_get)
    weekly = WeeklyRecovery(stats, raw_get)

    def recovering_get(path: str, *args: Any, **kwargs: Any):
        path_s = str(path or "")
        extra_kwargs = set(kwargs) - {"timeout"}
        if path_s == "/Items/Counts" and not args and not extra_kwargs:
            _data, state, response = counts.read()
            if response is not None:
                return response
            raise UpstreamUnavailable(state["message"])
        return raw_get(path, *args, **kwargs)

    # Avoid stacking the old permissive Items/Counts cache over this validator.
    media_api.get = recovering_get
    media_api._ep_counts_cached = True
    media_api._ep_counts_recovery = True

    original_dashboard = getattr(stats, "api_dashboard")
    original_core = getattr(stats, "_fetch_dashboard_core")
    original_recent = getattr(stats, "api_recent_added")

    def api_dashboard(request, user_id=None, user=None):
        result = original_dashboard(request, user_id=user_id, user=user)
        if not isinstance(result, dict):
            result = {"status": "error", "data": {}}
        data = result.get("data")
        if not isinstance(data, dict):
            data = {}
            result["data"] = data
        values, state, _response = counts.read()
        data["library"] = _library(values)
        data["library_status"] = state
        return result

    def fetch_dashboard_core(user_id=None):
        result = original_core(user_id)
        if not isinstance(result, dict):
            result = {}
        values, state, _response = counts.read()
        result["library"] = _library(values)
        result["library_status"] = state
        return result

    def get_added_stats_sync():
        data, state = weekly.read()
        data["state"] = state["state"]
        data["message"] = state["message"]
        return data

    def api_recent_added(request=None, user=None):
        return {"status": "success", "data": get_added_stats_sync()}

    stats.api_dashboard = api_dashboard
    stats._fetch_dashboard_core = fetch_dashboard_core
    stats._get_added_stats_sync = get_added_stats_sync
    stats.api_recent_added = api_recent_added
    _replace_route(app, "/api/stats/dashboard", original_dashboard, api_dashboard)
    _replace_route(app, "/api/stats/recent_added", original_recent, api_recent_added)

    installed = {"counts": counts, "weekly": weekly}
    stats._ep_dashboard_stats_recovery = installed
    logger.info("[EP-DASH] statistic recovery installed")
    return installed
