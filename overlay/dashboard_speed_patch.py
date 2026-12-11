"""Speed up EmbyPulse homepage dashboard cards.

Vendor `/api/dashboard/init` already has a short in-memory cache, but:
1) TTL is only ~30s, so cold rebuilds hit Emby `/Items/Counts` (~1s+) often
2) expired cache waits on full rebuild instead of serving stale data

This patch keeps serving the last good payload immediately (stale-while-revalidate)
and caches expensive Emby count lookups longer.
"""

from __future__ import annotations

import asyncio
import copy
import inspect
import logging
import time
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any

logger = logging.getLogger(__name__)

_SOFT_TTL = 45.0
_HARD_TTL = 300.0
_REFRESH_LOCK: asyncio.Lock | None = None
_REFRESH_TASK: asyncio.Task | None = None
_INSTALLED = False
_RETRY_BACKOFF = 15.0


@dataclass
class DashboardRead:
    data: dict[str, Any]
    sections: dict[str, dict[str, Any]]

    @property
    def complete(self) -> bool:
        return all(section["state"] == "ready" for section in self.sections.values())


def _get_refresh_lock() -> asyncio.Lock:
    global _REFRESH_LOCK
    if _REFRESH_LOCK is None:
        _REFRESH_LOCK = asyncio.Lock()
    return _REFRESH_LOCK


def _safe_list(value: Any) -> list:
    return value if isinstance(value, list) else []


def _safe_dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _payload_has_media_data(payload: Any) -> bool:
    """Return whether a dashboard payload contains a trustworthy media view."""
    if not isinstance(payload, dict):
        return False
    if _safe_list(payload.get("libraries")):
        return True
    dashboard = _safe_dict(payload.get("dashboard"))
    library_status = _safe_dict(dashboard.get("library_status"))
    if library_status.get("state") in ("ready", "stale"):
        return True
    library = _safe_dict(dashboard.get("library"))
    for key in ("movie", "series", "episode"):
        try:
            if int(library.get(key) or 0) > 0:
                return True
        except (TypeError, ValueError):
            continue
    return False


async def _invoke_dashboard_worker(worker: Any, *args: Any) -> Any:
    """Run vendor dashboard helpers whether they are sync or async callables."""
    if inspect.iscoroutinefunction(worker):
        return await worker(*args)
    def invoke():
        try:
            from app.core.service_gateway import background_read_queue
        except ImportError:
            queue = nullcontext()
        else:
            queue = background_read_queue(wait_timeout=1.0)
        with queue:
            return worker(*args)

    result = await asyncio.to_thread(invoke)
    if inspect.isawaitable(result):
        return await result
    return result


async def _run_dashboard_worker(worker: Any, *args: Any, timeout: float) -> Any:
    return await asyncio.wait_for(
        _invoke_dashboard_worker(worker, *args),
        timeout=timeout,
    )


async def _build_dashboard_payload(
    stats: Any, user_id: Any = None, previous: dict | None = None,
) -> DashboardRead:
    workers = (
        (stats._fetch_dashboard_core, (user_id,), 8),
        (stats._fetch_users_list, (), 5),
        (stats._fetch_libraries, (), 8),
        (stats._fetch_top_users, (), 5),
        (stats._fetch_trend, (user_id,), 5),
    )
    # The vendor 1.3.74 helpers are synchronous and share one requests/SQLite
    # client. Running those calls concurrently can make every request fail
    # even though each helper succeeds in isolation. Keep sync helpers
    # serialized; async vendor replacements can still run concurrently.
    if any(not inspect.iscoroutinefunction(worker) for worker, _args, _timeout in workers):
        results = []
        for worker, args, timeout in workers:
            try:
                results.append(
                    await _run_dashboard_worker(worker, *args, timeout=timeout)
                )
            except Exception as exc:
                results.append(exc)
    else:
        results = await asyncio.gather(
            *(
                _run_dashboard_worker(worker, *args, timeout=timeout)
                for worker, args, timeout in workers
            ),
            return_exceptions=True,
        )
    defaults = {
        "dashboard": {
            "total_plays": 0,
            "active_users": 0,
            "total_duration": 0,
            "library": {"movie": None, "series": None, "episode": None},
            "library_status": {
                "state": "unavailable",
                "message": "Emby 媒体库统计暂不可用",
            },
        },
        "users": [],
        "libraries": [],
        "top_users": [],
        "trend": {},
    }
    previous = previous or {}
    old_data = previous.get("data") or {}
    old_sections = previous.get("sections") or {}
    payload, sections = {}, {}
    now = time.time()
    for (key, default), result in zip(defaults.items(), results):
        valid = not isinstance(result, BaseException) and isinstance(result, type(default))
        state = _safe_dict(result.get("library_status")).get("state", "ready") if valid and key == "dashboard" else "ready"
        if state == "unavailable":
            valid = False
        if valid:
            payload[key] = result
            sections[key] = {
                "state": state,
                "updated_at": now if state == "ready" else
                    (old_sections.get(key) or {}).get("updated_at", previous.get("ts", 0)),
            }
        else:
            old_status = old_sections.get(key) or {}
            available = key in old_data and old_status.get("state") != "unavailable"
            payload[key] = copy.deepcopy(old_data[key] if available else default)
            sections[key] = {
                "state": "stale" if available else "unavailable",
                "updated_at": old_status.get("updated_at", previous.get("ts", 0)) if available else 0,
            }
    return DashboardRead(payload, sections)


async def _refresh_dashboard_cache(stats: Any, silent: bool = True) -> bool:
    cache = stats._dashboard_cache
    if time.monotonic() < cache.get("retry_after", 0):
        return False
    lock = _get_refresh_lock()
    if lock.locked():
        return False
    async with lock:
        try:
            if not silent:
                print("[🔥 预热] 开始预热仪表盘缓存...", flush=True)
            result = await _build_dashboard_payload(stats, None, cache)
            cache["data"] = result.data
            cache["sections"] = result.sections
            cache["retry_after"] = 0 if result.complete else time.monotonic() + _RETRY_BACKOFF
            if result.complete:
                cache["ts"] = time.time()
            else:
                failed = [key for key, value in result.sections.items() if value["state"] != "ready"]
                logger.warning("[EP-DASH] partial_refresh sections=%s", ",".join(failed))
            if not silent and result.complete:
                print(
                    f"[🔥 预热] 仪表盘缓存预热完成！媒体库: {len(result.data.get('libraries') or [])} 个, "
                    f"用户: {len(result.data.get('users') or [])} 个",
                    flush=True,
                )
            return result.complete
        except Exception as exc:
            if not silent:
                print(f"[🔥 预热] 预热失败: {exc}", flush=True)
            logger.warning("[EP-DASH] refresh_failed: %s", exc)
            cache["retry_after"] = time.monotonic() + _RETRY_BACKOFF
            return False


def _schedule_refresh(stats: Any) -> None:
    global _REFRESH_TASK
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    task = _REFRESH_TASK
    if task is not None and not task.done():
        return

    async def _runner() -> None:
        await _refresh_dashboard_cache(stats, silent=True)

    _REFRESH_TASK = loop.create_task(_runner())


def install_dashboard_speed_patch(app: Any | None = None) -> bool:
    global _INSTALLED
    if _INSTALLED:
        return True
    try:
        from app.routers import stats
    except Exception as exc:
        logger.error("[EP-DASH] import_stats_failed: %s", exc)
        return False

    try:
        # Keep vendor soft refresh cadence but allow longer stale serve window.
        if hasattr(stats, "_DASHBOARD_CACHE_TTL"):
            try:
                current = float(getattr(stats, "_DASHBOARD_CACHE_TTL") or 30)
            except Exception:
                current = 30.0
            # Soft TTL used by background refresh loop.
            stats._DASHBOARD_CACHE_TTL = max(current, _SOFT_TTL)

        # Install strict response validation before any permissive count cache can
        # accept a transient HTTP-200/empty payload as a real zero.
        from .dashboard_stats_recovery import install_dashboard_stats_recovery
        install_dashboard_stats_recovery(app, stats)
        from .dashboard_cache_guard import install as install_dashboard_cache_guard
        install_dashboard_cache_guard(stats)
        from .system_monitor_patch import install_system_monitor_patch
        install_system_monitor_patch(app, stats)

        original_init = getattr(stats, "api_dashboard_init", None)
        original_preload = getattr(stats, "preload_dashboard_cache", None)
        original_preload_status = getattr(stats, "api_preload_status", None)
        if original_init is None:
            logger.error("[EP-DASH] api_dashboard_init_missing")
            return False

        async def api_dashboard_init(request, user_id=None, user=None):  # type: ignore[no-untyped-def]
            if user_id:
                result = await _build_dashboard_payload(stats, user_id)
                return {
                    "status": "success", "data": result.data, "cached": False,
                    "cache_age": 0, "stale": not result.complete,
                    "degraded": not result.complete, "sections": result.sections,
                }
            now = time.time()
            cache = getattr(stats, "_dashboard_cache", None) or {}
            data = cache.get("data")
            ts = float(cache.get("ts") or 0.0)
            age = now - ts if ts else 10**9
            sections = cache.get("sections") or {}
            degraded = any(section.get("state") != "ready" for section in sections.values())

            if isinstance(data, dict):
                if age >= _SOFT_TTL or degraded:
                    _schedule_refresh(stats)
                return {
                    "status": "success",
                    "data": data,
                    "cached": True,
                    "cache_age": round(age, 2),
                    "stale": age >= _SOFT_TTL or degraded,
                    "degraded": degraded,
                    "sections": sections,
                }

            if _get_refresh_lock().locked():
                async with _get_refresh_lock():
                    pass
            if not isinstance(stats._dashboard_cache.get("data"), dict):
                await _refresh_dashboard_cache(stats)
            cache = stats._dashboard_cache
            sections = cache.get("sections") or {}
            degraded = not sections or any(section.get("state") != "ready" for section in sections.values())
            return {
                "status": "success", "data": cache.get("data") or {},
                "cached": False, "cache_age": 0, "stale": degraded,
                "degraded": degraded, "sections": sections,
            }

        async def preload_dashboard_cache(silent: bool = False):  # type: ignore[no-untyped-def]
            return await _refresh_dashboard_cache(stats, silent=silent)

        async def api_preload_status(request, user=None):  # type: ignore[no-untyped-def]
            cache = getattr(stats, "_dashboard_cache", None) or {}
            data = cache.get("data")
            ts = float(cache.get("ts") or 0.0)
            age = round(time.time() - ts, 2) if ts else 0
            return {
                "status": "success",
                "data": {
                    "cached": bool(data),
                    "cache_age": age,
                    "cache_ttl": _HARD_TTL,
                    "soft_ttl": _SOFT_TTL,
                    "sections": cache.get("sections") or {},
                    "libraries_count": len((data or {}).get("libraries") or []) if data else 0,
                    "users_count": len((data or {}).get("users") or []) if data else 0,
                },
            }

        # Replace module callables used by FastAPI route endpoints.
        stats.api_dashboard_init = api_dashboard_init
        stats.preload_dashboard_cache = preload_dashboard_cache
        if original_preload_status is not None:
            stats.api_preload_status = api_preload_status

        # Patch already-bound FastAPI routes.
        target_app = app
        if target_app is None:
            try:
                from app.main import app as target_app
            except Exception:
                target_app = None
        if target_app is not None:
            for route in list(getattr(target_app, "routes", []) or []):
                endpoint = getattr(route, "endpoint", None)
                path = getattr(route, "path", "")
                if endpoint is original_init or path == "/api/dashboard/init":
                    route.endpoint = api_dashboard_init
                    dependant = getattr(route, "dependant", None)
                    if dependant is not None:
                        dependant.call = api_dashboard_init
                if original_preload_status is not None and (
                    endpoint is original_preload_status or path == "/api/dashboard/preload_status"
                ):
                    route.endpoint = api_preload_status
                    dependant = getattr(route, "dependant", None)
                    if dependant is not None:
                        dependant.call = api_preload_status

        # Kick a background refresh soon after install so first open is warm.
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                loop.create_task(_refresh_dashboard_cache(stats, silent=True))
            else:
                loop.create_task(_refresh_dashboard_cache(stats, silent=True))
        except Exception:
            pass

        _INSTALLED = True
        print(
            f"[EP-DASH] speed_patch_installed soft_ttl={_SOFT_TTL} hard_ttl={_HARD_TTL} strict_stats_recovery=1",
            flush=True,
        )
        if target_app is not None:
            try:
                target_app.state.ep_dashboard_speed_patch = "installed"
            except Exception:
                pass
        return True
    except Exception as exc:
        logger.error("[EP-DASH] install_failed: %s", exc)
        print(f"[EP-DASH] install_failed: {exc}", flush=True)
        return False
