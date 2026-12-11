"""Fix homepage calendar empty state and destructive cache wipe.

Vendor bug chain:
1) calendar service reads emby_api_key only from config.json (often empty while ENV has key)
2) `_get_emby_continuing_series()` returns []
3) `_get_weekly_calendar_internal()` calls `_clean_deleted_series_cache([])`
4) empty continuing list makes cleanup treat *all* cached series as deleted
5) SQLite week rows are wiped, UI shows "今天没有剧集更新"
6) empty payload can stay in memory cache for up to calendar_cache_ttl

This patch:
- Ensures env EMBY_API_KEY/EMBY_HOST are visible to calendar cfg lookups
- Blocks destructive cleanup when continuing series list is empty/failed
- Serves SQLite fallback when weekly payload is empty
- Avoids long-lived empty memory cache
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import date, timedelta
from typing import Any

logger = logging.getLogger(__name__)
_INSTALLED = False
_STATUS_PRIORITY = {"missing": 0, "today": 1, "ready": 2, "upcoming": 3}
_MAX_CALENDAR_NUMBER = 1_000_000


def _ensure_emby_cfg_from_env() -> None:
    """Make sure calendar service can see Emby credentials from ENV."""
    try:
        from app.core.config import cfg
    except Exception:
        return
    try:
        # cfg may be dict-like helper
        current_key = ""
        current_host = ""
        if hasattr(cfg, "get"):
            current_key = str(cfg.get("emby_api_key") or "")
            current_host = str(cfg.get("emby_host") or "")
        env_key = str(os.environ.get("EMBY_API_KEY") or os.environ.get("emby_api_key") or "").strip()
        env_host = str(os.environ.get("EMBY_HOST") or os.environ.get("emby_host") or "").strip()
        if not current_key and env_key:
            if hasattr(cfg, "set"):
                cfg.set("emby_api_key", env_key)
            elif isinstance(cfg, dict):
                cfg["emby_api_key"] = env_key
            else:
                # common pattern: cfg._data
                data = getattr(cfg, "_data", None)
                if isinstance(data, dict):
                    data["emby_api_key"] = env_key
        if not current_host and env_host:
            if hasattr(cfg, "set"):
                cfg.set("emby_host", env_host)
            elif isinstance(cfg, dict):
                cfg["emby_host"] = env_host
            else:
                data = getattr(cfg, "_data", None)
                if isinstance(data, dict):
                    data["emby_host"] = env_host
    except Exception as exc:
        logger.debug("[EP-CAL] ensure_emby_cfg_failed: %s", exc)


def _parse_item(status: Any, data_json: Any, air_date: str | None = None) -> dict[str, Any] | None:
    try:
        item = json.loads(data_json) if isinstance(data_json, str) else dict(data_json or {})
    except Exception:
        return None
    if not isinstance(item, dict):
        return None
    if status and not item.get("status"):
        item["status"] = status
    if air_date and not item.get("air_date"):
        item["air_date"] = air_date
    return item


def _is_empty_week(payload: Any) -> bool:
    if not isinstance(payload, dict):
        return True
    if payload.get("error"):
        return False
    days = payload.get("days")
    if not isinstance(days, list) or not days:
        return True
    return not any(isinstance(d, dict) and d.get("items") for d in days)


def _calendar_int(value: Any) -> int | None:
    """Return a bounded non-negative calendar number without coercing objects."""
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        number = value
    elif isinstance(value, str) and value.strip().isdigit():
        number = int(value.strip())
    else:
        return None
    return number if 0 <= number <= _MAX_CALENDAR_NUMBER else None


def _calendar_series_key(item: dict[str, Any]) -> str | None:
    """Mirror the vendor key: prefer tmdb_id, then series_id."""
    value = item.get("tmdb_id") or item.get("series_id")
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        return None
    key = str(value).strip()
    return key or None


def _calendar_status(value: Any) -> str:
    status = str(value or "").strip().lower()
    return status if status in _STATUS_PRIORITY else "upcoming"


def _calendar_item_sort_key(item: dict[str, Any]) -> tuple[int, int, str]:
    raw_episode = item.get("episode")
    first_part = str(raw_episode).split("-", 1)[0].strip() if raw_episode is not None else ""
    episode = _calendar_int(first_part)
    return (
        0 if episode is not None else 1,
        episode if episode is not None else _MAX_CALENDAR_NUMBER + 1,
        str(item.get("series_name") or ""),
    )


def _merge_calendar_day_items(items: Any) -> list[dict[str, Any]]:
    """Apply the vendor weekly aggregation contract to one day's raw rows."""
    grouped: dict[tuple[str, int], list[tuple[int, dict[str, Any]]]] = {}
    standalone: list[dict[str, Any]] = []

    for raw_item in items if isinstance(items, list) else []:
        if not isinstance(raw_item, dict):
            continue
        item = dict(raw_item)
        item["status"] = _calendar_status(item.get("status"))
        series_key = _calendar_series_key(item)
        season = _calendar_int(item.get("season"))
        episode = _calendar_int(item.get("episode"))
        if series_key is None or season is None or episode is None:
            # Invalid or identifier-less rows stay independent. This avoids both
            # accidental cross-series merging and exceptions on hostile JSON.
            standalone.append(item)
            continue
        grouped.setdefault((series_key, season), []).append((episode, item))

    merged_items: list[dict[str, Any]] = []
    for (_series_key, season), group in grouped.items():
        sorted_group = sorted(group, key=lambda pair: pair[0])
        if not sorted_group:
            continue
        unique_episodes = sorted({episode for episode, _item in sorted_group})
        first_episode = unique_episodes[0]
        last_episode = unique_episodes[-1]
        merged = dict(sorted_group[0][1])
        merged["season"] = season
        merged["episode"] = first_episode if len(unique_episodes) == 1 else f"{first_episode}-{last_episode}"
        if len(unique_episodes) > 1:
            merged["ep_name"] = None
        merged["status"] = min(
            (_calendar_status(item.get("status")) for _episode, item in sorted_group),
            key=lambda status: _STATUS_PRIORITY[status],
        )
        merged_items.append(merged)

    merged_items.extend(standalone)
    return sorted(merged_items, key=_calendar_item_sort_key)


def _fallback_week_metadata(start: date, end: date, service: Any | None = None) -> dict[str, Any]:
    """Supply fields expected by the vendor calendar page, not only dashboard days."""
    emby_url = ""
    current_ttl = 86400
    try:
        from app.core.config import cfg

        emby_url = str(cfg.get("emby_public_url") or cfg.get("emby_host") or "").rstrip("/")
        current_ttl = int(cfg.get("calendar_cache_ttl") or 86400)
    except Exception:
        pass
    return {
        "emby_url": emby_url,
        "server_id": str(getattr(service, "_server_id", "") or ""),
        "date_range": f"{start:%m/%d} - {end:%m/%d}",
        "current_ttl": current_ttl,
    }


def _build_week_from_db(week_offset: int = 0, service: Any | None = None) -> dict[str, Any] | None:
    try:
        from app.core.database import SYSTEM_DB_PATH, get_db_connection
    except Exception as exc:
        logger.warning("[EP-CAL] db_import_failed: %s", exc)
        return None

    try:
        target = date.today() + timedelta(weeks=int(week_offset or 0))
        start = target - timedelta(days=target.weekday())
        end = start + timedelta(days=6)
        start_s, end_s = start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")

        with get_db_connection(SYSTEM_DB_PATH) as conn:
            rows = conn.execute(
                "SELECT air_date, status, data_json FROM tv_calendar_cache WHERE air_date >= ? AND air_date <= ?",
                (start_s, end_s),
            ).fetchall()

        week_map: dict[str, list[dict[str, Any]]] = {}
        for air_date, status, data_json in rows or []:
            item = _parse_item(status, data_json, air_date=str(air_date or ""))
            if not item:
                continue
            air = str(item.get("air_date") or air_date or "").strip()
            if not air:
                continue
            week_map.setdefault(air, []).append(item)

        if not any(week_map.values()):
            return None

        weekday_cn = ["周一", "周二", "周三", "周四", "周五", "周六", "周日"]
        today_s = date.today().strftime("%Y-%m-%d")
        days = []
        for i in range(7):
            d = start + timedelta(days=i)
            ds = d.strftime("%Y-%m-%d")
            items = _merge_calendar_day_items(week_map.get(ds, []))

            days.append(
                {
                    "date": ds,
                    "weekday_cn": weekday_cn[i],
                    "is_today": ds == today_s,
                    "items": items,
                }
            )
        return {
            "days": days,
            **_fallback_week_metadata(start, end, service=service),
            "source": "sqlite_fallback",
        }
    except Exception as exc:
        logger.warning("[EP-CAL] build_week_from_db_failed: %s", exc)
        return None


def _purge_empty_memory_cache(service: Any) -> None:
    cache = getattr(service, "_cache", None)
    lock = getattr(service, "_cache_lock", None)
    if not isinstance(cache, dict):
        return

    def _do() -> None:
        for key, value in list(cache.items()):
            data = value.get("data") if isinstance(value, dict) else None
            if _is_empty_week(data):
                cache.pop(key, None)

    try:
        if lock is not None:
            with lock:
                _do()
        else:
            _do()
    except Exception:
        pass


def _store_memory_cache(service: Any, week_offset: int, payload: dict[str, Any]) -> None:
    cache = getattr(service, "_cache", None)
    lock = getattr(service, "_cache_lock", None)
    if not isinstance(cache, dict):
        return
    item = {"time": time.time(), "data": payload}
    try:
        key = int(week_offset or 0)
        if lock is not None:
            with lock:
                cache[key] = item
        else:
            cache[key] = item
    except Exception:
        pass


def install_calendar_fix_patch(app: Any | None = None) -> bool:
    global _INSTALLED
    if _INSTALLED:
        return True

    try:
        from app.services.calendar_service import calendar_service
    except Exception as exc:
        logger.error("[EP-CAL] import_failed: %s", exc)
        print(f"[EP-CAL] import_failed: {exc}", flush=True)
        return False

    _ensure_emby_cfg_from_env()

    # 1.3.82 owns durable weekly receipts, errors and background work. The old
    # offset-keyed fallback/exception suppression would undo those guarantees.
    if callable(getattr(calendar_service, "request_weekly_calendar", None)):
        from .calendar_batch_patch import install as install_calendar_batches
        install_calendar_batches(calendar_service, app)
        _INSTALLED = True
        if app is not None:
            app.state.ep_calendar_fix_patch = "native_1_3_82_with_env_compat"
        logger.info("[EP-CAL] native weekly jobs active; retained ENV compatibility")
        return True

    # 1) Never wipe SQLite calendar rows when continuing list is empty/failed.
    original_clean = getattr(calendar_service, "_clean_deleted_series_cache", None)
    if callable(original_clean):
        def safe_clean_deleted_series_cache(continuing_series=None):  # type: ignore[no-untyped-def]
            if not continuing_series:
                print("[EP-CAL] skip_clean empty_continuing_series", flush=True)
                return None
            try:
                return original_clean(continuing_series)
            except TypeError:
                return original_clean()
        calendar_service._clean_deleted_series_cache = safe_clean_deleted_series_cache  # type: ignore[method-assign]

    # 2) Ensure env credentials before Emby lookups.
    original_get_continuing = getattr(calendar_service, "_get_emby_continuing_series", None)
    if callable(original_get_continuing):
        def safe_get_emby_continuing_series():  # type: ignore[no-untyped-def]
            _ensure_emby_cfg_from_env()
            try:
                result = original_get_continuing()
            except Exception as exc:
                logger.warning("[EP-CAL] continuing_series_failed: %s", exc)
                return []
            return result or []
        calendar_service._get_emby_continuing_series = safe_get_emby_continuing_series  # type: ignore[method-assign]

    original_get_admin = getattr(calendar_service, "_get_admin_id", None)
    if callable(original_get_admin):
        def safe_get_admin_id():  # type: ignore[no-untyped-def]
            _ensure_emby_cfg_from_env()
            return original_get_admin()
        calendar_service._get_admin_id = safe_get_admin_id  # type: ignore[method-assign]

    # 3) Wrap weekly API with sqlite fallback + no empty cache retention.
    original_weekly = getattr(calendar_service, "get_weekly_calendar", None)
    if not callable(original_weekly):
        logger.error("[EP-CAL] get_weekly_calendar_missing")
        return False

    def get_weekly_calendar(force_refresh: bool = False, week_offset: int = 0):  # type: ignore[no-untyped-def]
        _ensure_emby_cfg_from_env()
        _purge_empty_memory_cache(calendar_service)

        result = None
        try:
            result = original_weekly(force_refresh=force_refresh, week_offset=week_offset)
        except TypeError:
            result = original_weekly(force_refresh, week_offset)
        except Exception as exc:
            logger.warning("[EP-CAL] weekly_failed: %s", exc)
            result = {"error": str(exc), "days": []}

        if not _is_empty_week(result):
            return result

        fallback = _build_week_from_db(week_offset=week_offset, service=calendar_service)
        if fallback and not _is_empty_week(fallback):
            if isinstance(result, dict):
                for key in ("emby_url", "server_id", "date_range", "current_ttl"):
                    if result.get(key) not in (None, ""):
                        fallback[key] = result[key]
            _store_memory_cache(calendar_service, week_offset, fallback)
            print(
                f"[EP-CAL] sqlite_fallback week_offset={week_offset} "
                f"today_items={sum(len(d.get('items') or []) for d in fallback.get('days') or [] if d.get('is_today'))}",
                flush=True,
            )
            return fallback

        # Don't keep poisoning memory with empty weeks.
        _purge_empty_memory_cache(calendar_service)
        return result if isinstance(result, dict) else {"days": []}

    calendar_service.get_weekly_calendar = get_weekly_calendar  # type: ignore[method-assign]

    # Kick a non-blocking rebuild attempt so wiped DB can repopulate.
    try:
        import threading

        def _rebuild() -> None:
            try:
                time.sleep(2)
                _ensure_emby_cfg_from_env()
                payload = calendar_service.get_weekly_calendar(force_refresh=True, week_offset=0)
                days = (payload or {}).get("days") if isinstance(payload, dict) else []
                total = 0
                if isinstance(days, list):
                    total = sum(len((d or {}).get("items") or []) for d in days)
                print(f"[EP-CAL] rebuild_attempt items={total}", flush=True)
            except Exception as exc:
                print(f"[EP-CAL] rebuild_attempt_failed: {exc}", flush=True)

        threading.Thread(target=_rebuild, name="ep-cal-rebuild", daemon=True).start()
    except Exception:
        pass

    _INSTALLED = True
    print("[EP-CAL] calendar_fix_patch_installed", flush=True)
    if app is not None:
        try:
            app.state.ep_calendar_fix_patch = "installed"
        except Exception:
            pass
    return True
