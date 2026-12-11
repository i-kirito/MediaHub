"""Speed up homepage "媒体库质量" card.

Vendor `/api/insight/quality` can cold-scan 10k+ Emby movies and block the request.
Observed issues:
1) cache miss waits for full scan
2) concurrent homepage opens start multiple full scans
3) frontend has no local cache, so card stays on skeleton until scan finishes

This patch:
- serves last good GLOBAL_CACHE immediately (stale-while-revalidate)
- single-flight background refresh
- optional startup warm
"""

from __future__ import annotations

import logging
import json
import os
import threading
import time
from collections import deque
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

_SOFT_TTL = 6 * 3600          # prefer refresh after 6h
_HARD_TTL = 7 * 24 * 3600     # still serve up to 7d stale rather than block UI
_CACHE_VERSION = 1
_DEFAULT_CACHE_PATH = Path(
    os.environ.get("EP_QUALITY_CACHE_PATH", "/workspace/data/quality_speed_cache.json")
)
_REFRESH_LOCK = threading.Lock()
_PERSIST_LOCK = threading.Lock()
_REFRESH_THREAD: threading.Thread | None = None
_INSTALLED = False
_PAGE_SIZE = 400
_MAX_INFLIGHT_PAGES = 3
_MAX_PAGE_ATTEMPTS = 3
_PAGE_WAIT_SECONDS = 180
_BOOT_WARM_DELAY_SECONDS = float(
    os.environ.get("EP_QUALITY_BOOT_WARM_DELAY_SECONDS", "90")
)


def _empty_movies() -> dict[str, list[dict[str, Any]]]:
    return {
        "4k": [],
        "1080p": [],
        "720p": [],
        "sd": [],
        "hevc": [],
        "h264": [],
        "av1": [],
        "other_codec": [],
        "dolby_vision": [],
        "hdr10": [],
        "sdr": [],
    }


def _ignore_set(insight: Any) -> set[str]:
    cache = getattr(insight, "_ignore_cache", None)
    if not isinstance(cache, dict):
        return set()
    now = time.time()
    cached = cache.get("set")
    try:
        age = now - float(cache.get("ts") or 0)
    except (TypeError, ValueError):
        age = 10**9
    ttl = float(getattr(insight, "_IGNORE_CACHE_TTL", 60) or 60)
    if isinstance(cached, set) and age <= ttl:
        return cached
    try:
        rows = insight.query_db("SELECT item_id FROM insight_ignores") or []
        values = {
            str(row["item_id"])
            for row in rows
            if isinstance(row, dict) and row.get("item_id") is not None
        }
    except Exception as exc:
        logger.warning("[EP-QUALITY] ignore_filter_failed: %s", exc)
        return cached if isinstance(cached, set) else set()
    cache["set"] = values
    cache["ts"] = now
    return values


def _filter_stats(insight: Any, stats: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(stats, dict):
        return stats
    ignored = _ignore_set(insight)
    if not ignored:
        return stats
    movies = stats.get("movies")
    if not isinstance(movies, dict):
        return stats
    filtered = dict(stats)
    filtered["movies"] = {
        key: [
            movie
            for movie in (items or [])
            if not isinstance(movie, dict)
            or str(movie.get("Id") or "") not in ignored
        ]
        for key, items in movies.items()
    }
    return filtered


def _summary_counts(data: dict[str, Any] | None) -> dict[str, int]:
    movies = (data or {}).get("movies") or {}
    out = {}
    for key in ("4k", "1080p", "720p", "sd", "hevc", "h264"):
        val = movies.get(key) or []
        out[key] = len(val) if isinstance(val, list) else int(val or 0)
    return out


def _cache_age(insight: Any) -> float:
    cache = getattr(insight, "GLOBAL_CACHE", {}) or {}
    ts = float(cache.get("last_scan_time") or 0)
    if ts <= 0:
        return 10**9
    return max(0.0, time.time() - ts)


def _cached_payload(insight: Any) -> dict[str, Any] | None:
    cache = getattr(insight, "GLOBAL_CACHE", {}) or {}
    stats = cache.get("quality_stats")
    if not isinstance(stats, dict) or not stats:
        return None
    # Reuse vendor ignore filter when available.
    get_filtered = None
    # scan_library_quality defines nested helper; we approximate by returning raw stats
    # and letting route-level code filter if needed. For homepage counts this is enough.
    try:
        # Prefer currently cached filtered-ready structure.
        if "movies" in stats:
            filtered = _filter_stats(insight, stats) or stats
            return {
                "status": "success",
                "data": filtered,
                "cached": True,
                "cache_age": round(_cache_age(insight), 2),
                "summary": _summary_counts(filtered),
            }
    except Exception:
        pass
    return {
        "status": "success",
        "data": _filter_stats(insight, stats) or stats,
        "cached": True,
        "cache_age": round(_cache_age(insight), 2),
    }


def _write_quality_cache(
    stats: dict[str, Any],
    saved_at: float,
    cache_path: Path | str | None = None,
) -> bool:
    """Persist the last good quality snapshot without replacing a valid file on failure."""
    if not isinstance(stats, dict) or not stats:
        return False
    path = Path(cache_path or _DEFAULT_CACHE_PATH)
    payload = {
        "version": _CACHE_VERSION,
        "saved_at": float(saved_at),
        "quality_stats": stats,
    }
    temporary = path.with_name(path.name + ".tmp")
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        encoded = json.dumps(
            payload,
            ensure_ascii=False,
            separators=(",", ":"),
        )
    except (TypeError, ValueError):
        return False
    try:
        with _PERSIST_LOCK:
            temporary.write_text(encoded, encoding="utf-8")
            temporary.replace(path)
        return True
    except OSError as exc:
        logger.warning("[EP-QUALITY] cache_write_failed: %s", exc)
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
        return False


def _load_quality_cache(
    insight: Any,
    cache_path: Path | str | None = None,
    *,
    now: float | None = None,
) -> bool:
    """Rehydrate the GLOBAL_CACHE so a restart does not immediately rescan 10k+ items."""
    path = Path(cache_path or _DEFAULT_CACHE_PATH)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError, TypeError):
        return False
    if not isinstance(payload, dict) or payload.get("version") != _CACHE_VERSION:
        return False
    stats = payload.get("quality_stats")
    try:
        saved_at = float(payload.get("saved_at") or 0)
    except (TypeError, ValueError):
        return False
    current = float(now if now is not None else time.time())
    if not isinstance(stats, dict) or not stats or saved_at <= 0:
        return False
    if current - saved_at > _HARD_TTL:
        return False

    cache = getattr(insight, "GLOBAL_CACHE", None)
    if not isinstance(cache, dict):
        cache = {}
        setattr(insight, "GLOBAL_CACHE", cache)
    existing_ts = 0.0
    try:
        existing_ts = float(cache.get("last_scan_time") or 0)
    except (TypeError, ValueError):
        pass
    if existing_ts >= saved_at and cache.get("quality_stats"):
        return False
    cache["quality_stats"] = stats
    cache["last_scan_time"] = saved_at
    return True


def _persist_cached_payload(insight: Any) -> bool:
    cache = getattr(insight, "GLOBAL_CACHE", {}) or {}
    stats = cache.get("quality_stats")
    if not isinstance(stats, dict) or not stats:
        return False
    try:
        saved_at = float(cache.get("last_scan_time") or time.time())
    except (TypeError, ValueError):
        saved_at = time.time()
    return _write_quality_cache(stats, saved_at)


def _persist_cached_payload_async(insight: Any) -> None:
    try:
        threading.Thread(
            target=_persist_cached_payload,
            args=(insight,),
            name="ep-quality-cache-save",
            daemon=True,
        ).start()
    except Exception as exc:
        logger.warning("[EP-QUALITY] cache_save_schedule_failed: %s", exc)


def _fetch_total_count(insight: Any, host: str, key: str) -> int:
    headers = {"X-Emby-Token": key, "Accept": "application/json"}
    url = (
        f"{host}/emby/Items?Recursive=true&IncludeItemTypes=Movie"
        "&Limit=0&EnableImages=false&EnableUserData=false"
    )
    last_error: Exception | None = None
    for attempt in range(3):
        try:
            response = insight.requests.get(url, headers=headers, timeout=(5, 25))
            if response.status_code != 200:
                raise RuntimeError(f"获取电影总数失败: HTTP {response.status_code}")
            payload = response.json()
            total = int(payload.get("TotalRecordCount") or 0)
            return max(0, total)
        except Exception as exc:
            last_error = exc
            if attempt < 2:
                time.sleep(5 * (attempt + 1))
    raise RuntimeError(f"获取电影总数失败: {last_error}")


def _scan_quality_streaming(insight: Any) -> dict[str, Any]:
    """Scan pages with bounded memory and per-page retries.

    The vendor implementation collects every raw Emby item before processing
    and aborts the whole scan when its global 300-second future window closes.
    This version processes each completed page immediately, bounds in-flight
    requests, and retries only the failed pages.
    """
    required = (
        "get_emby_auth",
        "requests",
        "_fetch_items_page",
        "_process_item",
        "_trim_stats_cache",
    )
    missing = [name for name in required if not hasattr(insight, name)]
    if missing:
        raise RuntimeError(f"质量扫描依赖缺失: {', '.join(missing)}")

    host, key = insight.get_emby_auth()
    if not host or not key:
        raise RuntimeError("Emby 未配置")

    total_count = _fetch_total_count(insight, host, key)
    scan_time_str = time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())
    stats: dict[str, Any] = {
        "total_count": total_count,
        "scan_time_str": scan_time_str,
        "movies": _empty_movies(),
    }
    if total_count <= 0:
        insight._trim_stats_cache(stats)
        insight.GLOBAL_CACHE["quality_stats"] = stats
        insight.GLOBAL_CACHE["last_scan_time"] = time.time()
        return {
            "status": "success",
            "data": _filter_stats(insight, stats),
        }

    page_count = (total_count + _PAGE_SIZE - 1) // _PAGE_SIZE
    pending = deque(range(page_count))
    retry = deque()
    attempts: dict[int, int] = {}
    futures: dict[Any, int] = {}
    processed = 0

    with ThreadPoolExecutor(
        max_workers=min(_MAX_INFLIGHT_PAGES, page_count),
        thread_name_prefix="ep-quality-page",
    ) as executor:

        def submit_page(page: int) -> None:
            attempts[page] = attempts.get(page, 0) + 1
            future = executor.submit(
                insight._fetch_items_page,
                host,
                key,
                page * _PAGE_SIZE,
                _PAGE_SIZE,
                2,
            )
            futures[future] = page

        while pending and len(futures) < _MAX_INFLIGHT_PAGES:
            submit_page(pending.popleft())

        while futures or pending or retry:
            if not futures:
                if retry:
                    submit_page(retry.popleft())
                continue

            done, _ = wait(
                tuple(futures),
                timeout=_PAGE_WAIT_SECONDS,
                return_when=FIRST_COMPLETED,
            )
            if not done:
                for future in futures:
                    future.cancel()
                raise RuntimeError("质量盘点分页超时")

            for future in done:
                page = futures.pop(future)
                try:
                    items = future.result(timeout=1)
                except Exception:
                    items = None
                if not items:
                    if attempts[page] < _MAX_PAGE_ATTEMPTS:
                        retry.append(page)
                        continue
                    raise RuntimeError(f"质量盘点分页失败: StartIndex={page * _PAGE_SIZE}")

                for item in items:
                    result = insight._process_item(item)
                    if not result:
                        continue
                    movie = result.get("movie")
                    categories = result.get("categories") or ()
                    for category in categories:
                        bucket = stats["movies"].get(category)
                        if bucket is not None:
                            bucket.append(movie)
                processed += len(items)
                if processed % 1200 < _PAGE_SIZE:
                    print(
                        f"[EP-QUALITY] streamed {processed}/{total_count}",
                        flush=True,
                    )

            while pending and len(futures) < _MAX_INFLIGHT_PAGES:
                submit_page(pending.popleft())

    if processed != total_count:
        raise RuntimeError(f"质量盘点数量不一致: {processed}/{total_count}")

    insight._trim_stats_cache(stats)
    insight.GLOBAL_CACHE["quality_stats"] = stats
    insight.GLOBAL_CACHE["last_scan_time"] = time.time()
    return {
        "status": "success",
        "data": _filter_stats(insight, stats),
    }


def _run_vendor_scan(insight: Any, request: Any, user: Any = None) -> dict[str, Any]:
    return _scan_quality_streaming(insight)


def _schedule_refresh(insight: Any, request: Any, user: Any = None) -> None:
    global _REFRESH_THREAD
    if _REFRESH_THREAD is not None and _REFRESH_THREAD.is_alive():
        return

    def _worker() -> None:
        if not _REFRESH_LOCK.acquire(blocking=False):
            return
        try:
            # Build a tiny request-like object if needed is hard; reuse provided request.
            print("[EP-QUALITY] background_refresh_start", flush=True)
            # Force refresh by monkeypatching query param access is fragile; call original
            # with a wrapper request that reports force_refresh=false first to fill cache
            # only when empty, else true when soft-expired.
            class _Req:
                def __init__(self, base, force: bool):
                    self._base = base
                    self._force = force

                @property
                def query_params(self):
                    class _QP(dict):
                        def get(self, key, default=None):
                            if key == "force_refresh":
                                return "true" if force else "false"
                            try:
                                return base_qp.get(key, default)
                            except Exception:
                                return default
                    force = self._force
                    base_qp = getattr(self._base, "query_params", {}) or {}
                    return _QP()

            age = _cache_age(insight)
            force = age >= _SOFT_TTL
            req = _Req(request, force=force)
            result = _run_vendor_scan(insight, req, user=user)
            ok = isinstance(result, dict) and result.get("status") == "success"
            if ok:
                _persist_cached_payload_async(insight)
            print(f"[EP-QUALITY] background_refresh_done ok={ok} age_before={round(age,1)}", flush=True)
        except Exception as exc:
            print(f"[EP-QUALITY] background_refresh_failed: {exc}", flush=True)
            logger.warning("[EP-QUALITY] refresh_failed: %s", exc)
        finally:
            _REFRESH_LOCK.release()

    _REFRESH_THREAD = threading.Thread(target=_worker, name="ep-quality-refresh", daemon=True)
    _REFRESH_THREAD.start()


def install_quality_speed_patch(app: Any | None = None) -> bool:
    global _INSTALLED
    if _INSTALLED:
        return True
    try:
        from app.routers import insight
    except Exception as exc:
        logger.error("[EP-QUALITY] import_failed: %s", exc)
        print(f"[EP-QUALITY] import_failed: {exc}", flush=True)
        return False

    original = getattr(insight, "scan_library_quality", None)
    if original is None:
        logger.error("[EP-QUALITY] scan_library_quality_missing")
        return False

    # Keep original for background forced rebuilds.
    insight._ep_original_scan_library_quality = original

    # Extend vendor expire window so natural hits last longer too.
    try:
        current = float(getattr(insight, "CACHE_EXPIRE_SECONDS", 86400) or 86400)
        insight.CACHE_EXPIRE_SECONDS = max(current, float(_SOFT_TTL))
    except Exception:
        pass

    def scan_library_quality(request, user=None):  # type: ignore[no-untyped-def]
        # Explicit force path still goes through vendor, but single-flight.
        try:
            force = str((getattr(request, "query_params", {}) or {}).get("force_refresh", "")).lower() == "true"
        except Exception:
            force = False

        cached = _cached_payload(insight)
        age = _cache_age(insight)

        if cached and not force:
            if age >= _SOFT_TTL:
                _schedule_refresh(insight, request, user=user)
            # Attach stale marker for clients.
            cached = dict(cached)
            cached["stale"] = age >= _SOFT_TTL
            cached["cache_ttl"] = _SOFT_TTL
            return cached

        if cached and force:
            # Don't block UI hard-refresh if a scan is already running; kick/ensure refresh and return stale.
            _schedule_refresh(insight, request, user=user)
            out = dict(cached)
            out["stale"] = True
            out["refreshing"] = True
            return out

        # No cache: if refresh already running, return a lightweight pending payload instead of stacking scans.
        if _REFRESH_THREAD is not None and _REFRESH_THREAD.is_alive():
            return {
                "status": "success",
                "data": {
                    "total_count": 0,
                    "scan_time_str": "",
                    "movies": {"4k": [], "1080p": [], "720p": [], "sd": [], "hevc": [], "h264": []},
                },
                "cached": False,
                "refreshing": True,
                "message": "质量盘点进行中",
            }

        # First fill runs in the background so the page never blocks on a
        # multi-minute Emby scan. The persisted cache makes later boots instant.
        _schedule_refresh(insight, request, user=user)
        return {
            "status": "success",
            "data": {
                "total_count": 0,
                "scan_time_str": "",
                "movies": _empty_movies(),
            },
            "cached": False,
            "refreshing": True,
            "message": "质量盘点进行中",
        }

    insight.scan_library_quality = scan_library_quality

    # Patch already-bound route endpoint if present.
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
            if endpoint is original or path == "/api/insight/quality":
                route.endpoint = scan_library_quality
                dependant = getattr(route, "dependant", None)
                if dependant is not None:
                    dependant.call = scan_library_quality

    # Warm in background shortly after boot if cache empty.
    loaded = _load_quality_cache(insight)
    if loaded:
        print("[EP-QUALITY] persisted_cache_loaded", flush=True)

    def _warm() -> None:
        try:
            time.sleep(_BOOT_WARM_DELAY_SECONDS)
            cache = getattr(insight, "GLOBAL_CACHE", {}) or {}
            if cache.get("quality_stats"):
                return
            class _BootReq:
                query_params = {"force_refresh": "false"}
            print("[EP-QUALITY] boot_warm_start", flush=True)
            _schedule_refresh(insight, _BootReq(), user=None)
        except Exception as exc:
            print(f"[EP-QUALITY] boot_warm_failed: {exc}", flush=True)

    threading.Thread(target=_warm, name="ep-quality-warm", daemon=True).start()

    _INSTALLED = True
    print(
        f"[EP-QUALITY] speed_patch_installed soft_ttl={_SOFT_TTL} hard_ttl={_HARD_TTL}",
        flush=True,
    )
    if target_app is not None:
        try:
            target_app.state.ep_quality_speed_patch = "installed"
        except Exception:
            pass
    return True
