"""Use the official episode-group protocol without discarding Refiner features.

The upstream module and its group CRUD/preview/resolver stay unmodified. One
Refiner cache and scheduler remain authoritative for both scans and transfers.
Only series with an explicitly selected, matching TMDB group use the official
resolver; unconfigured series retain their existing inference/anomaly rules.
"""
from __future__ import annotations

import asyncio
from overlay.gap_read_coordination import official_read
from datetime import date
import logging
from typing import Any

log = logging.getLogger(__name__)
_app: Any = None
SETTINGS_CACHE_KEY = "__official_gap_series_settings__"
GROUP_PATHS = {
    "/api/gaps/series/{series_id}/episode-groups",
    "/api/gaps/episode-groups/{group_id}/preview",
    "/api/gaps/series/{series_id}/episode-group",
}


def install_before_main() -> None:
    """Prevent the upstream import timer starting a second scanner/cache."""
    from app.routers import gaps as official
    official._start_background_gap_sync = lambda: None
    # 1.3.81+ renamed the scheduler; the local scanner remains the sole owner.
    if hasattr(official, "start_gap_scheduler"):
        official.start_gap_scheduler = lambda: None
    # Legacy toolbox/task entry points must share the same scan lock/cache too.
    official.run_scan_task = request_scan
    official.run_verify_task = request_scan


def request_scan() -> bool:
    from overlay.refiner_engine.routers import gaps
    loop = getattr(getattr(_app, "state", None), "ep_refiner_tg_loop", None)
    if loop is None or not loop.is_running():
        log.info("[OFFICIAL-GAPS] scan deferred: application loop not ready")
        return False

    async def start() -> bool:
        return gaps.start_gap_scan_if_idle("准备扫描")

    try:
        running = asyncio.get_running_loop()
    except RuntimeError:
        running = None
    if running is loop:
        return gaps.start_gap_scan_if_idle("准备扫描")
    return asyncio.run_coroutine_threadsafe(start(), loop).result(timeout=5)


def attach(app: Any) -> None:
    global _app
    _app = app
    app.state.ep_official_gap_adapter = "installed"


async def scan_configured_group(
    series: dict, lib: dict, ignored: set[str], episodes: list[dict],
    scan_cache: dict | None,
) -> tuple[bool, dict | None]:
    """Return (handled, row); exceptions mean uncertainty, never completion."""
    from app.core.config import cfg
    from app.routers import gaps as official
    from overlay.refiner_engine.routers import gaps as local

    cache = scan_cache if scan_cache is not None else {}
    if SETTINGS_CACHE_KEY not in cache:
        cache[SETTINGS_CACHE_KEY] = await asyncio.to_thread(official._load_gap_series_settings)
    series_id = str(series.get("Id") or "")
    tmdb_id = str(local._series_tmdb_id(series) or "")
    setting = cache[SETTINGS_CACHE_KEY].get(series_id) or {}
    if (setting.get("episode_source") != "episode_group"
            or not setting.get("episode_group_id")
            or str(setting.get("tmdb_id") or "") != tmdb_id):
        return False, None
    tmdb_key = str(cfg.get("tmdb_api_key") or "").strip()
    if not tmdb_key:
        raise RuntimeError("TMDB API Key 未配置，已保留原缺集数据")

    inventory: dict[int, set[int]] = {}
    for episode in episodes:
        if local._is_missing_emby_episode(episode):
            continue
        season = local._safe_int(episode.get("ParentIndexNumber"), -1)
        number = local._safe_int(episode.get("IndexNumber"), 0)
        end = max(number, local._safe_int(episode.get("IndexNumberEnd"), number))
        if season >= 0 and number > 0:
            inventory.setdefault(season, set()).update(range(number, end + 1))

    # Apply the existing ignore policy to original S/E after official resolution.
    if series_id in ignored:
        return True, None

    prepared_series = dict(series)
    prepared_series["ProviderIds"] = {**(series.get("ProviderIds") or {}), "Tmdb": tmdb_id}
    proxies = official._get_proxies()
    detail = await asyncio.to_thread(official_read, official._get_tmdb_series, tmdb_id, tmdb_key, proxies)
    if not isinstance(detail, dict) or not detail.get("seasons"):
        raise RuntimeError("TMDB 季集数据为空，已保留原缺集数据")
    result = await asyncio.to_thread(
        official_read, official.process_single_series, prepared_series, {},
        str(cfg.get("emby_host") or ""), tmdb_key, proxies,
        date.today().isoformat(), {series_id: inventory}, "", False,
        {series_id: setting}, False, True,
    )
    if result is None:
        return True, None
    rows = []
    for gap in result.get("gaps") or []:
        season, number = int(gap["season"]), int(gap["episode"])
        target = local._episode_target_id(series_id, season, number)
        if target in ignored or local._season_target_id(series_id, season) in ignored:
            continue
        rows.append({**gap, "id": target, "source": "tmdb_episode_group"
                     if result.get("episode_source") == "episode_group" else "tmdb", "date": ""})
    if not rows:
        return True, None
    # Keep whole-season auto-fill, but never turn a partial group into a full
    # season request. Only collapse when every original TMDB episode is missing.
    for season_info in detail["seasons"]:
        season = local._safe_int(season_info.get("season_number"), 0)
        count = local._safe_int(season_info.get("episode_count"), 0)
        missing = [row for row in rows if row["season"] == season]
        if (season > 0 and count > 0 and not inventory.get(season)
                and {row["episode"] for row in missing} == set(range(1, count + 1))
                and local._season_target_id(series_id, season) not in ignored):
            rows = [row for row in rows if row["season"] != season]
            rows.append({"id": local._season_target_id(series_id, season),
                         "season": season, "episode": 0, "season_missing": True,
                         "episode_count": count, "season_title": season_info.get("name") or "",
                         "title": season_info.get("name") or "整季缺失", "status": 0,
                         "source": "tmdb_episode_group", "date": season_info.get("air_date") or "",
                         "expected_episodes": sorted(row["episode"] for row in missing)})
    # Preserve the local presentation and downstream download schema.
    result.update({
        "imdb_id": (series.get("ProviderIds") or {}).get("Imdb") or "",
        "year": series.get("ProductionYear") or "",
        "overview": series.get("Overview") or "",
        "poster": f"/api/gaps/poster/{series_id}",
        "library_id": str(lib.get("ItemId") or ""), "library_name": lib.get("Name") or "",
        "gaps": sorted(rows, key=lambda row: (row["season"], row["episode"])),
        "gap_count": len(rows),
    })
    return True, result
