"""缺集管理 API - 扫描 Emby 剧集缺口并对接 MP / 影巢补齐。"""

from __future__ import annotations

import asyncio
import copy
import threading
import hashlib
import json
import os
import sqlite3
import time
import logging
import re
from collections import OrderedDict, defaultdict
from datetime import datetime, timedelta
from pathlib import PurePosixPath, PureWindowsPath
from typing import Any
from urllib.parse import parse_qs, parse_qsl, urlencode, urlparse, urlunparse

import httpx
from overlay.gap_read_coordination import GatewayAsyncClient, background_reads
from fastapi import APIRouter, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, Field

from overlay.refiner_engine.config import settings
from overlay.refiner_engine.database import (
    add_subscribe_log,
    add_gap_ignore_episode,
    add_gap_ignore_season,
    add_gap_ignore_series,
    disable_gap_auto_fill_jobs,
    enable_gap_auto_fill_job,
    get_gap_auto_fill_enabled,
    get_gap_config,
    get_gap_ignore_targets,
    list_gap_auto_fill_jobs,
    list_gap_download_bindings,
    list_gap_transfer_marks,
    list_gap_ignores,
    load_gap_cache,
    load_gap_cache_revision,
    make_gap_episode_target_id,
    make_gap_season_target_id,
    parse_cache_time,
    remove_gap_ignore,
    remove_gap_ignores,
    save_gap_cache,
    save_gap_config,
    save_gap_download_binding,
    save_gap_transfer_mark,
    set_gap_auto_fill_enabled,
    sync_gap_auto_fill_jobs,
    update_gap_auto_fill_job,
)
from overlay.refiner_engine.services.emby import EmbyClient
from overlay.refiner_engine.services.official_hdhive import (
    OFFICIAL_PENDING_STATUSES,
    RefinerHDHiveClient as HDHiveClient,
    official_job_id,
)
from overlay.refiner_engine.services.moviepilot import MoviePilotClient
from overlay.refiner_official_hdhive_patch import schedule_gap_unlock_job
from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder
from overlay.refiner_engine.movie_collection_gaps import (
    _collection_id_from_item as _movie_collection_id_from_item,
    is_movie_collection_gap_item as _is_movie_collection_gap_item,
    scan_movie_collection_gaps as _scan_movie_collection_gaps,
)
from overlay.refiner_engine.services.telegram import TelegramNotifier

from overlay.refiner_engine import inventory_evidence as inventory

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/api/gaps", tags=["缺集管理"])
GAP_MOVIEPILOT_DOWNLOAD_PATH = "/media/待上传"

_scan_cancel = threading.Event()
_cache_repair_cancel = threading.Event()
_verification_retry_cancel = threading.Event()
_scan_task: asyncio.Task | None = None
_cache_repair_task: asyncio.Task | None = None
_verification_retry_task: asyncio.Task | None = None
_auto_fill_task: asyncio.Task | None = None
_refresh_lock = asyncio.Lock()
_cache_hydrate_lock = asyncio.Lock()
_LEGACY_CHECKPOINT_REASON = "本轮扫描尚未核实"
_scan_status: dict[str, Any] = {
    "is_scanning": False,
    "progress": 0,
    "total": 0,
    "processed": 0,
    "current_item": "",
    "results": [],
    "summary": {},
    "error": "",
    "started_at": "",
    "finished_at": "",
    "created_at": "",
    "skipped_libraries": [],
    "cache_repair": {},
}
_auto_fill_status: dict[str, Any] = {
    "is_running": False,
    "progress": 0,
    "total": 0,
    "processed": 0,
    "current_item": "",
    "error": "",
    "started_at": "",
    "finished_at": "",
}

GAP_TRANSFER_SUCCESS_STATUSES = {"transferred", "already_owned", "success", "ok"}
GAP_RESOURCE_MARK_STATUSES = GAP_TRANSFER_SUCCESS_STATUSES | {"unlocked"}
OFFICIAL_GROUP_KEYWORDS = ("官组", "官方", "hiveweb", "hhweb", "hdsweb")

# Direct TMDb season details are used only for aired episodes beyond the local
# tail. Keep this process-local cache short and bounded so a full scan cannot
# repeatedly fan out identical (TMDb, season) requests during revalidation.
_TRAILING_AIRED_TMDB_CACHE: dict[tuple[int, int], tuple[datetime, list[dict]]] = {}
_TRAILING_AIRED_TMDB_CACHE_TTL = timedelta(minutes=10)
_TRAILING_AIRED_TMDB_FAILURE_TTL = timedelta(seconds=90)
_TRAILING_AIRED_TMDB_CACHE_MAX_ENTRIES = 512
_TRAILING_AIRED_TMDB_SEMAPHORE = asyncio.Semaphore(2)
_TRAILING_AIRED_TMDB_CIRCUIT_UNTIL: datetime | None = None
_TRAILING_AIRED_TMDB_CIRCUIT_COOLDOWN = timedelta(seconds=45)
_VERIFICATION_RETRY_MAX_ROUNDS = 4
_VERIFICATION_RETRY_ROUND_BUDGET_SECONDS = 600.0
_VERIFICATION_RETRY_RESTART_DELAY = timedelta(hours=1)
_GAP_MP_SEARCH_CACHE_TTL_SECONDS = 10 * 60
_GAP_MP_SEARCH_CACHE_MAX_ENTRIES = 128
_GAP_MP_SEARCH_CACHE: OrderedDict[str, tuple[float, float, dict]] = OrderedDict()
_GAP_MP_SEARCH_LOCKS: dict[str, asyncio.Lock] = {}
_GAP_MP_SEARCH_LOCKS_GUARD = asyncio.Lock()


def _gap_scan_is_running() -> bool:
    return (_refresh_lock.locked() or bool(_scan_status.get("is_scanning"))
            or (_scan_task is not None and not _scan_task.done()))


def _gap_auto_fill_is_running() -> bool:
    return bool(_auto_fill_status.get("is_running")) or (
        _auto_fill_task is not None and not _auto_fill_task.done()
    )


def _verification_retry_is_running() -> bool:
    return _verification_retry_task is not None and not _verification_retry_task.done()


def _queue_gap_scan_status(current_item: str = "准备扫描") -> None:
    started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    _scan_status.update(
        {
            "is_scanning": True,
            "cancelled": False,
            "progress": 0,
            "total": 0,
            "processed": 0,
            "current_item": current_item,
            "results": [],
            "summary": {},
            "error": "",
            "started_at": started_at,
            "finished_at": "",
            "created_at": "",
            "skipped_libraries": [],
            "cache_repair": {},
        }
    )


def _start_gap_scan_task(current_item: str = "准备扫描", *, force_refresh: bool = False) -> bool:
    global _scan_task, _scan_cancel
    if _gap_scan_is_running() or _gap_auto_fill_is_running() or _verification_retry_is_running():
        return False
    _scan_cancel = threading.Event()
    _queue_gap_scan_status(current_item)
    _scan_task = asyncio.create_task(_scan_gaps_task(force_refresh=force_refresh))
    return True


def start_gap_scan_if_idle(current_item: str = "准备扫描") -> bool:
    """空闲时启动一次缺集全库扫描，并在完成后同步追剧缓存。"""
    return _start_gap_scan_task(current_item)


def _start_gap_auto_fill_task(results: list[dict], uncertain_absences: bool = False) -> bool:
    global _auto_fill_task
    if _gap_auto_fill_is_running():
        return False
    _auto_fill_task = asyncio.create_task(
        _run_gap_auto_fill_jobs([dict(item) for item in results], uncertain_absences=uncertain_absences)
    )
    return True


async def _gap_schedule_state(created_at: str = "") -> dict:
    from overlay.gap_refresh_schedule import schedule_state
    return await schedule_state()


def _gap_scan_summary(
    results: list[dict],
    tv_libraries: list[dict],
    scannable_libraries: list[tuple[dict, int]],
    skipped_libraries: list[dict],
    processed: int,
    *,
    total: int = 0,
    partial: bool = False,
) -> dict:
    skipped_ids = {str(item.get("id") or "") for item in skipped_libraries}
    scannable_ids = {str(lib.get("ItemId") or "") for lib, _ in scannable_libraries}
    pipeline_counts: dict[str, int] = {}
    for item in results:
        for state, count in (item.get("pipeline_summary") or {}).items():
            pipeline_counts[str(state)] = pipeline_counts.get(str(state), 0) + _safe_int(count, 0)
    return {
        "series_count": len(results),
        "gap_count": sum(_safe_int(item.get("gap_count"), 0) for item in results),
        "pipeline_pending_count": sum(_safe_int(item.get("pipeline_pending_count"), 0) for item in results),
        "pipeline_pending_series_count": sum(
            1 for item in results if _safe_int(item.get("pipeline_pending_count"), 0) > 0
        ),
        "pipeline_counts": pipeline_counts,
        "library_count": len(tv_libraries),
        "scanned_library_count": len(scannable_ids - skipped_ids),
        "skipped_library_count": len(skipped_libraries),
        "skipped_libraries": skipped_libraries,
        "processed": processed,
        "total": total,
        "partial": partial,
        "unverified_count": sum(bool(item.get("inventory_uncertain")) for item in results),
    }


class GapConfigPayload(BaseModel):
    excluded_libraries: list[str] | str = Field(default_factory=list)
    cache_interval_hours: int | str = 6
    client_type: str = ""
    client_url: str = ""
    client_user: str = ""
    client_pass: str = ""


class GapEpisodePayload(BaseModel):
    series_id: str
    series_name: str = ""
    season_number: int = 0
    episode_number: int = 0
    target_id: str = ""
    missing_kind: str = ""


class GapSeriesPayload(BaseModel):
    series_id: str = ""
    series_name: str = ""
    series_ids: list[str] = Field(default_factory=list)
    items: list[dict] = Field(default_factory=list)


class GapRefreshSeriesPayload(BaseModel):
    series_id: str


class GapUnignorePayload(BaseModel):
    id: str = ""
    type: str = ""
    ids: list[str] = Field(default_factory=list)
    target: str = ""


class GapTargetPayload(BaseModel):
    season: int = 0
    episodes: list[int] = Field(default_factory=list)
    season_missing: bool = False
    season_title: str = ""
    season_year: int | str = ""


class GapSearchPayload(BaseModel):
    series_id: str = ""
    series_name: str
    year: int | str = ""
    season: int = 1
    episodes: list[int] = Field(default_factory=list)
    targets: list[GapTargetPayload] = Field(default_factory=list)
    tmdb_id: int | str = 0
    imdb_id: str = ""
    library_name: str = ""
    type: str = "tv"
    full_series: bool = False
    expected_episode_count: int = 0


class GapHDHiveFilePreviewPayload(BaseModel):
    slug: str = Field(min_length=8, max_length=128)
    tmdb_id: int = 0
    type: str = "tv"
    series_name: str = ""
    pan_type: str = ""
    is_ed2k: bool = False


def _normalise_hdhive_preview_files(raw_files: Any, limit: int = 1000) -> list[dict[str, Any]]:
    """Convert provider or persisted transfer entries to the preview shape."""
    files: list[dict[str, Any]] = []
    if not isinstance(raw_files, list):
        return files
    for raw in raw_files[:limit]:
        if isinstance(raw, str):
            raw = {"name": raw}
        if not isinstance(raw, dict):
            continue
        name = str(raw.get("name") or raw.get("filename") or raw.get("n") or "").strip()
        path = str(raw.get("path") or "").strip()
        if not name and path:
            name = PurePosixPath(path.replace("\\", "/")).name
        if not name:
            continue
        ext = str(raw.get("extension") or "").strip().lstrip(".").lower()
        if not ext:
            ext = PurePosixPath(name).suffix.lstrip(".").lower()
        try:
            size = max(0, int(raw.get("size") or raw.get("s") or 0))
        except (TypeError, ValueError):
            size = 0
        files.append({
            "name": name[:1000],
            "path": path[:3000],
            "size": size,
            "extension": ext[:32],
        })
    return files


def _has_hdhive_video_preview(files: list[dict[str, Any]]) -> bool:
    return any(
        (
            str(item.get("extension") or "").strip().lower().lstrip(".")
            or PurePosixPath(str(item.get("name") or "").replace("\\", "/")).suffix.lstrip(".").lower()
        ) in {"mkv", "mp4", "iso", "img"}
        for item in files
        if isinstance(item, dict)
    )


def _local_hdhive_transfer_preview(slug: str) -> list[dict[str, Any]]:
    """Read files from a previously successful unlock/transfer only.

    This intentionally reads the system DB and never calls the unlock API.
    """
    try:
        from app.core.config import SYSTEM_DB_PATH

        with sqlite3.connect(str(SYSTEM_DB_PATH)) as conn:
            row = conn.execute(
                "SELECT result_data FROM hdhive_unlock_jobs "
                "WHERE slug=? AND lower(status)='success' ORDER BY id DESC LIMIT 1",
                (slug,),
            ).fetchone()
    except (ImportError, OSError, sqlite3.Error):
        return []
    if not row:
        return []
    result = row[0]
    if isinstance(result, str):
        try:
            result = json.loads(result)
        except (TypeError, ValueError):
            return []
    if not isinstance(result, dict):
        return []
    transfer = result.get("transfer")
    return _normalise_hdhive_preview_files(
        transfer.get("files") if isinstance(transfer, dict) else None
    )


def _extract_hdhive_share_credentials(value: Any) -> tuple[str, str]:
    """Extract a validated 115 share URL and receive code from persisted data."""
    containers: list[dict[str, Any]] = []
    if isinstance(value, dict):
        containers.append(value)
        for key in ("data", "result", "transfer", "response"):
            nested = value.get(key)
            if isinstance(nested, dict):
                containers.append(nested)
    for item in containers:
        full_url = str(item.get("full_url") or item.get("url") or "").strip()
        if re.fullmatch(
            r"https://(?:www\.)?(?:115\.(?:com|com\.cn)|115cdn\.com)/(?:s|sharing)/[A-Za-z0-9]+/?(?:\?[A-Za-z0-9_=&%-]+)?",
            full_url,
            re.IGNORECASE,
        ):
            receive_code = ""
            for key in ("access_code", "receive_code", "_receive_code", "receiveCode"):
                candidate = str(item.get(key) or "").strip()
                if not candidate or re.fullmatch(r"[A-Za-z0-9]{1,16}", candidate):
                    receive_code = candidate
                    break
            return full_url, receive_code
        share_code = ""
        for key in ("_share_code", "share_code", "shareCode"):
            candidate = str(item.get(key) or "").strip()
            if re.fullmatch(r"[A-Za-z0-9]{3,64}", candidate):
                share_code = candidate
                break
        if share_code:
            receive_code = ""
            for key in ("_receive_code", "receive_code", "access_code", "receiveCode"):
                candidate = str(item.get(key) or "").strip()
                if not candidate or re.fullmatch(r"[A-Za-z0-9]{1,16}", candidate):
                    receive_code = candidate
                    break
            return f"https://115.com/s/{share_code}", receive_code
    return "", ""


async def _persisted_hdhive_share_credentials(slug: str) -> tuple[str, str]:
    """Read a previously persisted 115 share from either transfer store."""
    result: Any = None
    try:
        from app.core.config import SYSTEM_DB_PATH

        with sqlite3.connect(str(SYSTEM_DB_PATH)) as conn:
            row = conn.execute(
                "SELECT result_data FROM hdhive_unlock_jobs "
                "WHERE slug=? AND lower(status)='success' ORDER BY id DESC LIMIT 1",
                (slug,),
            ).fetchone()
        if row:
            result = row[0]
            if isinstance(result, str):
                try:
                    result = json.loads(result)
                except (TypeError, ValueError):
                    result = None
    except (ImportError, OSError, sqlite3.Error):
        result = None

    if isinstance(result, dict):
        full_url = str(result.get("full_url") or result.get("url") or "").strip()
        receive_code = str(result.get("access_code") or result.get("receive_code") or "").strip()
        if full_url:
            return full_url, receive_code
        extracted = _extract_hdhive_share_credentials(result)
        if extracted[0]:
            return extracted

    try:
        marks = await list_gap_transfer_marks([slug])
    except Exception:
        marks = {}
    for mark in marks.values() if isinstance(marks, dict) else []:
        if not isinstance(mark, dict):
            continue
        status = str(mark.get("status") or "").strip().lower()
        if status not in GAP_RESOURCE_MARK_STATUSES:
            continue
        response = mark.get("response")
        if isinstance(response, str):
            try:
                response = json.loads(response)
            except (TypeError, ValueError):
                response = None
        extracted = _extract_hdhive_share_credentials(response)
        if extracted[0]:
            return extracted
    return "", ""


async def _local_hdhive_share_preview(slug: str) -> list[dict[str, Any]]:
    """Read the complete persisted 115 share tree without unlocking or transferring."""
    full_url, receive_code = await _persisted_hdhive_share_credentials(slug)
    if not full_url:
        return []
    try:
        from overlay.request_quick_import_patch import parse_share
        from overlay.refiner_engine.services.cloud115 import Cloud115Client

        share = parse_share(full_url, receive_code)
        client = Cloud115Client()
        try:
            snapshot = await asyncio.wait_for(
                client.list_share_files(
                    share["share_code"],
                    share["receive_code"],
                    recursive=True,
                    max_depth=4,
                ),
                timeout=30,
            )
        finally:
            await client.close()
    except Exception:
        return []
    if not isinstance(snapshot, dict) or not snapshot.get("state"):
        return []
    raw_files = []
    for item in snapshot.get("data") or []:
        if not isinstance(item, dict):
            continue
        is_folder = str(item.get("fc", "1")) == "0" or bool(item.get("cid") and not item.get("fid"))
        if not is_folder:
            raw_files.append(item)
    return _normalise_hdhive_preview_files(raw_files)


async def _hdhive_preview_fallback(slug: str) -> tuple[list[dict[str, Any]], str, str]:
    """Read only locally persisted evidence when the provider list is unavailable."""
    files = _local_hdhive_transfer_preview(slug)
    if _has_hdhive_video_preview(files):
        return files, "local_transfer_history", "历史转存记录"
    share_files = await _local_hdhive_share_preview(slug)
    if _has_hdhive_video_preview(share_files):
        return share_files, "persisted_115_share", "115 分享文件清单"
    return files or share_files, "", ""


class GapDownloadPayload(BaseModel):
    result: dict = Field(default_factory=dict)
    torrent_url: str = ""
    tmdb_id: int | str = 0
    folder_id: str = ""
    slug: str = ""
    series_id: str = ""
    series_name: str = ""
    season: int = 0
    episodes: list[int] = Field(default_factory=list)
    targets: list[GapTargetPayload] = Field(default_factory=list)
    type: str = "tv"
    full_series: bool = False
    force_transfer: bool = False
    force_mismatch: bool = False
    allow_unlock_for_preview: bool = False
    max_unlock_points: int | None = Field(default=None, ge=0)
    cross_transfer: bool = False


class GapMoviePilotSubscribePayload(BaseModel):
    series_id: str = ""
    series_name: str
    year: int | str = ""
    season: int = 0
    episodes: list[int] = Field(default_factory=list)
    targets: list[GapTargetPayload] = Field(default_factory=list)
    tmdb_id: int | str = 0


class GapSubscriptionStatusItem(BaseModel):
    series_id: str = ""
    series_name: str = ""
    tmdb_id: int | str = 0
    seasons: list[int] = Field(default_factory=list)


class GapSubscriptionStatusPayload(BaseModel):
    items: list[GapSubscriptionStatusItem] = Field(default_factory=list)


class GapDownloadStatusPayload(BaseModel):
    results: list[dict] = Field(default_factory=list)


class GapAutoFillPayload(BaseModel):
    series_id: str
    season_number: int = 0
    enabled: bool = True


class GapAutoFillAllPayload(BaseModel):
    enabled: bool = True


def _success(data: Any = None, message: str = "") -> dict:
    payload = {"status": "success", "data": data}
    if message:
        payload["message"] = message
    return payload


def _error(message: str, data: Any = None) -> dict:
    return {"status": "error", "message": message, "data": data}


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(value)
    except (TypeError, ValueError):
        return default


def _gap_auto_fill_target(
    series: dict | None,
    season_number: int,
    episodes: list[int] | None = None,
) -> dict | None:
    if not isinstance(series, dict) or _is_movie_collection_gap_item(series):
        return None
    season_gaps = [
        gap
        for gap in (series.get("gaps") or [])
        if isinstance(gap, dict)
        and _safe_int(gap.get("season"), -1) == season_number
    ]
    if not season_gaps:
        return None

    season_missing = any(
        bool(gap.get("season_missing"))
        and _safe_int(gap.get("episode"), 0) <= 0
        for gap in season_gaps
    )
    missing_episodes = sorted({
        _safe_int(gap.get("episode"), 0)
        for gap in season_gaps
        if _safe_int(gap.get("episode"), 0) > 0
    })
    wanted = sorted({
        _safe_int(episode, 0)
        for episode in (episodes or [])
        if _safe_int(episode, 0) > 0
    })
    if season_missing:
        selected_episodes = []
    elif wanted:
        selected_episodes = sorted(set(missing_episodes) & set(wanted))
    else:
        selected_episodes = missing_episodes
    if not season_missing and not selected_episodes:
        return None

    source_gap = season_gaps[0]
    return {
        "season": season_number,
        "episodes": selected_episodes,
        "season_missing": season_missing,
        "episode_count": max(
            (_safe_int(gap.get("episode_count"), 0) for gap in season_gaps),
            default=0,
        ),
        "anomaly": any(bool(gap.get("anomaly")) for gap in season_gaps),
        "season_title": source_gap.get("season_title") or "",
        "season_year": source_gap.get("season_year") or "",
    }


def _gap_auto_fill_series_identity(series: dict) -> str:
    tmdb_id = str(series.get("tmdb_id") or "").strip()
    if tmdb_id and tmdb_id != "0":
        return f"tmdb:{tmdb_id}"
    imdb_id = str(series.get("imdb_id") or "").strip().lower()
    if imdb_id:
        return f"imdb:{imdb_id}"
    name = _normalise_gap_series_name(series.get("series_name"))
    year = str(series.get("year") or "").strip()
    library = _gap_series_library_key(series)
    series_id = str(series.get("series_id") or "").strip()
    return f"lib:{library}|name:{name}|year:{year}|series:{series_id}"


def _gap_auto_fill_series_rank(series: dict) -> tuple[int, int, int]:
    season_gap_count = sum(
        1
        for gap in (series.get("gaps") or [])
        if isinstance(gap, dict)
        and bool(gap.get("season_missing"))
        and _safe_int(gap.get("episode"), 0) <= 0
        and not gap.get("anomaly")
    )
    return (
        season_gap_count,
        _safe_int(series.get("gap_count"), len(series.get("gaps") or [])),
        _safe_int(series.get("series_id"), 2**63 - 1),
    )


def _gap_auto_fill_canonical_series(results: list[dict]) -> dict[str, dict]:
    """同一剧集跨媒体库重复时，只对缺口更少的副本执行无人值守补季。"""
    canonical: dict[str, dict] = {}
    for series in results or []:
        if (
            not isinstance(series, dict)
            or _is_movie_collection_gap_item(series)
            or not str(series.get("series_id") or "").strip()
        ):
            continue
        identity = _gap_auto_fill_series_identity(series)
        current = canonical.get(identity)
        if current is None or _gap_auto_fill_series_rank(series) < _gap_auto_fill_series_rank(current):
            canonical[identity] = series
    return canonical


def _gap_auto_fill_job_inputs(results: list[dict]) -> list[dict]:
    jobs: list[dict] = []
    seen: set[tuple[str, int]] = set()
    for series in _gap_auto_fill_canonical_series(results).values():
        if series.get("inventory_uncertain"):
            continue
        series_id = str(series.get("series_id") or "").strip()
        if not series_id:
            continue
        seasons: dict[int, dict[str, Any]] = {}
        for gap in series.get("gaps") or []:
            season_number = _safe_int(gap.get("season"), -1)
            if season_number < 0 or gap.get("anomaly"):
                continue
            state = seasons.setdefault(
                season_number,
                {"season_missing": False, "episodes": set()},
            )
            if bool(gap.get("season_missing")) and _safe_int(gap.get("episode"), 0) <= 0:
                state["season_missing"] = True
                continue
            episode = _safe_int(gap.get("episode"), 0)
            if episode > 0:
                state["episodes"].add(episode)

        for season_number, state in seasons.items():
            episodes = (
                []
                if state["season_missing"]
                else sorted(state["episodes"])
            )
            if not state["season_missing"] and not episodes:
                continue
            key = (series_id, season_number)
            if key in seen:
                continue
            seen.add(key)
            jobs.append(
                {
                    "series_id": series_id,
                    "season_number": season_number,
                    "episodes": episodes,
                    "series_name": series.get("series_name") or "",
                    "year": series.get("year") or "",
                    "tmdb_id": series.get("tmdb_id") or 0,
                    "imdb_id": series.get("imdb_id") or "",
                    "library_name": series.get("library_name") or "",
                }
            )
    return jobs


def _gap_auto_fill_resource_key(result: dict) -> str:
    """Return a stable local tie-breaker without using unlock state or points."""
    for field in ("slug", "id", "hdhive_slug", "resource_url", "page_url", "title", "name"):
        value = result.get(field)
        if isinstance(value, (dict, list, tuple, set)):
            continue
        text = str(value or "").strip().lower()
        if text:
            return text
    return ""


def _gap_auto_fill_result_text(result: dict) -> str:
    """Combine optional HDHive/CMS metadata for conservative quality inference."""
    values: list[str] = [_result_match_text(result)]
    for field in ("video_resolution", "resolution", "source", "video_encode", "video_codec"):
        value = result.get(field)
        if isinstance(value, (list, tuple, set)):
            values.extend(str(item) for item in value if item)
        elif value:
            values.append(str(value))
    return _normalise_title(" ".join(values))


def _gap_auto_fill_episode_coverage(result: dict) -> int:
    """Best-effort upper bound advertised by a season-pack title/remark."""
    text = _gap_auto_fill_result_text(result)
    bounds = [_explicit_episode_upper_bound(text)]
    bounds.extend(
        end
        for start, end in _full_series_episode_spans(text)
        if start <= 1 and end >= start
    )
    return max(bounds, default=0)


def _gap_auto_fill_complete_marker(result: dict) -> bool:
    text = _gap_auto_fill_result_text(result)
    return bool(
        re.search(
            r"(?:全集|全季|整季|完整|完结|"
            r"complete[ ._-]*(?:season|series)?|full[ ._-]*(?:season|series)?|season[ ._-]*pack)",
            text,
            re.I,
        )
    )


def _gap_auto_fill_is_explicitly_incomplete(result: dict, expected_episode_count: int = 0) -> bool:
    """Reject an advertised partial season when TMDB gives us a known total."""
    expected = _safe_int(expected_episode_count, 0)
    coverage = _gap_auto_fill_episode_coverage(result)
    return bool(expected > 0 and coverage > 0 and coverage < expected)


def _gap_auto_fill_single_complete_season(result: dict, season_number: int, expected_episode_count: int = 0) -> bool:
    """Only explicitly identified, complete single-season resources may auto-transfer."""
    text = _normalise_title(_result_match_text(result))
    seasons = _explicit_title_seasons(text)
    if seasons != {season_number} or _season_collection_count(text) > 1:
        return False
    if result.get("ui_full_series") or str(result.get("ui_episode_match_kind") or "") != "season_pack":
        return False
    if re.search(r"整剧|全系列|多季|双季|季包|complete[ ._-]*series|full[ ._-]*series|series[ ._-]*pack", text, re.I):
        # Explicit season-count packages such as 五季包 are not a single season.
        if re.search(r"整剧|全系列|多季|双季|(?:[2-9]|[1-9]\d|[二两三四五六七八九十])季包|complete[ ._-]*series|full[ ._-]*series|series[ ._-]*pack", text, re.I):
            return False
    if _gap_auto_fill_is_explicitly_incomplete(result, expected_episode_count):
        return False
    spans = _full_series_episode_spans(text)
    # A late-episode range is not proof of a complete season, even with a label.
    if spans and not any(start == 1 for start, end in spans):
        return False
    if re.search(r"连载|未完|更新中|ongoing|incomplete", text, re.I):
        return False
    expected = _safe_int(expected_episode_count, 0)
    covers_all = expected > 0 and any(start == 1 and end >= expected for start, end in spans)
    declared_total = expected > 0 and bool(re.search(rf"(?:全|共|总共|全集)\s*0*{expected}\s*[集期话話]", text))
    return True  # Only a preliminary screen; actual files must pass preview_candidate.


def _gap_auto_fill_completeness_key(result: dict, expected_episode_count: int = 0) -> tuple[int, int]:
    """Rank verified coverage before quality, while retaining unknown season packs as fallback."""
    expected = _safe_int(expected_episode_count, 0)
    coverage = _gap_auto_fill_episode_coverage(result)
    marked_complete = _gap_auto_fill_complete_marker(result)
    if expected > 0:
        if coverage >= expected:
            return 4, coverage
        if coverage > 0:
            return 0, coverage
        if marked_complete:
            return 3, 0
        return 2, 0
    if coverage > 0 and marked_complete:
        return 4, coverage
    if coverage > 0:
        return 3, coverage
    if marked_complete:
        return 2, 0
    return 1, 0


def _gap_auto_fill_resolution_height(result: dict) -> int:
    text = _gap_auto_fill_result_text(result)
    if any(token in text for token in ("4320", "8k")):
        return 4320
    if any(token in text for token in ("2160", "4k", "uhd")):
        return 2160
    if "1440" in text or "2k" in text:
        return 1440
    if "1080" in text or "fhd" in text:
        return 1080
    if "720" in text:
        return 720
    if "576" in text:
        return 576
    if "480" in text:
        return 480
    return 0


def _gap_auto_fill_source_rank(result: dict) -> int:
    text = _gap_auto_fill_result_text(result)
    if any(token in text for token in ("原盘", "bdmv", "full disc", "full-disc", "uhd blu-ray", "uhd.bluray")):
        return 4
    if "remux" in text:
        return 3
    if any(token in text for token in ("bluray", "blu-ray", "bdrip", "bd rip")):
        return 2
    if any(token in text for token in ("web-dl", "webdl", "webrip")):
        return 1
    return 0


def _gap_auto_fill_hdr_rank(result: dict) -> int:
    text = _gap_auto_fill_result_text(result)
    if (
        any(token in text for token in ("dolby vision", "dolbyvision", "dovi"))
        or re.search(r"(?<![a-z0-9])dv(?![a-z0-9])", text)
    ):
        return 3
    if "hdr" in text or "hlg" in text:
        return 2
    if "sdr" in text:
        return 1
    return 0


def _gap_auto_fill_codec_rank(result: dict) -> int:
    text = _gap_auto_fill_result_text(result)
    if "av1" in text:
        return 4
    if any(token in text for token in ("hevc", "h265", "h.265", "x265")):
        return 3
    if any(token in text for token in ("h264", "h.264", "x264")):
        return 2
    if any(token in text for token in ("vc-1", "vc1", "mpeg")):
        return 1
    return 0


def _gap_auto_fill_candidate_key(result: dict, expected_episode_count: int = 0) -> tuple:
    """Stable auto-fill ordering: season completeness first, quality second.

    Unlock state and required points deliberately do not appear in this key.  A
    selected resource is handed to ``unlock_and_transfer`` which handles both
    free and points-based resources through the configured CMS account.
    """
    completeness, covered_episodes = _gap_auto_fill_completeness_key(
        result,
        expected_episode_count,
    )
    return (
        -completeness,
        -covered_episodes,
        -_gap_auto_fill_resolution_height(result),
        -_gap_auto_fill_source_rank(result),
        -_gap_auto_fill_hdr_rank(result),
        -_gap_auto_fill_codec_rank(result),
        0 if _is_official_gap_resource(result) else 1,
        -_gap_result_size_bytes(result),
        _gap_auto_fill_resource_key(result),
    )


def _gap_auto_fill_selection_summary(result: dict, expected_episode_count: int = 0) -> str:
    completeness, coverage = _gap_auto_fill_completeness_key(result, expected_episode_count)
    expected = _safe_int(expected_episode_count, 0)
    if expected > 0 and coverage >= expected:
        coverage_label = f"覆盖 {expected}/{expected} 集"
    elif coverage > 0:
        coverage_label = f"标注覆盖至 {coverage} 集"
    elif completeness >= 3:
        coverage_label = "标注完整季"
    else:
        coverage_label = "整季包"
    quality_parts: list[str] = []
    height = _gap_auto_fill_resolution_height(result)
    if height:
        quality_parts.append("4K" if height == 2160 else f"{height}p")
    source_rank = _gap_auto_fill_source_rank(result)
    if source_rank >= 4:
        quality_parts.append("原盘")
    elif source_rank == 3:
        quality_parts.append("Remux")
    elif source_rank == 2:
        quality_parts.append("蓝光")
    elif source_rank == 1:
        quality_parts.append("WEB")
    hdr_rank = _gap_auto_fill_hdr_rank(result)
    if hdr_rank == 3:
        quality_parts.append("杜比视界")
    elif hdr_rank == 2:
        quality_parts.append("HDR")
    return " · ".join([coverage_label, *quality_parts])


def _gap_auto_fill_candidate_reason(
    results: list[dict],
    targets: list[dict],
    expected_episode_count: int = 0,
    source_label: str = "资源来源",
) -> str:
    season_matches = [item for item in results if _is_season_only_gap_match(item, targets)]
    if not season_matches:
        return f"{source_label}暂未找到匹配的整季资源"
    identity_matches = [item for item in season_matches if not item.get("ui_identity_mismatch")]
    if not identity_matches:
        return f"{source_label}整季资源身份信息不匹配，已跳过"
    usable = [
        item
        for item in identity_matches
        if (
            _gap_auto_fill_moviepilot_downloadable(item)
            if source_label == "MoviePilot"
            else bool(str(item.get("slug") or item.get("id") or "").strip())
        )
    ]
    if not usable:
        return f"{source_label}整季资源缺少唯一资源标识"
    if expected_episode_count > 0 and all(
        _gap_auto_fill_is_explicitly_incomplete(item, expected_episode_count)
        for item in usable
    ):
        return f"{source_label}候选未覆盖完整 {expected_episode_count} 集，等待更完整整季资源"
    return f"{source_label}暂时没有可自动执行的完整整季资源"


def _gap_auto_fill_snapshot_url(result: dict) -> str:
    for key in ("page_url", "resource_url", "url", "detail_url", "preview_url", "slug"):
        value = str(result.get(key) or "").strip()
        if not value.startswith(("http://", "https://")):
            continue
        parsed = urlparse(value)
        if parsed.scheme in {"http", "https"} and parsed.netloc:
            return urlunparse((parsed.scheme, parsed.netloc, parsed.path or "/", "", "", ""))
    return ""


def _gap_auto_fill_result_snapshot(
    result: dict,
    selected: bool = False,
    expected_episode_count: int = 0,
) -> dict:
    user = result.get("user") if isinstance(result.get("user"), dict) else {}
    resolution = result.get("video_resolution")
    source = result.get("source")
    if not isinstance(resolution, list):
        resolution = [resolution] if resolution else []
    if not isinstance(source, list):
        source = [source] if source else []
    points = result.get("unlock_points")
    source_kind = str(result.get("_gap_auto_fill_source") or "").strip().lower()
    source_label = "MoviePilot" if source_kind == "moviepilot" else "影巢"
    return {
        "title": str(_gap_result_title(result) or "未知资源")[:500],
        "page_url": _gap_auto_fill_snapshot_url(result),
        "share_size": str(result.get("share_size") or result.get("size_text") or "")[:100],
        "size_bytes": _gap_result_size_bytes(result),
        "auto_fill_source": source_label,
        "unlock_points": points if isinstance(points, (int, float, str)) else "",
        "is_unlocked": bool(
            result.get("is_unlocked")
            or result.get("ui_unlocked")
            or result.get("ui_transfer_marked")
        ),
        "is_official": bool(result.get("ui_is_official") or result.get("is_official")),
        "eligible": bool(str(result.get("slug") or result.get("id") or "").strip())
        and not _gap_auto_fill_is_explicitly_incomplete(result, expected_episode_count),
        "season_complete": not _gap_auto_fill_is_explicitly_incomplete(
            result,
            expected_episode_count,
        ),
        "selected": bool(selected),
        "selection_reason": _gap_auto_fill_selection_summary(result, expected_episode_count),
        "resolution": [str(item)[:80] for item in resolution[:6] if str(item).strip()],
        "source": [str(item)[:80] for item in source[:6] if str(item).strip()],
        "sharer": str(
            result.get("sharer")
            or user.get("nickname")
            or user.get("username")
            or ""
        )[:120],
        "remark": str(result.get("remark") or "")[:500],
        "match_text": str(result.get("ui_episode_match_text") or "整季包")[:120],
    }


def _gap_auto_fill_mark_source(results: list[dict], source: str) -> list[dict]:
    marked: list[dict] = []
    for result in results or []:
        if not isinstance(result, dict):
            continue
        item = dict(result)
        item["_gap_auto_fill_source"] = str(source or "")
        marked.append(item)
    return marked


def _gap_auto_fill_moviepilot_downloadable(result: dict) -> bool:
    return any(
        str(result.get(key) or "").strip()
        for key in ("enclosure", "download_url", "torrent_url")
    )


def _gap_auto_fill_rank_candidates(
    results: list[dict],
    targets: list[dict],
    expected_episode_count: int,
    source: str,
) -> list[dict]:
    candidates = [
        item
        for item in results
        if _is_season_only_gap_match(item, targets)
        and not item.get("ui_identity_mismatch")
        and not item.get("ui_download_blocked")
        and (
            source != "moviepilot"
            or _gap_auto_fill_moviepilot_downloadable(item)
        )
        and _gap_auto_fill_single_complete_season(
            item,
            _safe_int((targets or [{}])[0].get("season"), 0),
            expected_episode_count,
        )
    ]
    candidates.sort(
        key=lambda item: _gap_auto_fill_candidate_key(
            item,
            expected_episode_count,
        )
    )
    return candidates


def _gap_auto_fill_rank_episode_candidates(
    results: list[dict],
    target: dict,
) -> list[dict]:
    wanted = {
        _safe_int(episode, 0)
        for episode in (target.get("episodes") or [])
        if _safe_int(episode, 0) > 0
    }
    if not wanted:
        return []
    candidates = []
    for item in results:
        if (
            item.get("ui_identity_mismatch")
            or item.get("ui_download_blocked")
            or not _gap_auto_fill_moviepilot_downloadable(item)
            or str(item.get("ui_episode_match_kind") or "") not in {
                "season_pack",
                "episode_pack",
                "episode",
            }
        ):
            continue
        matched = {
            _safe_int(episode, 0)
            for episode in (item.get("ui_matched_episodes") or [])
            if _safe_int(episode, 0) > 0
        }
        if wanted.issubset(matched):
            candidates.append(item)
    candidates.sort(
        key=lambda item: (
            0 if item.get("ui_episode_match_kind") == "season_pack" else 1,
            -float(item.get("ui_episode_match_ratio") or 0),
            -_gap_auto_fill_resolution_height(item),
            -_gap_auto_fill_source_rank(item),
            -_gap_auto_fill_hdr_rank(item),
            -_gap_auto_fill_codec_rank(item),
            -_safe_int(item.get("seeders"), 0),
            -_gap_result_size_bytes(item),
            _gap_auto_fill_resource_key(item),
        )
    )
    return candidates


def _gap_auto_fill_snapshots(
    results: list[dict],
    selected: dict | None,
    expected_episode_count: int,
) -> list[dict]:
    return [
        _gap_auto_fill_result_snapshot(
            item,
            selected=item is selected,
            expected_episode_count=expected_episode_count,
        )
        for item in results[:6]
    ]


async def _gap_auto_fill_pick_candidate(
    payload: GapSearchPayload,
    season_number: int,
    expected_episode_count: int,
    target: dict | None = None,
) -> tuple[dict | None, str, list[dict], str]:
    """Prefer a preview-verified HDHive pack, then fall back to MoviePilot."""
    target = target or {
        "season": season_number,
        "episodes": [],
        "season_missing": True,
    }
    targets = [target]
    all_results: list[dict] = []
    messages: list[str] = []

    if not target.get("season_missing"):
        try:
            response = await search_gap_moviepilot(payload)
            data = response.get("data") if isinstance(response, dict) else {}
            data = data if isinstance(data, dict) else {}
            moviepilot_results = _gap_auto_fill_mark_source(
                data.get("results") or [],
                "moviepilot",
            )
            candidates = _gap_auto_fill_rank_episode_candidates(
                moviepilot_results,
                target,
            )
            if candidates:
                candidate = candidates[0]
                return (
                    candidate,
                    "moviepilot",
                    _gap_auto_fill_snapshots(
                        moviepilot_results,
                        candidate,
                        expected_episode_count,
                    ),
                    "",
                )
            if isinstance(response, dict) and response.get("status") != "success":
                message = str(response.get("message") or "MoviePilot 搜索失败")
            else:
                message = "MoviePilot 暂未找到覆盖全部缺失集的可拆包资源"
            return (
                None,
                "",
                _gap_auto_fill_snapshots(
                    moviepilot_results,
                    None,
                    expected_episode_count,
                ),
                message,
            )
        except Exception as exc:
            logger.exception(
                "[Gaps] 自动补齐搜索 MoviePilot 缺失集失败: %s",
                payload.series_name,
            )
            return None, "", [], f"MoviePilot 搜索异常: {exc}"

    try:
        search_data, search_message = await _search_gap_hdhive_data(payload)
        hdhive_results = _gap_auto_fill_mark_source(
            search_data.get("results") or [],
            "hdhive",
        )
        all_results.extend(hdhive_results)
        hdhive_candidates = _gap_auto_fill_rank_candidates(
            hdhive_results,
            targets,
            expected_episode_count,
            "hdhive",
        )
        if hdhive_candidates:
            from overlay.season_preview import preview_candidate

            preview_message = "影巢整季文件预览未通过"
            for proposed in hdhive_candidates:
                preview_ok, preview_message = await preview_candidate(
                    proposed,
                    season_number,
                    expected_episode_count,
                )
                if preview_ok:
                    return (
                        proposed,
                        "hdhive",
                        _gap_auto_fill_snapshots(
                            all_results,
                            proposed,
                            expected_episode_count,
                        ),
                        "",
                    )
            messages.append(preview_message)
        else:
            messages.append(
                search_message
                or _gap_auto_fill_candidate_reason(
                    hdhive_results,
                    targets,
                    expected_episode_count,
                    "影巢",
                )
            )
    except Exception as exc:
        logger.exception("[Gaps] 自动补齐搜索影巢失败: %s", payload.series_name)
        messages.append(f"影巢搜索异常: {exc}")

    try:
        response = await search_gap_moviepilot(payload)
        data = response.get("data") if isinstance(response, dict) else {}
        data = data if isinstance(data, dict) else {}
        moviepilot_results = _gap_auto_fill_mark_source(
            data.get("results") or [],
            "moviepilot",
        )
        all_results.extend(moviepilot_results)
        moviepilot_candidates = _gap_auto_fill_rank_candidates(
            moviepilot_results,
            targets,
            expected_episode_count,
            "moviepilot",
        )
        if moviepilot_candidates:
            candidate = moviepilot_candidates[0]
            return (
                candidate,
                "moviepilot",
                _gap_auto_fill_snapshots(
                    all_results,
                    candidate,
                    expected_episode_count,
                ),
                "",
            )
        if isinstance(response, dict) and response.get("status") != "success":
            messages.append(
                str(response.get("message") or "MoviePilot 搜索失败")
            )
        else:
            messages.append(
                _gap_auto_fill_candidate_reason(
                    moviepilot_results,
                    targets,
                    expected_episode_count,
                    "MoviePilot",
                )
            )
    except Exception as exc:
        logger.exception("[Gaps] 自动补齐搜索 MoviePilot 失败: %s", payload.series_name)
        messages.append(f"MoviePilot 搜索异常: {exc}")

    message = "；".join(dict.fromkeys(item for item in messages if item))
    return (
        None,
        "",
        _gap_auto_fill_snapshots(
            all_results,
            None,
            expected_episode_count,
        ),
        message or "影巢与 MoviePilot 暂未找到可确认完整的整季资源",
    )


async def _gap_auto_fill_download_candidate(
    payload: GapSearchPayload,
    candidate: dict,
    source: str,
) -> tuple[dict, bool, str]:
    target_payload = payload.targets[0] if payload.targets else GapTargetPayload(
        season=_safe_int(payload.season, 0),
        episodes=list(payload.episodes),
        season_missing=not bool(payload.episodes),
    )
    target = {
        "season": _safe_int(target_payload.season, 0),
        "episodes": list(target_payload.episodes or payload.episodes),
        "season_missing": bool(target_payload.season_missing),
    }
    slug = (
        str(candidate.get("slug") or candidate.get("id") or "")
        if source == "hdhive"
        else ""
    )
    download_payload = GapDownloadPayload(
        result=candidate,
        tmdb_id=payload.tmdb_id,
        slug=slug,
        series_id=payload.series_id,
        series_name=payload.series_name,
        season=_safe_int(target_payload.season, payload.season),
        episodes=list(target_payload.episodes or payload.episodes),
        targets=[GapTargetPayload(**target)],
        type="tv",
    )
    if source == "moviepilot":
        response = await download_gap_moviepilot(download_payload)
        success = bool(
            isinstance(response, dict)
            and response.get("status") == "success"
        )
        message = (
            str(response.get("message") or "MoviePilot 整季下载已提交")
            if isinstance(response, dict)
            else "MoviePilot 整季下载未返回结果"
        )
        return response, success, message

    response = await download_gap_hdhive(download_payload)
    transfer_status = _gap_transfer_status(
        response.get("data") if isinstance(response, dict) else None
    )
    success = bool(
        isinstance(response, dict)
        and response.get("status") == "success"
        and _is_gap_transfer_success_status(transfer_status)
    )
    message = (
        str(response.get("message") or "影巢整季资源已转存")
        if isinstance(response, dict)
        else "影巢整季资源转存未返回结果"
    )
    return response, success, message


async def _run_gap_auto_fill_jobs(results: list[dict], uncertain_absences: bool = False):
    try:
        jobs = await list_gap_auto_fill_jobs(enabled_only=True)
    except Exception as e:
        logger.exception("[Gaps] 读取自动补季/集任务失败")
        _auto_fill_status.update(
            {
                "is_running": False,
                "error": str(e),
                "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
        return
    if not jobs:
        _auto_fill_status.update(
            {
                "is_running": False,
                "progress": 0,
                "total": 0,
                "processed": 0,
                "current_item": "",
                "error": "",
                "started_at": "",
                "finished_at": "",
            }
        )
        return

    started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    _auto_fill_status.update(
        {
            "is_running": True,
            "progress": 0,
            "total": len(jobs),
            "processed": 0,
            "current_item": "准备自动补季/集",
            "error": "",
            "started_at": started_at,
            "finished_at": "",
        }
    )
    series_by_id = {
        str(item.get("series_id") or ""): item
        for item in results
        if str(item.get("series_id") or "")
    }
    canonical_series = _gap_auto_fill_canonical_series(results)
    canonical_series_ids = {
        str(item.get("series_id") or "")
        for item in canonical_series.values()
        if str(item.get("series_id") or "")
    }

    try:
        for index, job in enumerate(jobs, start=1):
            series_id = str(job.get("series_id") or "")
            season_number = _safe_int(job.get("season_number"), 0)
            job_episodes = [
                _safe_int(episode, 0)
                for episode in (job.get("episodes") or [])
                if _safe_int(episode, 0) > 0
            ]
            series = series_by_id.get(series_id)
            series_name = str((series or {}).get("series_name") or job.get("series_name") or series_id)
            gap = _gap_auto_fill_target(
                series,
                season_number,
                job_episodes or None,
            )
            episode_label = (
                ""
                if not gap or gap.get("season_missing")
                else " " + ",".join(
                    f"E{episode}"
                    for episode in (gap.get("episodes") or [])[:8]
                )
            )
            label = f"{series_name} S{season_number:02d}{episode_label}"
            _auto_fill_status["current_item"] = f"检查 {label}"

            canonical = canonical_series.get(_gap_auto_fill_series_identity(series)) if series else None
            if series and series_id not in canonical_series_ids and canonical:
                canonical_library = str(canonical.get("library_name") or "更完整媒体库")
                await update_gap_auto_fill_job(
                    series_id,
                    season_number,
                    enabled=False,
                    status="disabled",
                    message=f"检测到同一剧集的重复媒体库副本，已改用“{canonical_library}”中的更完整条目",
                )
            elif not series and uncertain_absences:
                await update_gap_auto_fill_job(
                    series_id,
                    season_number,
                    status="waiting",
                    message="本次扫描存在跳过或异常，未确认该季/集缺口，任务继续保留",
                    require_enabled=True,
                )
            elif not gap:
                await update_gap_auto_fill_job(
                    series_id,
                    season_number,
                    enabled=False,
                    status="completed",
                    message="本次缺集扫描已无该季/集缺口，任务自动停止",
                )
            elif gap.get("anomaly"):
                await update_gap_auto_fill_job(
                    series_id,
                    season_number,
                    enabled=False,
                    status="blocked",
                    message="缺口数据存在异常，自动任务已停止",
                )
            else:
                expected_episode_count = _safe_int(gap.get("episode_count"), 0)
                target = {
                    "season": season_number,
                    "episodes": gap.get("episodes") or [],
                    "season_missing": bool(gap.get("season_missing")),
                    "episode_count": expected_episode_count,
                }
                targets = [target]
                target_kind = (
                    "整季资源"
                    if target["season_missing"]
                    else f"缺失集 E{','.join(str(episode) for episode in target['episodes'][:8])}"
                )
                search_job = await update_gap_auto_fill_job(
                    series_id,
                    season_number,
                    status="searching",
                    message=(
                        f"正在搜索 {target_kind} 并按完整度、画质排序"
                    ),
                    increment_attempts=True,
                    touch_run_at=True,
                    require_enabled=True,
                )
                if not search_job or not search_job.get("enabled"):
                    _auto_fill_status.update(
                        {
                            "processed": index,
                            "progress": int(index / len(jobs) * 100),
                            "current_item": f"已取消 {label}",
                        }
                    )
                    continue
                _auto_fill_status["current_item"] = f"搜索 {label}"
                payload = GapSearchPayload(
                    series_id=series_id,
                    series_name=series_name,
                    year=(series or {}).get("year") or job.get("year") or "",
                    season=season_number,
                    episodes=list(target["episodes"]),
                    targets=[GapTargetPayload(**target)],
                    tmdb_id=(series or {}).get("tmdb_id") or job.get("tmdb_id") or 0,
                    imdb_id=(series or {}).get("imdb_id") or job.get("imdb_id") or "",
                    library_name=(series or {}).get("library_name") or job.get("library_name") or "",
                    type="tv",
                    expected_episode_count=expected_episode_count,
                )
                candidate, candidate_source, result_snapshots, search_message = (
                    await _gap_auto_fill_pick_candidate(
                        payload,
                        season_number,
                        expected_episode_count,
                        target,
                    )
                )
                if not candidate:
                    message = search_message or (
                        "未找到可确认完整的目标单季包；"
                        "多季合集、残缺或完整性未知的资源不自动执行"
                    )
                    await update_gap_auto_fill_job(
                        series_id,
                        season_number,
                        status="waiting",
                        message=message,
                        resource_title="",
                        results=result_snapshots,
                        require_enabled=True,
                    )
                elif candidate_source == "hdhive" and candidate.get("ui_transfer_marked"):
                    resource_title = _gap_result_title(candidate)
                    await update_gap_auto_fill_job(
                        series_id,
                        season_number,
                        enabled=False,
                        status="completed",
                        message="最优影巢整季资源已转存，任务自动停止",
                        resource_title=resource_title,
                        results=result_snapshots,
                    )
                else:
                    resource_title = _gap_result_title(candidate)
                    source_label = (
                        "MoviePilot"
                        if candidate_source == "moviepilot"
                        else "影巢"
                    )
                    transfer_job = await update_gap_auto_fill_job(
                        series_id,
                        season_number,
                        status="transferring",
                        message=(
                            "正在提交最优 MoviePilot 整季下载"
                            if candidate_source == "moviepilot"
                            else "正在解锁并转存最优影巢整季资源"
                        ),
                        resource_title=resource_title,
                        results=result_snapshots,
                        require_enabled=True,
                    )
                    if not transfer_job or not transfer_job.get("enabled"):
                        _auto_fill_status.update(
                            {
                                "processed": index,
                                "progress": int(index / len(jobs) * 100),
                                "current_item": f"已取消 {label}",
                            }
                        )
                        continue
                    _auto_fill_status["current_item"] = (
                        f"下载 {label}"
                        if candidate_source == "moviepilot"
                        else f"转存 {label}"
                    )
                    if target["season_missing"] and not _gap_auto_fill_single_complete_season(
                        candidate,
                        season_number,
                        expected_episode_count,
                    ):
                        await update_gap_auto_fill_job(series_id, season_number, status="waiting",
                            message="仅自动处理目标季的完整单季包；多季、残缺或完整性未知的资源已跳过", require_enabled=True)
                        continue
                    response, success, message = await _gap_auto_fill_download_candidate(
                        payload,
                        candidate,
                        candidate_source,
                    )
                    if success:
                        await update_gap_auto_fill_job(
                            series_id,
                            season_number,
                            enabled=False,
                            status="completed",
                            message=f"{source_label}：{message}，任务自动停止",
                            resource_title=resource_title,
                        )
                    else:
                        await update_gap_auto_fill_job(
                            series_id,
                            season_number,
                            status="error",
                            message=message or f"{source_label}资源执行失败",
                            resource_title=resource_title,
                            require_enabled=True,
                        )

            _auto_fill_status.update(
                {
                    "processed": index,
                    "progress": int(index / len(jobs) * 100),
                }
            )
            await asyncio.sleep(0.5)
    except Exception as e:
        logger.exception("[Gaps] 自动补季/集任务异常")
        _auto_fill_status["error"] = str(e)
    finally:
        _auto_fill_status.update(
            {
                "is_running": False,
                "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )


def _gap_result_size_bytes(result: dict) -> int:
    """提取影巢/MP 资源体积，用于缺集候选排序。"""
    size = result.get("size")
    if isinstance(size, (int, float)) and size > 0:
        return int(size)
    text = " ".join(
        str(result.get(key) or "")
        for key in ("share_size", "size_text", "title", "name", "remark")
    )
    match = re.search(r"(\d+(?:\.\d+)?)\s*(tib|tb|gib|gb|g|mib|mb|m|kib|kb|k)", text, re.I)
    if not match:
        return 0
    value = float(match.group(1))
    unit = match.group(2).lower()
    multipliers = {
        "tib": 1024**4,
        "tb": 1024**4,
        "gib": 1024**3,
        "gb": 1024**3,
        "g": 1024**3,
        "mib": 1024**2,
        "mb": 1024**2,
        "m": 1024**2,
        "kib": 1024,
        "kb": 1024,
        "k": 1024,
    }
    return int(value * multipliers.get(unit, 1))


def _is_official_gap_resource(result: dict) -> bool:
    """识别影巢官组资源，优先使用 API 字段，兼容备注/组名兜底。"""
    for key in ("is_official", "official", "ui_is_official"):
        value = result.get(key)
        if isinstance(value, bool):
            return value
        if str(value).strip().lower() in {"1", "true", "yes", "y"}:
            return True
    text_parts: list[str] = []
    for key in ("group", "release_group", "sharer", "title", "name", "remark"):
        value = result.get(key)
        if value:
            text_parts.append(str(value))
    source = result.get("source")
    if isinstance(source, list):
        text_parts.extend(str(x) for x in source if x)
    elif source:
        text_parts.append(str(source))
    text = " ".join(text_parts).lower()
    return any(keyword in text for keyword in OFFICIAL_GROUP_KEYWORDS)


def _telegram_code(value: Any, limit: int = 120) -> str:
    text = str(value or "").replace("`", "'").strip()
    if len(text) > limit:
        text = f"{text[:limit - 1]}…"
    return f"`{text}`" if text else ""


def _gap_episode_summary(season: int, episodes: list[int]) -> str:
    nums = sorted({_safe_int(ep, 0) for ep in episodes if _safe_int(ep, 0) > 0})
    if not nums:
        return f"S{season:02d}"
    if len(nums) > 1 and nums == list(range(nums[0], nums[-1] + 1)):
        return f"S{season:02d} E{nums[0]:02d}-E{nums[-1]:02d}"
    return f"S{season:02d} " + ", ".join(f"E{num:02d}" for num in nums[:12])


def _normalise_gap_targets(
    season: int = 0,
    episodes: list[int] | None = None,
    targets: list[Any] | None = None,
) -> list[dict]:
    grouped: dict[int, set[int]] = defaultdict(set)
    season_only: set[int] = set()
    season_metadata: dict[int, dict[str, Any]] = {}
    for target in targets or []:
        if isinstance(target, BaseModel):
            raw = target.model_dump()
        elif isinstance(target, dict):
            raw = target
        else:
            continue
        target_season = _safe_int(raw.get("season"), -1)
        if target_season < 0:
            continue
        metadata = season_metadata.setdefault(target_season, {})
        season_title = str(raw.get("season_title") or "").strip()
        season_year = _safe_int(raw.get("season_year"), 0)
        if season_title and not metadata.get("season_title"):
            metadata["season_title"] = season_title
        if season_year > 0 and not metadata.get("season_year"):
            metadata["season_year"] = season_year
        raw_episodes = raw.get("episodes") or []
        if bool(raw.get("season_missing") or raw.get("season_only") or raw.get("full_season")) and not raw_episodes:
            season_only.add(target_season)
            grouped.setdefault(target_season, set())
        for ep in raw_episodes:
            ep_num = _safe_int(ep, 0)
            if ep_num > 0:
                grouped[target_season].add(ep_num)
    fallback_season = _safe_int(season, -1)
    if fallback_season >= 0:
        for ep in episodes or []:
            ep_num = _safe_int(ep, 0)
            if ep_num > 0:
                grouped[fallback_season].add(ep_num)
    return [
        {
            "season": item_season,
            "episodes": sorted(item_episodes),
            "season_missing": item_season in season_only and not item_episodes,
            **season_metadata.get(item_season, {}),
        }
        for item_season, item_episodes in sorted(grouped.items())
        if item_episodes or item_season in season_only
    ]


def _normalise_gap_media_type(value: Any = "tv") -> str:
    """将请求大厅/缺集页面的媒体类型收敛为 HDHive 支持的两种值。"""
    normalized = str(value or "tv").strip().lower()
    if normalized in {"movie", "film", "影片", "电影"}:
        return "movie"
    return "tv"


def _gap_targets_summary(targets: list[dict]) -> str:
    if not targets:
        return "全部缺失"
    if len(targets) == 1:
        target = targets[0]
        if bool(target.get("season_missing")) and not target.get("episodes"):
            return f"S{_safe_int(target.get('season'), 0):02d} 整季"
        return _gap_episode_summary(target["season"], target["episodes"])
    parts = [
        f"S{_safe_int(target.get('season'), 0):02d} 整季"
        if bool(target.get("season_missing")) and not target.get("episodes")
        else _gap_episode_summary(target["season"], target["episodes"])
        for target in targets[:4]
    ]
    extra = len(targets) - len(parts)
    return " / ".join(parts) + (f" / +{extra}季" if extra > 0 else "")


def _full_series_episode_spans(text: str) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    patterns = [
        r"(?<![a-z0-9])s0?\d{1,2}[ ._-]*e0*(\d{1,4})(?:\s*(?:-|~|至|到)\s*(?:e|ep)?0*(\d{1,4}))?(?!\d)",
        r"(?<![a-z0-9])(?:e|ep|episode)[ ._-]*0*(\d{1,4})(?:\s*(?:-|~|至|到)\s*(?:e|ep)?0*(\d{1,4}))?(?!\d)",
        r"第\s*0*(\d{1,4})(?:\s*(?:-|~|至|到)\s*0*(\d{1,4}))?\s*[集期话話]",
    ]
    for pattern in patterns:
        for match in re.finditer(pattern, text):
            start = _safe_int(match.group(1), 0)
            end = _safe_int(match.group(2), start)
            if start > 0:
                spans.append((min(start, end), max(start, end)))
    return spans


def _is_full_series_gap_resource(result: dict) -> tuple[bool, str]:
    """仅识别跨季/整剧合集。单季完整包应走 season_pack，避免 S02 被误标成全集。"""
    text = _normalise_title(_result_match_text(result))
    if not text:
        return False, "未知资源"

    explicit_seasons = {
        season
        for season in _explicit_title_seasons(text)
        if _safe_int(season, -1) >= 0
    }
    collection_count = _season_collection_count(text)
    pack_signal = bool(
        collection_count > 1
        or re.search(
            r"全集|合集|整剧|全系列|全季合集|"
            r"complete[ ._-]*series|full[ ._-]*series|series[ ._-]*pack|batch|collection",
            text,
            re.I,
        )
    )
    # “整季/全季/complete/full season/season pack” 在单季标题里很常见，不能当作跨季全集。
    multi_season_range = bool(
        re.search(r"(?<![a-z0-9])s0?\d{1,2}\s*(?:-|~|至|到|to)\s*s?0?\d{1,2}(?![a-z0-9])", text)
        or re.search(r"第\s*\d{1,2}\s*(?:-|~|至|到)\s*\d{1,2}\s*季", text)
        or re.search(r"(?<![a-z0-9])season[ ._-]*\d{1,2}\s*(?:-|~|to|至|到)\s*(?:season[ ._-]*)?\d{1,2}(?![a-z0-9])", text)
    )
    episode_spans = _full_series_episode_spans(text)
    broad_episode_ranges = [
        (start, end)
        for start, end in episode_spans
        if start <= 1 and end - start + 1 >= 6
    ]
    has_broad_episode_range = bool(broad_episode_ranges)
    has_single_episode = any(
        start == end and not any(range_start <= start <= range_end for range_start, range_end in broad_episode_ranges)
        for start, end in episode_spans
    )
    ongoing_pack_signal = bool(re.search(r"(?:更新到|更新至|更到|更至|至|到)\s*0*\d{1,4}\s*[集期话話]", text))
    single_season_only = len(explicit_seasons) == 1 and collection_count <= 1 and not multi_season_range

    if has_single_episode and not (pack_signal or has_broad_episode_range or ongoing_pack_signal):
        return False, "单集资源"
    if single_season_only:
        return False, "单季资源"
    if pack_signal or multi_season_range or collection_count > 1:
        return True, "全集"
    # 无明确季号的宽泛合集/大跨度集数，仍可视为整剧资源
    if not explicit_seasons and (has_broad_episode_range or ongoing_pack_signal):
        return True, "全集"
    if episode_spans or has_single_episode:
        return False, "单集资源"
    return False, "非全集"


def _choose_full_series_gap_result(
    result: dict,
    annotate_targets: list[dict],
    *,
    assume_first_season_when_ambiguous: bool = False,
    series_name: str = "",
) -> dict:
    """全集重下标注：跨季/整剧合集优先；否则保留单季整季包（含 S02）。"""
    full_item = _mark_full_series_gap_result(result)
    season_item = _annotate_gap_match_for_targets(
        result,
        annotate_targets,
        assume_first_season_when_ambiguous=assume_first_season_when_ambiguous,
        series_name=series_name,
    )
    season_kind = str(season_item.get("ui_episode_match_kind") or "")
    # 真正跨季全集优先，避免“S01-S02 合集”被压成 S01 整季包。
    if full_item.get("ui_full_series") is True:
        return full_item
    if season_kind in {"season_pack", "episode_pack"}:
        chosen = season_item
        chosen["ui_download_mode"] = "normal"
        chosen["ui_full_series"] = False
        if season_kind == "season_pack":
            target_season = _safe_int(chosen.get("ui_target_season"), 0)
            if target_season > 0:
                chosen["ui_episode_match_text"] = f"S{target_season:02d} 整季包"
            else:
                chosen["ui_episode_match_text"] = chosen.get("ui_episode_match_text") or "整季包"
        return chosen
    return full_item


def _mark_full_series_gap_result(result: dict) -> dict:
    item = dict(result)
    is_full_series, label = _is_full_series_gap_resource(item)
    item["ui_episode_match_ratio"] = 1 if is_full_series else 0
    item["ui_episode_match_kind"] = "full_series" if is_full_series else "none"
    item["ui_episode_match_text"] = "全集" if is_full_series else label
    item["ui_full_series"] = is_full_series
    if is_full_series:
        item["ui_download_mode"] = "normal"
    else:
        item["ui_download_blocked"] = True
        item["ui_download_block_reason"] = f"{label}，全集重下不会提交"
    return item


def _download_gap_targets_from_result(result: dict, targets: list[dict], series_name: str = "") -> tuple[str, list[dict], list[dict]]:
    annotated_result = _annotate_gap_match_for_targets(result, targets, series_name=series_name) if targets else dict(result)
    matched_targets = annotated_result.get("ui_gap_targets")
    if not isinstance(matched_targets, list) or not matched_targets:
        matched_targets = result.get("ui_gap_targets") if isinstance(result.get("ui_gap_targets"), list) else []

    if not matched_targets and str(annotated_result.get("ui_episode_match_kind") or "") != "none":
        matched_targets = [
            {
                "season": annotated_result.get("ui_target_season"),
                "episodes": annotated_result.get("ui_target_episodes") or [],
                "matched_episodes": annotated_result.get("ui_matched_episodes") or [],
                "file_season": annotated_result.get("ui_file_season") or annotated_result.get("ui_target_season"),
                "match_kind": annotated_result.get("ui_episode_match_kind"),
            }
        ]

    display_grouped: dict[int, set[int]] = defaultdict(set)
    file_grouped: dict[int, set[int]] = defaultdict(set)
    display_season_only: set[int] = set()
    file_season_only: set[int] = set()
    kinds: set[str] = set()
    for target in matched_targets or []:
        if not isinstance(target, dict):
            continue
        match_kind = str(target.get("match_kind") or "").strip()
        if not match_kind or match_kind == "none":
            continue
        display_season = _safe_int(target.get("season"), -1)
        file_season = _safe_int(target.get("file_season"), display_season)
        raw_episodes = target.get("matched_episodes") or target.get("episodes") or []
        episodes = sorted({_safe_int(ep, 0) for ep in raw_episodes if _safe_int(ep, 0) > 0})
        season_missing = bool(target.get("season_missing")) and not episodes
        if display_season < 0 or file_season < 0 or (not episodes and not season_missing):
            continue
        kinds.add(match_kind)
        if season_missing:
            display_grouped.setdefault(display_season, set())
            file_grouped.setdefault(file_season, set())
            display_season_only.add(display_season)
            file_season_only.add(file_season)
        else:
            display_grouped[display_season].update(episodes)
            file_grouped[file_season].update(episodes)

    display_targets = [
        {
            "season": item_season,
            "episodes": sorted(item_episodes),
            "season_missing": item_season in display_season_only and not item_episodes,
        }
        for item_season, item_episodes in sorted(display_grouped.items())
        if item_episodes or item_season in display_season_only
    ]
    file_targets = [
        {
            "season": item_season,
            "episodes": sorted(item_episodes),
            "season_missing": item_season in file_season_only and not item_episodes,
        }
        for item_season, item_episodes in sorted(file_grouped.items())
        if item_episodes or item_season in file_season_only
    ]
    if not display_targets and targets:
        display_targets = targets
    if not file_targets and display_targets:
        file_targets = display_targets

    if not kinds:
        match_kind = str(annotated_result.get("ui_episode_match_kind") or "")
    elif kinds.intersection({"season_pack", "episode_pack"}):
        match_kind = "season_pack" if "season_pack" in kinds else "episode_pack"
    else:
        match_kind = "episode"
    return match_kind, display_targets, file_targets


def _is_season_only_gap_target(target: dict | None) -> bool:
    if not isinstance(target, dict):
        return False
    return bool(target.get("season_missing")) and not target.get("episodes")


def _is_complete_season_gap_hdhive_result(item: dict, full_series: bool = False) -> bool:
    """影巢缺集搜索只展示完整整季/全集资源。"""
    if not isinstance(item, dict):
        return False
    if full_series:
        kind = str(item.get("ui_episode_match_kind") or "")
        if kind in {"full_series", "season_pack"} or item.get("ui_full_series") is True:
            return True
        matched_targets = item.get("ui_gap_targets")
        if isinstance(matched_targets, list):
            for target in matched_targets:
                if isinstance(target, dict) and str(target.get("match_kind") or "") in {"full_series", "season_pack"}:
                    return True
        return False
    if str(item.get("ui_episode_match_kind") or "") == "season_pack":
        return True
    matched_targets = item.get("ui_gap_targets")
    if isinstance(matched_targets, list):
        for target in matched_targets:
            if isinstance(target, dict) and str(target.get("match_kind") or "") == "season_pack":
                return True
    return False


def _annotate_hdhive_movie_result(result: dict) -> dict:
    """电影没有季/集匹配概念，保留资源并提供统一的 UI 状态字段。"""
    item = dict(result)
    title_year = re.search(r"[（(]\s*((?:18|19|20|21)\d{2})\s*[）)]", str(item.get("title") or ""))
    if title_year:
        item["year"] = int(title_year.group(1))
    item.update(
        {
            "ui_episode_match_ratio": 1.0,
            "ui_episode_match_kind": "movie",
            "ui_episode_match_text": "电影资源",
            "ui_matched_episodes": [],
            "ui_gap_targets": [],
            "ui_download_mode": "normal",
        }
    )
    return item


def _is_season_only_gap_match(item: dict, targets: list[dict]) -> bool:
    if str(item.get("ui_episode_match_kind") or "") != "season_pack":
        return False
    season_only = {
        _safe_int(target.get("season"), -1)
        for target in targets
        if _is_season_only_gap_target(target)
    }
    if not season_only:
        return False
    matched_targets = item.get("ui_gap_targets")
    if isinstance(matched_targets, list):
        for target in matched_targets:
            if (
                isinstance(target, dict)
                and _safe_int(target.get("season"), -1) in season_only
                and not target.get("episodes")
            ):
                return True
    return _safe_int(item.get("ui_target_season"), -1) in season_only and not item.get("ui_target_episodes")


def _gap_result_title(result: dict) -> str:
    return (
        result.get("title")
        or result.get("name")
        or result.get("resource_name")
        or result.get("resource_title")
        or result.get("share_name")
        or ""
    )


def _gap_history_item_id(payload: GapDownloadPayload) -> str:
    series_id = str(payload.series_id or "").strip()
    tmdb_id = _safe_int(payload.tmdb_id, 0)
    if series_id:
        target = f"series:{series_id}"
    elif tmdb_id > 0:
        target = f"tmdb:{tmdb_id}"
    else:
        name = re.sub(r"[^a-z0-9]+", "-", str(payload.series_name or "").strip().lower()).strip("-")
        target = f"name:{name or 'unknown'}"
    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    if targets:
        target_key = "|".join(
            f"s{_safe_int(item.get('season'), 0):02d}:"
            + "-".join(f"{episode:02d}" for episode in item.get("episodes", []))
            for item in targets
        )
        return f"gap:{target}:{target_key}"
    return f"gap:{target}:all"


def _gap_history_item_name(payload: GapDownloadPayload) -> str:
    series_name = str(payload.series_name or "").strip() or "缺集资源"
    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    if bool(payload.full_series) and not targets:
        episode_text = "全集重下"
    else:
        episode_text = _gap_targets_summary(targets) if targets else _gap_episode_summary(_safe_int(payload.season, 0), payload.episodes)
    return f"{series_name} {episode_text}".strip()


def _gap_subscribe_history_item_id(payload: GapMoviePilotSubscribePayload, targets: list[dict]) -> str:
    series_id = str(payload.series_id or "").strip()
    tmdb_id = _safe_int(payload.tmdb_id, 0)
    if series_id:
        target = f"series:{series_id}"
    elif tmdb_id > 0:
        target = f"tmdb:{tmdb_id}"
    else:
        name = re.sub(r"[^a-z0-9]+", "-", str(payload.series_name or "").strip().lower()).strip("-")
        target = f"name:{name or 'unknown'}"
    if targets:
        target_key = "|".join(
            f"s{_safe_int(item.get('season'), 0):02d}:"
            + "-".join(f"{episode:02d}" for episode in item.get("episodes", []))
            for item in targets
        )
        return f"gap-subscribe:{target}:{target_key}"
    return f"gap-subscribe:{target}:all"


def _gap_subscribe_history_item_name(payload: GapMoviePilotSubscribePayload, targets: list[dict]) -> str:
    series_name = str(payload.series_name or "").strip() or "缺集订阅"
    return f"{series_name} {_gap_targets_summary(targets)}".strip()


def _mp_subscription_best_version_enabled(subscription: dict | None) -> bool:
    if not isinstance(subscription, dict):
        return False
    return (
        _safe_int(subscription.get("best_version"), 0) > 0
        or _safe_int(subscription.get("best_version_full"), 0) > 0
        or _safe_int(subscription.get("current_priority"), 0) > 0
        or bool(subscription.get("episode_priority"))
    )


async def _disable_mp_gap_best_version(mp: MoviePilotClient, subscription: dict | None) -> tuple[bool, str]:
    """缺集订阅必须保持普通订阅，避免 MP 洗版按全集包逻辑处理。"""
    if not _mp_subscription_best_version_enabled(subscription):
        return False, ""
    resp = await mp.disable_subscription_best_version(subscription or {})
    if resp and resp.get("success"):
        return True, ""
    message = resp.get("message", "关闭洗版失败") if isinstance(resp, dict) else "MoviePilot API 无响应"
    return False, message


def _mp_gap_service_unavailable(mp: MoviePilotClient, message: str = "") -> bool:
    if getattr(mp, "last_status_code", 0) in {502, 503, 504}:
        return True
    return "MoviePilot 服务暂不可用" in str(message or "")


def _gap_transfer_status_label(status: str) -> str:
    return {
        "unlocked": "已解锁",
        "transferred": "已转存",
        "already_owned": "已在 115",
        "submitted": "已提交转存",
        "success": "已转存",
        "ok": "已转存",
        "not_115": "非 115 资源",
        "password_error": "分享密码异常",
        "error": "失败",
    }.get(str(status or "").strip().lower(), str(status or "").strip() or "未知状态")


def _gap_history_message(prefix: str, payload: GapDownloadPayload, result: dict | None = None, status: str = "", extra: str = "") -> str:
    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    target_text = "全集重下" if bool(payload.full_series) and not targets else (
        _gap_targets_summary(targets) if targets else _gap_episode_summary(_safe_int(payload.season, 0), payload.episodes)
    )
    parts = [prefix, target_text]
    title = _gap_result_title(result or payload.result or {})
    if title:
        parts.append(f"资源: {title}")
    if status:
        parts.append(f"状态: {_gap_transfer_status_label(status)}")
    if extra:
        parts.append(extra)
    return " · ".join(part for part in parts if part)


def _normalize_gap_resource_key(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return ""
    if text.startswith(("http://", "https://")):
        parsed = urlparse(text)
        path = parsed.path.rstrip("/") or "/"
        return urlunparse((parsed.scheme.lower(), parsed.netloc.lower(), path, "", parsed.query, ""))
    return text.strip("/")


def _gap_resource_key_candidates(result: dict) -> list[str]:
    keys: list[str] = []
    for field in ("slug", "resource_url", "page_url", "url", "id", "hdhive_slug"):
        value = result.get(field)
        if isinstance(value, (dict, list, tuple, set)):
            continue
        key = _normalize_gap_resource_key(value)
        if key and key not in keys:
            keys.append(key)
    return keys


def _gap_mp_resource_key(result: dict) -> str:
    """生成不暴露站点链接的 MP 候选资源键；同名跨站资源必须得到不同键。"""
    site_name = str(result.get("site_name") or result.get("site") or "").strip().lower()
    identity = ""
    for field in ("page_url", "enclosure", "download_url", "guid", "id"):
        value = result.get(field)
        if isinstance(value, (dict, list, tuple, set)):
            continue
        normalized = _normalize_gap_resource_key(value)
        if normalized:
            identity = f"{field}:{normalized}"
            break
    if not identity:
        title = str(_gap_result_title(result) or "").strip().lower()
        size = _safe_int(result.get("size"), 0)
        identity = f"fallback:{title}|{size}"
    digest = hashlib.sha256(f"{site_name}|{identity}".encode("utf-8")).hexdigest()
    return f"mp:{digest}"


_GAP_DOWNLOAD_STATUS_FIELDS = (
    "ui_download_task",
    "ui_download_status",
    "ui_download_label",
    "ui_download_progress",
    "ui_download_speed",
    "ui_download_eta",
    "ui_download_name",
    "ui_download_id",
    "ui_download_hash",
    "ui_download_state",
    "ui_downloader",
    "ui_downloader_type",
)


def _gap_download_task_id(item: dict | None) -> str:
    if not isinstance(item, dict):
        return ""
    for key in ("ui_download_hash", "ui_download_id", "torrent_hash", "torrent_id", "download_id", "hash"):
        value = str(item.get(key) or "").strip().lower()
        if value:
            return value
    return ""


def _clear_gap_download_status(item: dict) -> None:
    for key in _GAP_DOWNLOAD_STATUS_FIELDS:
        item.pop(key, None)


async def _apply_gap_download_bindings(results: list[dict]) -> list[dict]:
    """同一下载器任务只回显到用户实际点击的站点候选。"""
    if not results:
        return results
    resource_keys = [_gap_mp_resource_key(item) for item in results]
    task_ids = [_gap_download_task_id(item) for item in results]
    bindings = await list_gap_download_bindings(resource_keys, task_ids)
    bound_keys_by_task = {
        str(binding.get("task_id") or "").strip().lower(): key
        for key, binding in bindings.items()
        if str(binding.get("task_id") or "").strip()
    }
    if not bound_keys_by_task:
        return results

    for item, resource_key in zip(results, resource_keys):
        task_id = _gap_download_task_id(item)
        bound_resource_key = bound_keys_by_task.get(task_id)
        if bound_resource_key and bound_resource_key != resource_key:
            _clear_gap_download_status(item)
    return results


async def _save_gap_download_binding_for_result(
    mp: MoviePilotClient,
    result: dict,
    response: dict,
) -> dict:
    """从提交响应或下载器状态捕获任务 ID，并绑定到被点击的 MP 候选。"""
    sources = [response]
    for key in ("data", "episode_selection"):
        value = response.get(key)
        if isinstance(value, dict):
            sources.append(value)

    task_source = next((source for source in sources if _gap_download_task_id(source)), None)
    if not task_source:
        for attempt in range(4):
            annotated = await mp.annotate_downloader_statuses([result])
            candidate = annotated[0] if annotated else {}
            if _gap_download_task_id(candidate):
                task_source = candidate
                break
            if attempt < 3:
                await asyncio.sleep(0.75)
    if not task_source:
        return {}

    task_id = _gap_download_task_id(task_source)
    resource_key = _gap_mp_resource_key(result)
    saved = await save_gap_download_binding(
        resource_key,
        task_id,
        task_name=str(task_source.get("ui_download_name") or task_source.get("torrent_name") or ""),
        downloader_name=str(task_source.get("ui_downloader") or task_source.get("downloader") or ""),
        downloader_type=str(task_source.get("ui_downloader_type") or task_source.get("downloader_type") or ""),
    )
    if not saved:
        return {}
    return {"resource_key": resource_key, "task_id": task_id}


def _gap_transfer_status(resp: dict | None) -> str:
    if not isinstance(resp, dict):
        return ""
    status = str(resp.get("status") or "").strip().lower()
    if status:
        return status
    data = resp.get("data")
    if isinstance(data, dict):
        nested_status = str(data.get("status") or "").strip().lower()
        if nested_status:
            return nested_status
        if data.get("success") is True:
            return "success"
    if resp.get("success") is True:
        return "success"
    return ""


def _is_gap_transfer_success_status(status: str) -> bool:
    return str(status or "").strip().lower() in GAP_TRANSFER_SUCCESS_STATUSES


def _is_gap_resource_mark_status(status: str) -> bool:
    return str(status or "").strip().lower() in GAP_RESOURCE_MARK_STATUSES


async def _refresh_clouddrive_after_gap_transfer(status: str) -> dict:
    """影巢转存完成后，让 CD2 重新读取 115 挂载目录；失败不影响转存结果。"""
    if not _is_gap_transfer_success_status(status):
        return {"ok": False, "skipped": True, "message": "状态无需刷新 CloudDrive2"}

    from overlay.refiner_engine.services.clouddrive import CloudDriveClient

    cd2 = CloudDriveClient()
    try:
        result = await cd2.force_expire_dir_cache()
    finally:
        await cd2.close()

    if result.get("skipped"):
        logger.info("[Gaps] CloudDrive2 未配置，跳过目录缓存刷新")
    elif result.get("ok"):
        logger.info("[Gaps] CloudDrive2 目录缓存刷新成功")
    else:
        logger.warning("[Gaps] CloudDrive2 目录缓存刷新失败: %s", result.get("message", "未知错误"))
    return result


def _gap_target_brief(targets: list[dict]) -> str:
    if not targets:
        return "目标缺口"
    return _gap_targets_summary(targets)


def _season_number_from_text(text: str) -> int:
    value = str(text or "")
    for pattern in (
        r"(?<![a-z0-9])s0?(\d{1,2})(?![a-z0-9])",
        r"season[ ._-]*0?(\d{1,2})",
        r"第\s*0?(\d{1,2})\s*季",
    ):
        match = re.search(pattern, value, re.I)
        if match:
            return _safe_int(match.group(1), -1)
    return -1


def _season_episode_from_text(text: str, fallback_season: int = -1) -> tuple[int, int]:
    value = str(text or "")
    match = re.search(r"(?<![a-z0-9])s0?(\d{1,2})[ ._-]*e0?(\d{1,4})(?!\d)", value, re.I)
    if match:
        return _safe_int(match.group(1), -1), _safe_int(match.group(2), -1)
    match = re.search(r"(?<![a-z0-9])e0?(\d{1,4})(?!\d)", value, re.I)
    if match and fallback_season >= 0:
        return fallback_season, _safe_int(match.group(1), -1)
    match = re.search(r"第\s*0*(\d{1,4})\s*[集期话話]", value)
    if match and fallback_season >= 0:
        return fallback_season, _safe_int(match.group(1), -1)
    match = re.search(r"(?<!\d)0*(\d{1,4})\s*[集期话話]", value)
    if match and fallback_season >= 0:
        return fallback_season, _safe_int(match.group(1), -1)
    return fallback_season, -1


async def _cloud115_collect_seasons(c115, folder_id: str, depth: int = 0, season_hint: int = -1) -> tuple[dict[int, set[int]], set[int], list[str], list[str]]:
    episodes_by_season: dict[int, set[int]] = defaultdict(set)
    seasons_with_content: set[int] = set()
    names: list[str] = []
    path_ids: list[str] = []
    page_limit = 115
    offset = 0
    max_pages = 50
    for _ in range(max_pages):
        result = await c115.list_files(str(folder_id), limit=page_limit, offset=offset)
        if not isinstance(result, dict) or not result.get("state"):
            if offset == 0:
                return episodes_by_season, seasons_with_content, names, path_ids
            break

        if offset == 0:
            for item in result.get("path") or []:
                if isinstance(item, dict) and item.get("cid"):
                    path_ids.append(str(item.get("cid")))

        items = [item for item in (result.get("data") or []) if isinstance(item, dict)]
        for item in items:
            name = str(item.get("n") or "")
            if name:
                names.append(name)
            is_folder = _safe_int(item.get("fc"), 1) == 0 or (item.get("cid") and not item.get("fid"))
            if is_folder:
                item_season = _season_number_from_text(name)
                next_hint = item_season if item_season >= 0 else season_hint
                if next_hint >= 0:
                    seasons_with_content.add(next_hint)
                if depth < 3 and item.get("cid"):
                    child_eps, child_seasons, child_names, _ = await _cloud115_collect_seasons(
                        c115,
                        str(item.get("cid")),
                        depth + 1,
                        next_hint,
                    )
                    names.extend(child_names[:20])
                    seasons_with_content.update(child_seasons)
                    for season, eps in child_eps.items():
                        episodes_by_season[season].update(eps)
                continue
            season, episode = _season_episode_from_text(name, season_hint)
            if season >= 0:
                seasons_with_content.add(season)
                if episode > 0:
                    episodes_by_season[season].add(episode)

        total = _safe_int(result.get("count"), 0)
        if not items or len(items) < page_limit or (total > 0 and offset + len(items) >= total):
            break
        offset += len(items)
    return episodes_by_season, seasons_with_content, names, path_ids


def _cloud115_folder_satisfies_targets(
    episodes_by_season: dict[int, set[int]],
    seasons_with_content: set[int],
    targets: list[dict],
) -> bool:
    if not targets:
        return bool(seasons_with_content or any(episodes_by_season.values()))
    for target in targets:
        season = _safe_int(target.get("season"), -1)
        if season < 0:
            continue
        episodes = sorted({_safe_int(ep, 0) for ep in target.get("episodes") or [] if _safe_int(ep, 0) > 0})
        if episodes:
            if not set(episodes).issubset(episodes_by_season.get(season, set())):
                return False
        elif season not in seasons_with_content and not episodes_by_season.get(season):
            return False
    return True


def _cloud115_item_name(item: dict) -> str:
    return str(item.get("n") or item.get("file_name") or item.get("name") or "").strip()


def _cloud115_item_is_folder(item: dict) -> bool:
    return _safe_int(item.get("fc"), 1) == 0 or bool(item.get("cid") and not item.get("fid"))


def _gap_recover_search_terms(payload: GapDownloadPayload, result: dict) -> list[str]:
    terms: list[str] = []
    for value in (
        _gap_result_title(result),
        result.get("resource_title"),
        result.get("name"),
        payload.series_name,
    ):
        text = str(value or "").strip()
        if text and text not in terms:
            terms.append(text)
        simple = re.sub(r"[\(\（][^\)\）]*[\)\）]", "", text).strip()
        if simple and simple not in terms:
            terms.append(simple)
    return terms[:4]


def _gap_transfer_folder_name(payload: GapDownloadPayload, result: dict) -> str:
    title = _gap_result_title(result) or payload.series_name or "缺集转存"
    title = re.sub(r"[\r\n\t]+", " ", str(title or "")).strip()
    title = re.sub(r'[\\/:*?"<>|]+', " ", title)
    title = re.sub(r"\s+", " ", title).strip(" .")
    if len(title) > 80:
        title = title[:80].rstrip(" .")
    return title or "缺集转存"


async def _ensure_cloud115_child_folder(c115, parent_id: str, folder_name: str) -> dict:
    parent_id = str(parent_id or "0")
    folder_name = str(folder_name or "").strip()
    if not folder_name:
        return {"ok": True, "folder_id": parent_id, "folder_name": ""}

    async def find_existing() -> str:
        listing = await c115.list_files(parent_id, limit=115)
        if not isinstance(listing, dict) or not listing.get("state"):
            return ""
        for item in listing.get("data") or []:
            if not isinstance(item, dict) or not _cloud115_item_is_folder(item):
                continue
            if _cloud115_item_name(item) == folder_name:
                return str(item.get("cid") or "").strip()
        return ""

    existing_id = await find_existing()
    if existing_id:
        return {"ok": True, "folder_id": existing_id, "folder_name": folder_name, "existing": True}

    created = await c115.create_folder(folder_name, parent_id)
    data = created.get("data") if isinstance(created, dict) else {}
    folder_id = ""
    if isinstance(data, dict):
        folder_id = str(data.get("cid") or data.get("file_id") or data.get("id") or "").strip()
    if not folder_id and isinstance(created, dict):
        folder_id = str(created.get("cid") or created.get("file_id") or created.get("id") or "").strip()
    if isinstance(created, dict) and created.get("state") is True and folder_id:
        return {"ok": True, "folder_id": folder_id, "folder_name": folder_name, "data": created}

    # 115 在并发创建或同名目录存在时可能不直接返回 cid，再查一次。
    existing_id = await find_existing()
    if existing_id:
        return {"ok": True, "folder_id": existing_id, "folder_name": folder_name, "existing": True, "data": created}

    message = ""
    if isinstance(created, dict):
        message = created.get("error") or created.get("message") or ""
    return {"ok": False, "message": message or f"115 创建目录失败: {folder_name}", "data": created}


async def _verify_cloud115_transfer_target(c115, folder_id: str, targets: list[dict]) -> dict:
    target_seasons = {
        _safe_int(target.get("season"), -1)
        for target in targets
        if _safe_int(target.get("season"), -1) >= 0
    }
    season_hint = next(iter(target_seasons)) if len(target_seasons) == 1 else -1
    episodes_by_season, seasons_with_content, names, _ = await _cloud115_collect_seasons(c115, folder_id, season_hint=season_hint)
    ok = _cloud115_folder_satisfies_targets(episodes_by_season, seasons_with_content, targets)
    return {
        "ok": ok,
        "episodes_by_season": {
            str(season): sorted(episodes)
            for season, episodes in sorted(episodes_by_season.items())
        },
        "seasons_with_content": sorted(seasons_with_content),
        "sample_names": names[:8],
        "message": "115 目标目录校验通过" if ok else "115 目标目录未找到匹配缺口文件",
    }


async def _wait_verify_cloud115_transfer_target(
    c115,
    folder_id: str,
    targets: list[dict],
    attempts: int = 5,
    delay: float = 2.0,
) -> dict:
    """115 转存可能异步落地，短轮询确认目标目录真的出现缺口文件。"""
    last_result: dict = {}
    for attempt in range(max(1, attempts)):
        last_result = await _verify_cloud115_transfer_target(c115, folder_id, targets)
        if last_result.get("ok"):
            if attempt:
                last_result["attempts"] = attempt + 1
            return last_result
        if attempt < attempts - 1:
            await asyncio.sleep(delay)
    last_result["attempts"] = attempts
    return last_result


def _missing_gap_targets_from_verify(verify_result: dict, targets: list[dict]) -> list[dict]:
    episodes_by_season: dict[int, set[int]] = defaultdict(set)
    raw_episodes = verify_result.get("episodes_by_season") if isinstance(verify_result, dict) else {}
    if isinstance(raw_episodes, dict):
        for raw_season, episodes in raw_episodes.items():
            season = _safe_int(raw_season, -1)
            if season < 0:
                continue
            episodes_by_season[season].update(_safe_int(ep, 0) for ep in episodes or [] if _safe_int(ep, 0) > 0)

    seasons_with_content = {
        _safe_int(season, -1)
        for season in ((verify_result or {}).get("seasons_with_content") or [])
        if _safe_int(season, -1) >= 0
    }
    missing: list[dict] = []
    for target in targets:
        season = _safe_int(target.get("season"), -1)
        if season < 0:
            continue
        episodes = sorted({_safe_int(ep, 0) for ep in target.get("episodes") or [] if _safe_int(ep, 0) > 0})
        if episodes:
            missing_episodes = [ep for ep in episodes if ep not in episodes_by_season.get(season, set())]
            if missing_episodes:
                missing.append({"season": season, "episodes": missing_episodes})
        elif season not in seasons_with_content and not episodes_by_season.get(season):
            missing.append({"season": season, "episodes": [], "season_missing": True})
    return missing


def _gap_episode_recover_search_terms(payload: GapDownloadPayload, result: dict, season: int, episode: int) -> list[str]:
    series_names: list[str] = []
    for value in (payload.series_name, _gap_result_title(result), result.get("resource_title"), result.get("name")):
        text = str(value or "").strip()
        simple = re.sub(r"[\(\（][^\)\）]*[\)\）]", "", text).strip()
        for candidate in (text, simple):
            if candidate and candidate not in series_names:
                series_names.append(candidate)

    episode_tokens = [
        f"S{season:02d}E{episode:03d}",
        f"S{season:02d}E{episode:02d}",
        f"S{season:02d}E{episode}",
        f"第{episode}集",
    ]
    terms: list[str] = []
    for name in series_names:
        for token in episode_tokens:
            term = f"{name} {token}".strip()
            if term not in terms:
                terms.append(term)
    return terms


def _cloud115_search_item_matches_episode(item: dict, series_name: str, season: int, episode: int) -> bool:
    name = _cloud115_item_name(item)
    if not name:
        return False
    series_token = _normalise_title(series_name)
    if series_token and series_token not in _normalise_title(name):
        return False
    item_season, item_episode = _season_episode_from_text(name, season)
    return item_season == season and item_episode == episode


async def _recover_existing_gap_episode_files(
    c115,
    payload: GapDownloadPayload,
    result: dict,
    folder_id: str,
    targets: list[dict],
    verify_result: dict | None = None,
) -> dict:
    """校验缺单集时，从 115 账号内精确搜索已有文件并复制回目标目录。"""
    missing_targets = _missing_gap_targets_from_verify(verify_result or {}, targets) if verify_result else targets
    missing_targets = [target for target in missing_targets if target.get("episodes")]
    if not missing_targets:
        return {"ok": False, "skipped": True, "message": "没有可按单集恢复的缺口"}

    source_ids: list[str] = []
    recovered_labels: list[str] = []
    missing_labels: list[str] = []
    checked_terms: set[str] = set()
    series_name = payload.series_name or _gap_result_title(result)
    for target in missing_targets:
        season = _safe_int(target.get("season"), -1)
        if season < 0:
            continue
        for episode in sorted({_safe_int(ep, 0) for ep in target.get("episodes") or [] if _safe_int(ep, 0) > 0}):
            found_id = ""
            for term in _gap_episode_recover_search_terms(payload, result, season, episode):
                if term in checked_terms:
                    continue
                checked_terms.add(term)
                search = await c115.search_files(term, limit=20)
                if not isinstance(search, dict) or not search.get("state"):
                    continue
                for item in search.get("data") or []:
                    if not isinstance(item, dict) or _cloud115_item_is_folder(item):
                        continue
                    if not _cloud115_search_item_matches_episode(item, series_name, season, episode):
                        continue
                    found_id = str(item.get("fid") or "").strip()
                    if found_id:
                        break
                if found_id:
                    break
            label = _gap_episode_summary(season, [episode])
            if found_id:
                if found_id not in source_ids:
                    source_ids.append(found_id)
                recovered_labels.append(label)
            else:
                missing_labels.append(label)

    if missing_labels:
        return {"ok": False, "message": f"115 账号内未找到可恢复文件: {', '.join(missing_labels[:8])}"}
    if not source_ids:
        return {"ok": False, "message": "115 账号内未找到可复制的缺口文件"}

    copy_result = await c115.copy_files(source_ids, folder_id)
    copy_ok = isinstance(copy_result, dict) and copy_result.get("state") is True
    copy_pending = isinstance(copy_result, dict) and _safe_int(copy_result.get("errno"), 0) == 990009
    if not copy_ok and not copy_pending:
        message = copy_result.get("error") or copy_result.get("message") if isinstance(copy_result, dict) else ""
        return {"ok": False, "message": message or "115 缺口文件复制失败", "data": copy_result}

    final_verify = await _wait_verify_cloud115_transfer_target(c115, folder_id, targets)
    if final_verify.get("ok"):
        return {
            "ok": True,
            "mode": "file_copy",
            "message": f"已从 115 账号内补拷缺口文件: {', '.join(recovered_labels[:8])}",
            "file_count": len(source_ids),
            "data": copy_result,
            "verify": final_verify,
        }
    return {
        "ok": False,
        "message": final_verify.get("message") or "115 已复制缺口文件，但目标目录仍未校验通过",
        "data": copy_result,
        "verify": final_verify,
    }


def _iter_text_values(value: Any):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _iter_text_values(item)
    elif isinstance(value, (list, tuple, set)):
        for item in value:
            yield from _iter_text_values(item)


def _share_item_name(item: dict) -> str:
    return str(item.get("n") or item.get("name") or item.get("file_name") or "").strip()


def _share_item_id(item: dict) -> str:
    return str(item.get("fid") or item.get("file_id") or item.get("cid") or "").strip()


def _share_item_is_folder(item: dict) -> bool:
    return _safe_int(item.get("fc"), 1) == 0 or bool(item.get("cid") and not item.get("fid"))


def _share_item_parent_cid(item: dict) -> str:
    return str(item.get("__share_parent_cid") or "0").strip() or "0"


def _share_item_episode(name: str, fallback_season: int = -1) -> tuple[int, int] | None:
    season, episode = _season_episode_from_text(name, fallback_season)
    if season < 0 or episode <= 0:
        return None
    return season, episode


def _share_item_matches_gap_targets(item: dict, targets: list[dict], full_series: bool = False) -> bool:
    if full_series or not targets:
        return True
    name = _share_item_name(item)
    season_from_name = _season_number_from_text(name)
    for target in targets:
        season = _safe_int(target.get("season"), -1)
        if season < 0:
            continue
        episodes = sorted({_safe_int(ep, 0) for ep in target.get("episodes") or [] if _safe_int(ep, 0) > 0})
        episode = _share_item_episode(name, season)
        if episode:
            item_season, item_episode = episode
            if item_season != season:
                continue
            if not episodes or item_episode in episodes:
                return True
        elif not episodes and season_from_name == season:
            return True
    return False


def _select_share_items_for_gap_targets(items: list[dict], targets: list[dict], full_series: bool = False) -> list[dict]:
    """Choose the smallest set of share items to receive, preferring folders over their children."""
    valid_items = [item for item in items if isinstance(item, dict)]
    if full_series or not targets:
        root_items = [item for item in valid_items if _share_item_parent_cid(item) == "0"]
        return root_items or valid_items

    season_only = {
        _safe_int(target.get("season"), -1)
        for target in targets
        if _is_season_only_gap_target(target)
    }
    selected: list[dict] = []
    selected_ids: set[str] = set()
    covered_seasons: set[int] = set()

    for item in valid_items:
        if not _share_item_is_folder(item):
            continue
        season = _season_number_from_text(_share_item_name(item))
        if season in season_only:
            item_id = _share_item_id(item)
            if item_id and item_id not in selected_ids:
                selected.append(item)
                selected_ids.add(item_id)
                covered_seasons.add(season)

    for item in valid_items:
        if _share_item_is_folder(item):
            continue
        episode = _share_item_episode(_share_item_name(item))
        if episode and episode[0] in covered_seasons:
            continue
        if not _share_item_matches_gap_targets(item, targets, full_series=False):
            continue
        item_id = _share_item_id(item)
        if item_id and item_id not in selected_ids:
            selected.append(item)
            selected_ids.add(item_id)

    if selected:
        return selected
    return [
        item
        for item in valid_items
        if _share_item_matches_gap_targets(item, targets, full_series=False)
    ]


async def _receive_already_owned_share_files(
    c115,
    payload: GapDownloadPayload,
    result: dict,
    transfer_resp: dict | None,
    folder_id: str,
    targets: list[dict],
) -> dict:
    """普通整包转存被 115 判重时，改用分享内 file_id 精准重新接收缺口文件。"""
    candidates: list[dict] = []
    seen: set[tuple[str, str]] = set()
    for text in _iter_text_values({"result": result, "transfer": transfer_resp or {}, "slug": payload.slug}):
        parsed = c115.extract_share_code(text)
        if not parsed:
            continue
        key = (str(parsed.get("share_code") or ""), str(parsed.get("receive_code") or ""))
        if key[0] and key not in seen:
            seen.add(key)
            candidates.append(parsed)
    if not candidates:
        return {"ok": False, "skipped": True, "message": "影巢返回体里没有可用于重新接收的 115 分享链接"}

    target_text = "全集资源" if payload.full_series and not targets else _gap_target_brief(targets)
    last_message = ""
    for parsed in candidates:
        share_code = parsed.get("share_code") or ""
        receive_code = parsed.get("receive_code") or ""
        files = await c115.list_share_files(share_code, receive_code, recursive=True)
        if not files.get("state"):
            last_message = files.get("error") or "115 分享快照读取失败"
            continue
        matched_items = _select_share_items_for_gap_targets(
            files.get("data") or [],
            targets,
            full_series=payload.full_series,
        )
        file_ids = []
        for item in matched_items:
            item_id = _share_item_id(item)
            if item_id and item_id not in file_ids:
                file_ids.append(item_id)
        if not file_ids:
            last_message = f"115 分享内没有匹配 {target_text} 的文件"
            continue

        folder_result = await _ensure_cloud115_child_folder(
            c115,
            folder_id,
            _gap_transfer_folder_name(payload, result),
        )
        if not folder_result.get("ok"):
            return folder_result
        destination_id = str(folder_result.get("folder_id") or folder_id)
        destination_name = str(folder_result.get("folder_name") or "")

        received_count = 0
        chunk_results: list[dict] = []
        failed_messages: list[str] = []
        for offset in range(0, len(file_ids), 50):
            chunk = file_ids[offset:offset + 50]
            receive_result = await c115.transfer_from_share(
                share_code,
                receive_code,
                destination_id,
                file_id=",".join(chunk),
            )
            state = isinstance(receive_result, dict) and receive_result.get("state") is True
            data = receive_result.get("data") if isinstance(receive_result, dict) else {}
            chunk_results.append({
                "state": state,
                "errno": receive_result.get("errno") if isinstance(receive_result, dict) else None,
                "error": (receive_result.get("error") or receive_result.get("message") or "")
                if isinstance(receive_result, dict) else "115 API 无响应",
                "file_count": len(chunk),
                "recv_file_count": data.get("recv_file_count") if isinstance(data, dict) else None,
            })
            if state:
                recv_count = data.get("recv_file_count") if isinstance(data, dict) else 0
                received_count += _safe_int(recv_count, 0) or len(chunk)
            else:
                message = chunk_results[-1]["error"] or "115 重新接收失败"
                failed_messages.append(str(message))
        if received_count > 0:
            verify_result = await _verify_cloud115_transfer_target(c115, destination_id, targets)
            if not verify_result.get("ok"):
                return {
                    "ok": False,
                    "message": verify_result.get("message") or f"115 已接收但未在目标目录校验到 {target_text}",
                    "folder_id": destination_id,
                    "folder_name": destination_name,
                    "data": chunk_results,
                    "verify": verify_result,
                }
            return {
                "ok": True,
                "mode": "share_receive",
                "message": (
                    f"已从 115 分享重新接收 {target_text} 到"
                    f"「{destination_name}」目录（{received_count} 个文件）"
                    if destination_name
                    else f"已从 115 分享重新接收 {target_text}（{received_count} 个文件）"
                ),
                "file_count": received_count,
                "folder_id": destination_id,
                "folder_name": destination_name,
                "data": chunk_results,
                "verify": verify_result,
            }
        if failed_messages:
            last_message = "；".join(failed_messages[:3])
    return {"ok": False, "message": last_message or "115 分享重新接收失败"}


async def _recover_already_owned_gap_transfer(
    payload: GapDownloadPayload,
    result: dict,
    folder_id: str,
    transfer_resp: dict | None = None,
) -> dict:
    """115 拒绝重复接收时，尝试从账号内已有文件复制回目标目录。"""
    if not settings.cloud115_cookie:
        return {"ok": False, "skipped": True, "message": "未配置 115 Cookie，无法查找已接收文件"}

    from overlay.refiner_engine.services.cloud115 import Cloud115Client

    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    target_text = _gap_target_brief(targets)
    c115 = Cloud115Client()
    try:
        share_result = await _receive_already_owned_share_files(
            c115,
            payload,
            result,
            transfer_resp,
            folder_id,
            targets,
        )
        if share_result.get("ok"):
            return share_result
        share_message = "" if share_result.get("skipped") else str(share_result.get("message") or "")

        checked: set[str] = set()
        for term in _gap_recover_search_terms(payload, result):
            search = await c115.search_files(term, limit=40)
            if not isinstance(search, dict) or not search.get("state"):
                continue
            for item in search.get("data") or []:
                if not isinstance(item, dict):
                    continue
                is_folder = _safe_int(item.get("fc"), 1) == 0 or (item.get("cid") and not item.get("fid"))
                source_id = str(item.get("cid") or item.get("fid") or "").strip()
                if not is_folder or not source_id or source_id in checked:
                    continue
                checked.add(source_id)
                episodes_by_season, seasons_with_content, _, path_ids = await _cloud115_collect_seasons(c115, source_id)
                if not _cloud115_folder_satisfies_targets(episodes_by_season, seasons_with_content, targets):
                    continue
                if str(folder_id) in path_ids:
                    return {
                        "ok": True,
                        "message": f"115 目标目录已有包含 {target_text} 的文件夹，已刷新 CD2",
                        "source_id": source_id,
                        "already_in_target": True,
                    }
                copy_result = await c115.copy_files([source_id], folder_id)
                if isinstance(copy_result, dict) and copy_result.get("state") is True:
                    return {
                        "ok": True,
                        "message": f"已从 115 账号内复制包含 {target_text} 的已有文件夹到转存目录",
                        "source_id": source_id,
                        "data": copy_result,
                    }
                if isinstance(copy_result, dict):
                    message = copy_result.get("error") or copy_result.get("message") or "115 复制失败"
                else:
                    message = "115 复制无响应"
                if isinstance(copy_result, dict) and _safe_int(copy_result.get("errno"), 0) == 990009:
                    return {
                        "ok": True,
                        "message": f"115 正在复制包含 {target_text} 的已有文件夹，请稍后查看 CD2",
                        "source_id": source_id,
                        "data": copy_result,
                    }
                return {"ok": False, "message": f"115 已找到已有文件夹，但复制失败: {message}", "data": copy_result}
        file_result = await _recover_existing_gap_episode_files(c115, payload, result, folder_id, targets)
        if file_result.get("ok"):
            return file_result
        file_message = "" if file_result.get("skipped") else str(file_result.get("message") or "")
        return {
            "ok": False,
            "message": (
                f"115 提示已转存过，但账号内未找到包含 {target_text} 的已有文件；"
                f"{file_message or share_message or '无法直接重新接收'}"
            ),
        }
    finally:
        await c115.close()


async def _notify_gap_hdhive_transfer(payload: GapDownloadPayload, resp: dict, ok: bool, message: str = ""):
    """发送缺集影巢解锁/转存结果；通知失败不影响业务接口。"""
    try:
        tg = TelegramNotifier()
        if not tg.is_configured:
            await tg.close()
            return

        status = _gap_transfer_status(resp)
        icon = "✅" if ok and status == "transferred" else ("ℹ️" if ok else "❌")
        status_label = {
            "unlocked": "已解锁",
            "transferred": "转存成功",
            "already_owned": "已在 115 中",
            "submitted": "已提交转存",
            "success": "转存成功",
            "ok": "转存成功",
            "not_115": "非 115 资源",
            "password_error": "分享密码异常",
            "error": "转存失败",
        }.get(status, message or status or "转存完成")

        result = payload.result or {}
        is_ed2k = str(result.get("transfer_mode") or "").lower() == "ed2k_offline" or bool(result.get("ed2k_urls") or result.get("ed2k_url"))
        lines_prefix = "🔗 *ED2K 离线转存*" if is_ed2k else "📁 *115 分享转存*"
        heading = (
            "缺集补全完成"
            if ok and status in {"transferred", "success", "ok"}
            else (
                "缺集资源已就绪"
                if ok and status == "already_owned"
                else ("缺集补全已提交" if ok else "缺集补全失败")
            )
        )
        lines = [f"{icon} *{heading}*", lines_prefix, "━━━━━━━━━━━━"]
        if payload.series_name:
            lines.append(f"📺 *剧集* {_telegram_code(payload.series_name)}")
        episode_text = _gap_episode_summary(_safe_int(payload.season, 0), payload.episodes)
        if episode_text:
            lines.append(f"🎯 *补全范围* `{episode_text}`")
        title = _gap_result_title(result)
        if title:
            lines.append(f"📦 *资源* {_telegram_code(title)}")
        lines.append(f"🔁 *状态* *{status_label}*")
        size = result.get("share_size") or result.get("size") or ""
        if size:
            lines.append(f"💾 *大小* `{size}`")
        points = result.get("unlock_points")
        if points not in (None, ""):
            lines.append(f"🪙 *积分* `{points}`")
        if message and not ok:
            lines.append(f"⚠️ *原因* {_telegram_code(message, 180)}")

        await tg.send_message("\n".join(lines))
        await tg.close()
    except Exception as e:
        logger.warning("[Gaps] Telegram 缺集转存通知失败: %s", e)


def _episode_target_id(series_id: str, season: int, episode: int) -> str:
    return make_gap_episode_target_id(series_id, season, episode)


def _season_target_id(series_id: str, season: int) -> str:
    return make_gap_season_target_id(series_id, season)


def _series_tmdb_id(series: dict) -> int:
    provider_ids = series.get("ProviderIds") or {}
    return _safe_int(provider_ids.get("Tmdb") or provider_ids.get("TmdbId"), 0)


_GENERIC_SERIES_NAMES = {"", "未命名", "未命名剧集", "unknown", "untitled", "n/a", "none"}


def _gap_series_name_candidate(value) -> str:
    text = str(value or "").strip()
    return "" if text.lower() in _GENERIC_SERIES_NAMES else text


async def _tmdb_tv_id_for_imdb(imdb_id: str) -> int:
    """通过 IMDb ID 反查 TMDB 剧集 ID。"""
    imdb_id = str(imdb_id or "").strip()
    if not imdb_id.startswith("tt"):
        return 0
    api_key, proxy_url = _trailing_aired_tmdb_config()
    if not api_key:
        return 0
    try:
        async with GatewayAsyncClient(
            proxy=proxy_url or None, timeout=4.0, follow_redirects=False,
        ) as client:
            response = await client.get(
                f"https://api.themoviedb.org/3/find/{imdb_id}",
                params={"api_key": api_key, "external_source": "imdb_id", "language": "zh-CN"},
            )
            response.raise_for_status()
            payload = response.json()
    except Exception as e:
        logger.info("[Gaps] IMDb 转 TMDB 失败: %s (%s)", imdb_id, type(e).__name__)
        return 0
    for item in (payload or {}).get("tv_results") or []:
        tmdb_id = _safe_int(item.get("id"), 0)
        if tmdb_id > 0:
            return tmdb_id
    return 0


async def _gap_series_display_meta(series: dict, cache: dict) -> dict:
    """补全 Emby 条目缺失的剧名与年份，优先本地字段，其次 TMDb/IMDb。"""
    name = (
        _gap_series_name_candidate(series.get("Name"))
        or _gap_series_name_candidate(series.get("SortName"))
    )
    year = _safe_int(series.get("ProductionYear"), 0)
    if name and year:
        return {"name": name, "year": year}
    provider_ids = series.get("ProviderIds") or {}
    tmdb_id = _series_tmdb_id(series)
    imdb_id = str(provider_ids.get("Imdb") or "").strip()
    cache_key = f"series-display:{tmdb_id or imdb_id or series.get('Id')}"
    cached = cache.get(cache_key)
    if isinstance(cached, dict):
        return cached
    api_key, proxy_url = _trailing_aired_tmdb_config()
    if api_key and (tmdb_id or imdb_id):
        try:
            if not tmdb_id and imdb_id:
                tmdb_id = await _tmdb_tv_id_for_imdb(imdb_id)
            if tmdb_id:
                async with GatewayAsyncClient(
                    proxy=proxy_url or None, timeout=4.0, follow_redirects=False,
                ) as client:
                    response = await client.get(
                        f"https://api.themoviedb.org/3/tv/{tmdb_id}",
                        params={"api_key": api_key, "language": "zh-CN"},
                    )
                    response.raise_for_status()
                    payload = response.json()
                name = (
                    name
                    or _gap_series_name_candidate(payload.get("name"))
                    or _gap_series_name_candidate(payload.get("original_name"))
                )
                year = year or _safe_int(str(payload.get("first_air_date") or "")[:4], 0)
        except Exception as e:
            logger.info("[Gaps] TMDb 剧名补全失败: %s (%s)", tmdb_id or imdb_id, type(e).__name__)
    result = {"name": name or "未命名剧集", "year": year or ""}
    cache[cache_key] = result
    return result


def _tmdb_season_air_date(season: dict) -> str:
    return str(
        season.get("air_date")
        or season.get("AirDate")
        or season.get("first_air_date")
        or season.get("FirstAirDate")
        or ""
    ).strip()


def _tmdb_season_started(season: dict) -> bool:
    air_date = _tmdb_season_air_date(season)
    if not air_date:
        return False
    try:
        return datetime.fromisoformat(air_date[:10]).date() <= datetime.now().date()
    except ValueError:
        return False


def _tmdb_episode_count(season: dict) -> int:
    return _safe_int(
        season.get("episode_count")
        or season.get("episodeCount")
        or season.get("total_episode")
        or season.get("totalEpisode"),
        0,
    )


def _tmdb_season_map(seasons: list[dict]) -> dict[int, dict]:
    season_map: dict[int, dict] = {}
    for season in seasons:
        season_num = _safe_int(season.get("season_number") or season.get("season"), 0)
        episode_count = _tmdb_episode_count(season)
        if season_num <= 0 or episode_count <= 0 or not _tmdb_season_started(season):
            continue
        season_map[season_num] = season
    if len(season_map) > 80:
        return {}
    return season_map


async def _fetch_expected_season_map(
    mp: MoviePilotClient | None,
    series: dict,
    season_cache: dict[str, dict[int, dict]] | None = None,
    timeout: float | None = None,
    require_complete: bool = False,
) -> dict[int, dict]:
    tmdb_id = _series_tmdb_id(series)
    if tmdb_id <= 0 or not mp or not mp.is_configured:
        return {}
    cache_key = str(tmdb_id)
    if season_cache is not None and cache_key in season_cache:
        return season_cache[cache_key]

    season_map: dict[int, dict] = {}
    try:
        if timeout and timeout > 0:
            seasons = await asyncio.wait_for(mp.get_tmdb_seasons(tmdb_id, strict=True), timeout=timeout)
        else:
            seasons = await mp.get_tmdb_seasons(tmdb_id, strict=True)
        season_map = _tmdb_season_map(seasons)
    except asyncio.TimeoutError:
        if require_complete:
            raise inventory.VerificationError("season_summary_timeout", "TMDB 季信息超时")
        logger.info(
            "[Gaps] 读取 TMDB 季信息超时，降级用 Emby 本地推断: %s tmdb=%s timeout=%.1fs",
            series.get("Name") or series.get("Id") or "",
            tmdb_id,
            timeout or 0,
        )
    except Exception as e:
        if require_complete:
            raise inventory.VerificationError("season_summary_failed", "TMDB 季信息读取失败") from e
        logger.info(
            "[Gaps] 读取 TMDB 季信息失败: %s tmdb=%s: %s",
            series.get("Name") or series.get("Id") or "",
            tmdb_id,
            e,
        )
    if season_cache is not None:
        season_cache[cache_key] = season_map
    return season_map


async def _fetch_tmdb_episode_counts(tmdb_id: int | str, timeout: float = 3.0) -> dict[int, int]:
    tmdb_num = _safe_int(tmdb_id, 0)
    if tmdb_num <= 0:
        return {}
    mp = MoviePilotClient()
    try:
        if not mp.is_configured:
            return {}
        seasons = await asyncio.wait_for(mp.get_tmdb_seasons(tmdb_num), timeout=timeout)
    except Exception as e:
        logger.info("[Gaps] 读取 TMDB 集数上限失败: tmdb=%s %s", tmdb_num, e)
        return {}
    finally:
        await mp.close()

    counts: dict[int, int] = {}
    for season in seasons:
        season_num = _safe_int(season.get("season_number") or season.get("season"), 0)
        episode_count = _tmdb_episode_count(season)
        if season_num > 0 and episode_count > 0 and _tmdb_season_started(season):
            counts[season_num] = episode_count
    return counts


def _limit_gap_targets_by_episode_counts(targets: list[dict], episode_counts: dict[int, int]) -> tuple[list[dict], list[dict]]:
    if not targets or not episode_counts:
        return targets, []

    limited: list[dict] = []
    removed: list[dict] = []
    for target in targets:
        season = _safe_int(target.get("season"), -1)
        episodes = sorted({_safe_int(ep, 0) for ep in target.get("episodes") or [] if _safe_int(ep, 0) > 0})
        episode_count = episode_counts.get(season, 0)
        if season < 0 or episode_count <= 0 or not episodes:
            limited.append(target)
            continue

        kept = [ep for ep in episodes if ep <= episode_count]
        dropped = [ep for ep in episodes if ep > episode_count]
        if kept:
            next_target = dict(target)
            next_target["episodes"] = kept
            limited.append(next_target)
        if dropped:
            removed.append({"season": season, "episodes": dropped, "episode_count": episode_count})
    return limited, removed


def _tmdb_episode_limit_message(removed_targets: list[dict]) -> str:
    if not removed_targets:
        return ""
    parts = [
        f"S{_safe_int(target.get('season'), 0):02d} 最多 {_safe_int(target.get('episode_count'), 0)} 集"
        for target in removed_targets[:3]
    ]
    return "目标集数超出 TMDB 已知总集数：" + "，".join(parts)


async def _limit_gap_targets_by_tmdb(tmdb_id: int | str, targets: list[dict]) -> tuple[list[dict], str]:
    episode_counts = await _fetch_tmdb_episode_counts(tmdb_id)
    limited, removed = _limit_gap_targets_by_episode_counts(targets, episode_counts)
    return limited, _tmdb_episode_limit_message(removed)


def _missing_season_numbers(
    season_numbers: set[int],
    series: dict,
    lib: dict,
    expected_seasons: set[int] | None = None,
) -> list[int]:
    existing_nums = {num for num in season_numbers if num > 0}
    nums = sorted(existing_nums)
    missing: set[int] = set()

    expected_nums = sorted(num for num in (expected_seasons or set()) if num > 0)
    if expected_nums:
        return [num for num in expected_nums if num not in existing_nums]

    # TMDB 季信息偶尔会读取失败。只有在缺少权威季列表时，才根据本地
    # 季号推断前置/中间缺季；避免把“TMDB 只有 S01、本地误入 S05”
    # 这类季号异常误判为 S02-S04 整季缺失。
    max_inferred_leading_missing = 8
    if not expected_nums and nums and 1 < nums[0] <= max_inferred_leading_missing + 1:
        missing.update(range(1, nums[0]))

    if len(nums) >= 2:
        inferred = [num for num in range(nums[0], nums[-1] + 1) if num not in existing_nums]
        if len(inferred) > 8:
            logger.info(
                "[Gaps] 跳过大跨度缺季推断: %s %s -> %s",
                series.get("Name") or series.get("Id") or "",
                nums,
                inferred,
            )
        else:
            missing.update(inferred)

    return sorted(missing)


def _gap_library_label(lib: dict) -> str:
    return lib.get("Name") or str(lib.get("ItemId") or "") or "剧集库"


def _gap_path_category_label(series: dict) -> str:
    """Return the concrete category below the 剧集/电视剧 media root."""
    path = str((series or {}).get("Path") or "").replace("\\", "/").strip()
    if not path:
        return ""
    parts = [part.strip() for part in path.split("/") if part.strip()]
    category = ""
    for index, part in enumerate(parts[:-1]):
        if part.casefold() in {"剧集", "电视剧"}:
            # Only treat the next directory as a category when the show
            # directory still follows it. A path ending at "剧集/<show>" must
            # fall back to the Emby library name instead of showing the show
            # name itself as its category.
            if index + 2 < len(parts):
                category = parts[index + 1]
            break
    if not category or category.casefold() in {
        "剧集", "电视剧", "series", "shows", "tv", "tvshows",
    }:
        return ""
    if category.endswith("剧集") and len(category) > 2:
        return category[:-1]
    return category


def _gap_series_display_library(lib: dict, series: dict) -> str:
    """Prefer the concrete Emby path category over a broad library name."""
    return _gap_path_category_label(series or {}) or _gap_library_label(lib or {})


async def _gap_category_map(emby: EmbyClient) -> dict[str, str]:
    """Map Series IDs to the concrete category directory in their media paths."""
    items = await _fetch_all_items(
        emby,
        "",
        "Series",
        "Path",
        limit=500,
    )
    return {
        str(item.get("Id") or ""): category
        for item in items
        if str(item.get("Id") or "")
        and (category := _gap_path_category_label(item))
    }


async def _reclassify_gap_results_by_path(
    results: list[dict],
    emby: EmbyClient | None = None,
) -> tuple[list[dict], int]:
    """Migrate cached library labels to concrete Emby path categories."""
    rows = [dict(item) for item in (results or []) if isinstance(item, dict)]
    if not rows:
        return rows, 0

    owns_client = emby is None
    client = emby or EmbyClient()
    try:
        category_by_id = await _gap_category_map(client)
    except Exception as error:
        logger.warning(
            "[Gaps] 媒体库分类回填失败，保留当前标签: %s",
            type(error).__name__,
        )
        return rows, 0
    finally:
        if owns_client:
            await client.close()

    changed = 0
    for row in rows:
        series_ids = [
            str(row.get("series_id") or ""),
            *(str(value or "") for value in (row.get("merged_series_ids") or [])),
        ]
        category = next(
            (category_by_id[series_id] for series_id in series_ids if series_id in category_by_id),
            "",
        )
        if category and row.get("library_name") != category:
            row["library_name"] = category
            changed += 1
    return rows, changed


def _gap_summary_from_results(results: list[dict], base: dict | None = None) -> dict:
    """根据当前缓存结果重算缺集统计，保留全库扫描相关计数。"""
    base = dict(base or {})
    library_ids = {str(item.get("library_id") or "") for item in results if item.get("library_id")}
    library_names = {str(item.get("library_name") or "") for item in results if item.get("library_name")}
    fallback_library_count = len(library_ids or library_names)
    return {
        **base,
        "series_count": len(results),
        "gap_count": sum(_safe_int(item.get("gap_count"), 0) for item in results),
        "unverified_count": sum(bool(item.get("inventory_uncertain")) for item in results),
        "library_count": _safe_int(base.get("library_count"), fallback_library_count),
        "processed": _safe_int(base.get("processed"), len(results)),
    }


def _gap_series_library_key(item: dict) -> str:
    return str(item.get("library_id") or item.get("library_name") or "").strip().lower()


def _normalise_gap_series_name(name: Any) -> str:
    text = str(name or "").strip().casefold()
    text = re.sub(r"[\s\u3000]+", " ", text)
    return text


def _gap_series_name_year_key(item: dict) -> str:
    name = _normalise_gap_series_name(item.get("series_name"))
    if not name:
        return ""
    year = str(item.get("year") or "").strip()
    media_kind = "movie" if _is_movie_collection_gap_item(item) else "tv"
    return f"kind:{media_kind}|lib:{_gap_series_library_key(item)}|name:{name}|year:{year}"


def _gap_series_dedupe_keys(item: dict) -> list[str]:
    library = _gap_series_library_key(item)
    kind = "movie" if _is_movie_collection_gap_item(item) else "tv"
    numbering = str(item.get("inventory_numbering") or item.get("episode_group_id") or "aired")
    if kind == "movie":
        identity = str(item.get("collection_id") or item.get("collection_tmdb_id") or item.get("series_id") or "")
        return [f"movie:collection:{identity}"]
    tmdb = str(item.get("tmdb_id") or "").strip()
    if tmdb and tmdb != "0":
        return [f"tv|lib:{library}|numbering:{numbering}|tmdb:{tmdb}"]
    imdb = str(item.get("imdb_id") or "").strip()
    if imdb:
        return [f"tv|lib:{library}|numbering:{numbering}|imdb:{imdb}"]
    return [f"tv|lib:{library}|series:{item.get('series_id') or ''}"]


def _gap_series_rank(item: dict) -> tuple[int, int, int, int]:
    provider_score = int(bool(str(item.get("tmdb_id") or "").strip())) + int(bool(str(item.get("imdb_id") or "").strip()))
    return (
        _safe_int(item.get("gap_count"), 0),
        provider_score,
        -_safe_int(item.get("year"), 9999),
        -_safe_int(item.get("series_id"), 0),
    )


def _retarget_gap_id(series_id: str, gap: dict) -> dict:
    item = dict(gap)
    if str(item.get("missing_kind") or "").strip().lower() == "movie":
        return item
    season = _safe_int(item.get("season"), 0)
    episode = _safe_int(item.get("episode"), 0)
    if bool(item.get("season_missing")) or episode <= 0:
        item["id"] = _season_target_id(series_id, season)
    else:
        item["id"] = _episode_target_id(series_id, season, episode)
    return item


def _is_non_tmdb_season_anomaly_gap(gap: dict) -> bool:
    """本地错误高季号造成的中间季推断，不应作为真实缺季参与统计。"""
    if not isinstance(gap, dict):
        return False
    if str(gap.get("anomaly_type") or "") != "season_number_mismatch":
        return False
    if str(gap.get("source") or "") != "season_inferred":
        return False
    season = _safe_int(gap.get("season"), -1)
    tmdb_seasons = {_safe_int(value, -1) for value in (gap.get("tmdb_seasons") or [])}
    return season > 0 and bool(tmdb_seasons) and season not in tmdb_seasons


def _normalise_gap_series_item(item: dict) -> dict:
    normalised = dict(item)
    normalised.setdefault("media_kind", "tv")
    gaps = [
        gap
        for gap in (normalised.get("gaps") or [])
        if isinstance(gap, dict)
        and not _is_non_tmdb_season_anomaly_gap(gap)
    ]
    normalised["gaps"] = gaps
    normalised["gap_count"] = len(gaps)
    return normalised


def _has_visible_gap_card(item: dict) -> bool:
    return bool(item.get("gaps") or item.get("pipeline_pending"))


def _dedupe_gap_series_results(results: list[dict]) -> list[dict]:
    """合并同一媒体库内的重复 Emby Series，避免同名同年刮成多个 TMDB 后重复显示。"""
    grouped: dict[str, dict] = {}
    key_owner: dict[str, str] = {}
    group_keys: dict[str, set[str]] = {}
    for item in results or []:
        if not isinstance(item, dict):
            continue
        item = _normalise_gap_series_item(item)
        if not _has_visible_gap_card(item):
            continue
        keys = _gap_series_dedupe_keys(item)
        owners = [key_owner[key] for key in keys if key in key_owner and key_owner[key] in grouped]
        owner_key = owners[0] if owners else keys[0]
        if not owners:
            grouped[owner_key] = dict(item)
            group_keys[owner_key] = set(keys)
            for key in keys:
                key_owner[key] = owner_key
            continue

        for duplicate_owner in owners[1:]:
            if duplicate_owner == owner_key or duplicate_owner not in grouped:
                continue
            item = _merge_gap_series_item(grouped[owner_key], grouped[duplicate_owner])
            grouped[owner_key] = item
            for key in group_keys.get(duplicate_owner, set()):
                key_owner[key] = owner_key
                group_keys.setdefault(owner_key, set()).add(key)
            grouped.pop(duplicate_owner, None)
            group_keys.pop(duplicate_owner, None)

        existing = grouped[owner_key]
        keeper = _merge_gap_series_item(existing, item)
        grouped[owner_key] = keeper
        for key in set(keys) | set(_gap_series_dedupe_keys(keeper)):
            key_owner[key] = owner_key
            group_keys.setdefault(owner_key, set()).add(key)

    visible = []
    for item in grouped.values():
        item = inventory.reconcile_positive_coverage(item)
        if _has_visible_gap_card(item):
            visible.append(item)
    return visible


def _filter_gap_results_by_ignored(results: list[dict], ignored: set[str]) -> list[dict]:
    """在缓存/扫描结果上重新应用忽略规则，处理扫描期间新增忽略项的竞态。"""
    ignored_ids = {str(value or "").strip() for value in ignored if str(value or "").strip()}
    if not ignored_ids:
        return _dedupe_gap_series_results(results)

    visible: list[dict] = []
    for raw_item in _dedupe_gap_series_results(results):
        item = dict(raw_item)
        series_ids = {
            str(value or "").strip()
            for value in [item.get("series_id"), *(item.get("merged_series_ids") or [])]
            if str(value or "").strip()
        }
        if series_ids.intersection(ignored_ids):
            continue

        def filter_ignored_gaps(values: list[dict]) -> list[dict]:
            kept: list[dict] = []
            for gap in values:
                if not isinstance(gap, dict):
                    continue
                season = _safe_int(gap.get("season"), 0)
                episode = _safe_int(gap.get("episode"), 0)
                season_missing = bool(gap.get("season_missing")) or episode <= 0
                target_ids = {str(gap.get("id") or "").strip()}
                for series_id in series_ids:
                    # A season ignore applies to every gap in that season, including
                    # cards that contain episode-level gaps instead of one season row.
                    target_ids.add(_season_target_id(series_id, season))
                    if not season_missing:
                        target_ids.add(_episode_target_id(series_id, season, episode))
                if target_ids.intersection(ignored_ids):
                    continue
                kept.append(dict(gap))
            return kept

        if _is_movie_collection_gap_item(item):
            gaps = filter_ignored_gaps(list(item.get("gaps") or []))
            pending = filter_ignored_gaps(list(item.get("pipeline_pending") or []))
            if not gaps and not pending:
                continue
            item["gaps"] = gaps
            item["gap_count"] = len(gaps)
            item["pipeline_pending"] = pending
            item["pipeline_pending_count"] = len(pending)
            item["missing_movies"] = [dict(gap) for gap in gaps]
            visible.append(item)
            continue

        gaps = filter_ignored_gaps(list(item.get("gaps") or []))
        pending = filter_ignored_gaps(list(item.get("pipeline_pending") or []))
        if not gaps and not pending:
            continue
        item["gaps"] = gaps
        item["gap_count"] = len(gaps)
        item["pipeline_pending"] = pending
        item["pipeline_pending_count"] = len(pending)
        visible.append(item)
    return visible


async def _apply_current_gap_ignores() -> None:
    """忽略写入后立即清理内存结果，避免轮询把刚隐藏的卡片恢复出来。"""
    ignored = await get_gap_ignore_targets()
    results = _filter_gap_results_by_ignored(_scan_status.get("results") or [], ignored)
    _scan_status["results"] = results
    _scan_status["summary"] = _gap_summary_from_results(results, _scan_status.get("summary") or {})


def _merge_gap_series_item(existing: dict, item: dict) -> dict:
    if _gap_series_rank(item) > _gap_series_rank(existing):
        keeper = dict(item)
        duplicate = existing
    else:
        keeper = dict(existing)
        duplicate = item

    for field in ("tmdb_id", "imdb_id", "year", "overview", "poster", "library_id", "library_name"):
        if not keeper.get(field) and duplicate.get(field):
            keeper[field] = duplicate.get(field)

    merged_ids = []
    for value in [
        keeper.get("series_id"),
        duplicate.get("series_id"),
        *(keeper.get("merged_series_ids") or []),
        *(duplicate.get("merged_series_ids") or []),
    ]:
        text = str(value or "").strip()
        if text and text not in merged_ids:
            merged_ids.append(text)

    keeper_id = str(keeper.get("series_id") or "")
    gap_map: dict[tuple[str, int, int, bool], dict] = {}
    for source in [keeper, duplicate]:
        for gap in source.get("gaps") or []:
            if not isinstance(gap, dict):
                continue
            season = _safe_int(gap.get("season"), 0)
            episode = _safe_int(gap.get("episode"), 0)
            season_missing = bool(gap.get("season_missing")) or episode <= 0
            missing_kind = str(gap.get("missing_kind") or "episode").strip().lower()
            if missing_kind == "movie":
                gap_key = (
                    missing_kind,
                    _safe_int(gap.get("movie_tmdb_id") or gap.get("tmdb_id"), 0),
                    0,
                    False,
                )
            else:
                gap_key = (missing_kind, season, 0 if season_missing else episode, season_missing)
            current = gap_map.get(gap_key)
            candidate = _retarget_gap_id(keeper_id, gap)
            if not current or (str(candidate.get("source") or "") == "tmdb" and str(current.get("source") or "") != "tmdb"):
                gap_map[gap_key] = candidate

    keeper["merged_series_ids"] = merged_ids
    keeper["gaps"] = sorted(gap_map.values(), key=lambda x: (_safe_int(x.get("season"), 0), _safe_int(x.get("episode"), 0)))
    keeper["gap_count"] = len(keeper["gaps"])
    pending_map: dict[tuple[str, int, int, bool], dict] = {}
    for source in [keeper, duplicate]:
        for gap in source.get("pipeline_pending") or []:
            if not isinstance(gap, dict):
                continue
            season = _safe_int(gap.get("season"), 0)
            episode = _safe_int(gap.get("episode"), 0)
            season_missing = bool(gap.get("season_missing")) or episode <= 0
            missing_kind = str(gap.get("missing_kind") or "episode").strip().lower()
            gap_key = (missing_kind, season, 0 if season_missing else episode, season_missing)
            pending_map[gap_key] = _retarget_gap_id(keeper_id, gap)
    keeper["pipeline_pending"] = sorted(
        pending_map.values(),
        key=lambda x: (_safe_int(x.get("season"), 0), _safe_int(x.get("episode"), 0)),
    )
    keeper["pipeline_pending_count"] = len(keeper["pipeline_pending"])
    pipeline_summary: dict[str, int] = {}
    for gap in [*keeper["gaps"], *keeper["pipeline_pending"]]:
        state = str(gap.get("pipeline_state") or "").strip()
        if state:
            pipeline_summary[state] = pipeline_summary.get(state, 0) + 1
    keeper["pipeline_summary"] = pipeline_summary
    if existing.get("inventory_uncertain") or item.get("inventory_uncertain"):
        keeper["inventory_uncertain"] = True
        keeper["verification_message"] = (existing.get("verification_message") or item.get("verification_message")
                                           or "部分库存尚未核实")
    keeper = inventory.merge_positive_coverage(keeper, duplicate)
    if _is_movie_collection_gap_item(keeper):
        keeper["missing_movies"] = [dict(gap) for gap in keeper["gaps"]]
    return keeper


def _is_missing_emby_episode(item: dict) -> bool:
    location = str(item.get("LocationType") or "").lower()
    return bool(
        any(item.get(key) is True or str(item.get(key)).lower() == "true"
            for key in ("IsMissing", "MissingEpisode", "IsVirtualItem"))
        or location == "virtual"
    )


def _clean_episode_title(name: str, season: int, episode: int) -> str:
    text = (name or "").strip()
    if text:
        return text
    return f"S{season:02d}E{episode:02d}"


def _episode_filename(path: Any) -> str:
    text = str(path or "").strip().rstrip("/\\")
    if not text:
        return ""
    if "\\" in text and ("/" not in text or re.match(r"^[a-zA-Z]:\\", text)):
        return PureWindowsPath(text).name
    return PurePosixPath(text.replace("\\", "/")).name


def _episode_media_sources(item: dict) -> list[dict]:
    sources: list[dict] = []
    for source in item.get("MediaSources") or []:
        if not isinstance(source, dict):
            continue
        source_path = str(source.get("Path") or "").strip()
        source_filename = _episode_filename(source_path)
        if not source_path and not source_filename:
            continue
        sources.append(
            {
                "id": source.get("Id") or "",
                "name": source.get("Name") or "",
                "path": source_path,
                "filename": source_filename,
                "container": source.get("Container") or "",
                "size": _safe_int(source.get("Size"), 0),
            }
        )
    return sources


def _episode_file_row(item: dict, cached_gap: dict | None = None) -> dict:
    season = _safe_int(item.get("ParentIndexNumber") if item else (cached_gap or {}).get("season"), 0)
    episode = _safe_int(item.get("IndexNumber") if item else (cached_gap or {}).get("episode"), 0)
    season_missing = bool((cached_gap or {}).get("season_missing")) or (
        not item
        and episode <= 0
        and str((cached_gap or {}).get("source") or "") == "season_inferred"
    )
    sources = _episode_media_sources(item or {})
    primary_path = str((item or {}).get("Path") or "").strip()
    if not primary_path and sources:
        primary_path = sources[0].get("path") or ""
    filename = _episode_filename(primary_path)
    if not filename and sources:
        filename = sources[0].get("filename") or ""
    missing = _is_missing_emby_episode(item or {})
    virtual = bool((item or {}).get("IsVirtualItem")) or str((item or {}).get("LocationType") or "").lower() == "virtual"
    source = "emby" if item else str((cached_gap or {}).get("source") or "cache")
    if cached_gap and not item:
        source = str(cached_gap.get("source") or "inferred")
        missing = True
    return {
        "id": (item or {}).get("Id") or (cached_gap or {}).get("id") or "",
        "season": season,
        "episode": episode,
        "label": f"S{season:02d}" if season_missing else f"S{season:02d}E{episode:02d}",
        "title": _clean_episode_title(
            (item or {}).get("Name") or (cached_gap or {}).get("title") or ("整季缺失" if season_missing else ""),
            season,
            episode,
        ),
        "date": (item or {}).get("PremiereDate") or (item or {}).get("DateCreated") or (cached_gap or {}).get("date") or "",
        "missing": missing,
        "virtual": virtual,
        "source": source,
        "season_missing": season_missing,
        "location_type": (item or {}).get("LocationType") or "",
        "path": primary_path,
        "filename": filename,
        "media_sources": sources,
    }


async def _fetch_all_items(emby: EmbyClient, parent_id: str, include_types: str,
                           fields: str, limit: int = 300,
                           provider_ids: list[int] | None = None) -> list[dict]:
    """Require a complete stable page sequence; never equate an error to absence."""
    if limit <= 0:
        raise ValueError("limit must be positive")
    items, seen = [], set()
    start, expected_total = 0, None
    while expected_total is None or start < expected_total:
        extra = {"provider_ids": provider_ids} if provider_ids is not None else {}
        page = await _get_items_page(emby, parent_id, include_types, fields, start, limit, **extra)
        if (not isinstance(page, dict) or not isinstance(page.get("Items"), list)
                or not isinstance(page.get("TotalRecordCount"), int)
                or isinstance(page.get("TotalRecordCount"), bool)
                or page["TotalRecordCount"] < 0):
            raise RuntimeError("Emby inventory response is malformed; previous gaps retained")
        total, batch = page["TotalRecordCount"], page["Items"]
        if expected_total is not None and total != expected_total:
            raise RuntimeError("Emby inventory changed during pagination; retry required")
        expected_total = total
        if not batch:
            if start < total:
                raise RuntimeError("Emby inventory is incomplete: empty intermediate page")
            break
        for item in batch:
            item_id = str(item.get("Id") or "") if isinstance(item, dict) else ""
            if not item_id or item_id in seen:
                raise RuntimeError("Emby inventory contains missing/repeated IDs; retry required")
            seen.add(item_id)
        items.extend(batch)
        start += len(batch)
        if start > total:
            raise RuntimeError("Emby inventory count mismatch; retry required")
    return items


async def _get_gap_libraries(emby: EmbyClient) -> list[dict]:
    """带重试地读取媒体库，避免把连接失败误判成空库。"""
    last_error = ""
    for attempt in range(4):
        result = await emby._get("/Library/VirtualFolders", {"api_key": emby.api_key})
        if isinstance(result, list) and result:
            return result
        last_error = "Emby 未返回任何媒体库"
        await asyncio.sleep(0.8 + attempt * 0.8)
    raise RuntimeError(f"{last_error}，已保留上次缺集结果")


async def _get_items_page(
    emby: EmbyClient,
    parent_id: str,
    include_types: str,
    fields: str,
    start_index: int,
    limit: int,
    provider_ids: list[int] | None = None,
) -> dict:
    """带重试地读取 Emby Items，避免把连接失败误当成空媒体库。"""
    params = {
        "Recursive": "true",
        "IncludeItemTypes": include_types,
        "Fields": fields,
        "StartIndex": start_index,
        "Limit": limit,
        "SortBy": "SortName",
        "SortOrder": "Ascending",
    }
    if parent_id:
        params["ParentId"] = parent_id
    if provider_ids is not None:
        ids = sorted({_safe_int(value, 0) for value in provider_ids} - {0})
        if not ids:
            raise ValueError("A targeted movie query requires provider IDs")
        params["AnyProviderIdEquals"] = ",".join(f"tmdb.{value}" for value in ids)

    last_error = ""
    for attempt in range(4):
        result = await emby._get("/emby/Items", params)
        if (isinstance(result, dict) and isinstance(result.get("Items"), list)
                and isinstance(result.get("TotalRecordCount"), int)
                and not isinstance(result.get("TotalRecordCount"), bool)
                and result["TotalRecordCount"] >= 0):
            return result
        last_error = f"Emby Items 返回空: type={include_types} parent={parent_id} start={start_index}"
        await asyncio.sleep(0.8 + attempt * 0.8)
    raise RuntimeError(last_error)


async def _estimate_series_total(emby: EmbyClient, library_id: str) -> int:
    page = await _get_items_page(
        emby,
        parent_id=library_id,
        include_types="Series",
        fields="ProviderIds",
        start_index=0,
        limit=1,
    )
    return _safe_int((page or {}).get("TotalRecordCount"), 0)


async def _estimate_gap_library_item_total(emby: EmbyClient, lib: dict) -> int:
    collection_type = str(lib.get("CollectionType") or "").lower()
    include_types = "Movie" if collection_type in {"movies", "movie"} else "Series"
    page = await _get_items_page(
        emby,
        parent_id=str(lib.get("ItemId") or ""),
        include_types=include_types,
        fields="ProviderIds",
        start_index=0,
        limit=1,
    )
    return _safe_int((page or {}).get("TotalRecordCount"), 0)


async def _series_library(emby: EmbyClient, series_id: str, fallback_id: str = "", fallback_name: str = "") -> dict:
    libraries = await emby.get_libraries()
    library_map = {str(lib.get("ItemId") or ""): lib for lib in libraries}
    if fallback_id and fallback_id in library_map:
        return library_map[fallback_id]
    for lib in libraries:
        if str(lib.get("CollectionType") or "").lower() not in {"tvshows", "tv"}:
            continue
        lib_id = str(lib.get("ItemId") or "")
        if not lib_id:
            continue
        data = await emby._get(
            "/emby/Items",
            {
                "ParentId": lib_id,
                "Recursive": "true",
                "IncludeItemTypes": "Series",
                "Ids": series_id,
                "Limit": 1,
            },
        )
        if isinstance(data, dict) and data.get("Items"):
            return lib
    return {"ItemId": fallback_id, "Name": fallback_name}


def _trailing_aired_tmdb_config() -> tuple[str, str]:
    """Read the vendor TMDb key/proxy without coupling the native settings model."""
    try:
        from app.core.config import cfg

        api_key = str(cfg.get("tmdb_api_key", "") or "").strip()
        proxy_url = str(cfg.get("proxy_url", "") or "").strip()
        return api_key, proxy_url
    except Exception as e:
        logger.info("[Gaps] 读取 TMDb 尾缺配置失败，跳过尾缺检测: %s", e)
        return "", ""


def _trailing_aired_tmdb_cache_put(
    cache_key: tuple[int, int],
    episodes: list[dict],
    *,
    ttl: timedelta,
) -> None:
    if len(_TRAILING_AIRED_TMDB_CACHE) >= _TRAILING_AIRED_TMDB_CACHE_MAX_ENTRIES:
        now = datetime.now()
        expired = [
            key
            for key, (expires_at, _) in _TRAILING_AIRED_TMDB_CACHE.items()
            if expires_at <= now
        ]
        for key in expired:
            _TRAILING_AIRED_TMDB_CACHE.pop(key, None)
        while len(_TRAILING_AIRED_TMDB_CACHE) >= _TRAILING_AIRED_TMDB_CACHE_MAX_ENTRIES:
            _TRAILING_AIRED_TMDB_CACHE.pop(next(iter(_TRAILING_AIRED_TMDB_CACHE)), None)
    _TRAILING_AIRED_TMDB_CACHE[cache_key] = (
        datetime.now() + ttl,
        [dict(item) for item in episodes],
    )


async def _fetch_trailing_aired_tmdb_episodes(tmdb_id: int | str, season_num: int) -> list[dict]:
    """Return aired episodes or raise a classified verification failure."""
    global _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL

    tmdb_num = _safe_int(tmdb_id, 0)
    season_num = _safe_int(season_num, 0)
    if tmdb_num <= 0 or season_num <= 0:
        return []

    cache_key = (tmdb_num, season_num)
    now = datetime.now()
    cached = _TRAILING_AIRED_TMDB_CACHE.get(cache_key)
    if cached and cached[0] > now:
        return [dict(item) for item in cached[1]]
    if _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL and _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL > now:
        raise inventory.VerificationError("tmdb_circuit_open", "TMDB 请求暂时暂停，等待恢复后核实")

    api_key, proxy_url = _trailing_aired_tmdb_config()
    if not api_key:
        raise inventory.VerificationError("tmdb_not_configured", "TMDB 未配置，尾集待核实")

    async with _TRAILING_AIRED_TMDB_SEMAPHORE:
        now = datetime.now()
        cached = _TRAILING_AIRED_TMDB_CACHE.get(cache_key)
        if cached and cached[0] > now:
            return [dict(item) for item in cached[1]]
        if _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL and _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL > now:
            raise inventory.VerificationError("tmdb_circuit_open", "TMDB 请求暂时暂停，等待恢复后核实")

        try:
            async with GatewayAsyncClient(
                proxy=proxy_url or None,
                timeout=4.0,
                follow_redirects=False,
            ) as client:
                response = await client.get(
                    f"https://api.themoviedb.org/3/tv/{tmdb_num}/season/{season_num}",
                    params={"api_key": api_key},
                )
                response.raise_for_status()
                payload = response.json()
            if not isinstance(payload, dict) or not isinstance(payload.get("episodes"), list):
                raise ValueError("TMDb season response is not an object")

            today = datetime.now().date()
            episodes: list[dict] = []
            for raw in payload.get("episodes") or []:
                if not isinstance(raw, dict):
                    continue
                episode_num = _safe_int(raw.get("episode_number"), 0)
                air_date = str(raw.get("air_date") or "").strip()
                if episode_num <= 0 or not air_date:
                    continue
                try:
                    if datetime.fromisoformat(air_date[:10]).date() > today:
                        continue
                except ValueError:
                    continue
                episodes.append(
                    {
                        "episode": episode_num,
                        "title": str(raw.get("name") or "").strip(),
                        "date": air_date,
                    }
                )
            episodes.sort(key=lambda item: _safe_int(item.get("episode"), 0))
            _trailing_aired_tmdb_cache_put(
                cache_key,
                episodes,
                ttl=_TRAILING_AIRED_TMDB_CACHE_TTL,
            )
            return [dict(item) for item in episodes]
        except httpx.HTTPStatusError as e:
            status_code = _safe_int(getattr(getattr(e, "response", None), "status_code", 0), 0)
            if status_code == 429 or status_code >= 500:
                _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL = datetime.now() + _TRAILING_AIRED_TMDB_CIRCUIT_COOLDOWN
            logger.info(
                "[Gaps] TMDb 尾缺季详情不可用: tmdb=%s season=%s status=%s",
                tmdb_num,
                season_num,
                status_code or "unknown",
            )
            failure = inventory.VerificationError(f"tmdb_http_{status_code}", f"TMDB 季详情返回 HTTP {status_code}")
        except (httpx.TimeoutException, httpx.NetworkError) as e:
            _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL = datetime.now() + _TRAILING_AIRED_TMDB_CIRCUIT_COOLDOWN
            code = "tmdb_timeout" if isinstance(e, httpx.TimeoutException) else "tmdb_network_error"
            logger.info("[Gaps] TMDb 尾缺季详情网络失败: tmdb=%s season=%s type=%s", tmdb_num, season_num, type(e).__name__)
            failure = inventory.VerificationError(code, "TMDB 季详情超时" if code == "tmdb_timeout" else "TMDB 季详情连接失败")
        except Exception as e:
            logger.info("[Gaps] TMDb 尾缺季详情解析失败: tmdb=%s season=%s type=%s", tmdb_num, season_num, type(e).__name__)
            failure = inventory.VerificationError("tmdb_response_invalid", "TMDB 季详情响应无效")

    raise failure


async def _season_alias_emby_coverage(
    emby: EmbyClient,
    lib: dict,
    series: dict,
    season_info: dict,
    season_cache: dict,
) -> tuple[int, str]:
    """查找同库中已独立入库的分季别名剧集，并返回其实际集数。

    TMDB 会把《二号交通站》这类续作挂在母剧的 S02，但入库刮削后通常
    成为独立剧集。只要该独立剧集的集数覆盖整季，就不能再把母剧
    S02 报成整季缺失。
    """
    title = _clean_season_search_name(season_info.get("name") or "")
    series_name = str(series.get("Name") or "")
    if not title or _normalise_title(title) == _normalise_title(series_name):
        return 0, ""
    lib_id = str(lib.get("ItemId") or lib.get("Id") or "")
    cache_key = f"alias-season:{lib_id}:{_normalise_title(title)}"
    if cache_key in season_cache:
        return season_cache[cache_key]
    result: tuple[int, str] = (0, "")
    params = {
        "SearchTerm": title,
        "Recursive": "true",
        "IncludeItemTypes": "Series",
        "Fields": "Path,ProviderIds,ProductionYear",
        "Limit": 20,
    }
    if lib_id:
        params["ParentId"] = lib_id
    data = await emby._get("/Items", params)
    for candidate in (data or {}).get("Items") or []:
        if _normalise_title(candidate.get("Name") or "") != _normalise_title(title):
            continue
        if str(candidate.get("Id") or "") == str(series.get("Id") or ""):
            continue
        count = _safe_int(candidate.get("RecursiveItemCount"), 0)
        if count <= 0:
            counts = await emby._get("/Items", {
                "ParentId": candidate.get("Id"),
                "Recursive": "true",
                "IncludeItemTypes": "Episode",
                "Limit": 1,
            })
            count = _safe_int((counts or {}).get("TotalRecordCount"), 0)
        if count > result[0]:
            result = (count, str(candidate.get("Name") or title))
    season_cache[cache_key] = result
    return result


async def _scan_one_series(
    emby: EmbyClient,
    series: dict,
    lib: dict,
    ignored: set[str],
    mp: MoviePilotClient | None = None,
    season_cache: dict[str, dict[int, dict]] | None = None,
    tmdb_timeout: float | None = None,
) -> dict | None:
    season_cache = season_cache if season_cache is not None else {}
    series_id = str(series.get("Id") or "")
    if not series_id or series_id in ignored:
        return None

    series = dict(series)
    provider_ids = series.get("ProviderIds") or {}
    if not _series_tmdb_id(series):
        resolved_tmdb = await _tmdb_tv_id_for_imdb(str(provider_ids.get("Imdb") or ""))
        if resolved_tmdb > 0:
            series["ProviderIds"] = {**provider_ids, "Tmdb": str(resolved_tmdb)}
    display_meta = await _gap_series_display_meta(series, season_cache)

    fields = (
        "ParentIndexNumber,IndexNumber,IndexNumberEnd,Name,Overview,PremiereDate,DateCreated,"
        "SeriesId,SeriesName,SeasonId,SeasonName,LocationType,IsMissing,"
        "IsVirtualItem,MissingEpisode,ProviderIds,Path,MediaSources"
    )
    season_data = await emby._get(f"/Shows/{series_id}/Seasons", {"Fields": "IndexNumber,Path,ProviderIds"})
    season_numbers = {
        _safe_int(item.get("IndexNumber"), -1)
        for item in ((season_data or {}).get("Items") or [])
        if _safe_int(item.get("IndexNumber"), -1) > 0
    }
    episodes = await _fetch_all_items(emby, series_id, "Episode", fields, limit=300)
    observation = {"present": inventory.present_episodes(episodes), "metadata_uncertain": False,
                   "numbering": inventory.numbering(series, season_cache.get(inventory.SETTINGS_KEY) or {})}
    season_cache[inventory.OBSERVATIONS_PREFIX + series_id] = observation
    if not isinstance(season_data, dict) or not isinstance(season_data.get("Items"), list):
        raise RuntimeError("Emby 季目录读取失败")
    from overlay.official_gap_adapter import scan_configured_group
    handled, official_result = await scan_configured_group(series, lib, ignored, episodes, season_cache)
    episodes, season_numbers, merged_ids = await inventory.merge_peer_inventory(
        emby, series, lib, episodes, season_numbers, season_cache, ignored,
        _fetch_all_items, fields)
    if len(merged_ids) > 1:
        handled, official_result = await scan_configured_group(series, lib, ignored, episodes, season_cache)
    observation.update(present=inventory.present_episodes(episodes), numbering=inventory.numbering(
        series, season_cache.get(inventory.SETTINGS_KEY) or {}))
    if handled:
        if official_result:
            official_result["merged_series_ids"] = merged_ids
            official_result["inventory_present"] = observation["present"]
            official_result["inventory_numbering"] = inventory.numbering(
                series, season_cache.get(inventory.SETTINGS_KEY) or {})
        return official_result
    positive_inventory = inventory.present_episodes(episodes)
    episodes = inventory.expanded_episodes(episodes)
    seasons: dict[int, dict[int, dict]] = defaultdict(dict)
    for ep in episodes:
        season_num = _safe_int(ep.get("ParentIndexNumber"), -1)
        episode_num = _safe_int(ep.get("IndexNumber"), -1)
        if season_num < 0 or episode_num <= 0:
            continue

        slot = seasons[season_num].setdefault(
            episode_num,
            {
                "present": False,
                "missing_item": None,
                "date": ep.get("PremiereDate") or ep.get("DateCreated") or "",
                "title": _clean_episode_title(ep.get("Name") or "", season_num, episode_num),
            },
        )
        if _is_missing_emby_episode(ep):
            slot["missing_item"] = ep
            if not slot.get("title"):
                slot["title"] = _clean_episode_title(ep.get("Name") or "", season_num, episode_num)
        elif inventory.real_media(ep):
            slot["present"] = True

    try:
        expected_season_map = await _fetch_expected_season_map(
            mp, series, season_cache, timeout=tmdb_timeout, require_complete=True)
    except Exception as error:
        expected_season_map = {}
        observation["metadata_uncertain"] = True
        inventory.record_issue(observation, "season_summary", error)
    expected_season_nums = set(expected_season_map)
    expected_episode_counts = {
        season_num: _tmdb_episode_count(season_info)
        for season_num, season_info in expected_season_map.items()
        if _tmdb_episode_count(season_info) > 0
    }
    existing_season_numbers = {num for num in season_numbers if num > 0} | {num for num in seasons if num > 0}

    gaps: list[dict] = []
    for season_num in _missing_season_numbers(existing_season_numbers, series, lib, expected_season_nums):
        target_id = _season_target_id(series_id, season_num)
        if target_id in ignored:
            continue
        season_info = expected_season_map.get(season_num) or {}
        season_title = str(season_info.get("name") or "").strip()
        expected_count = expected_episode_counts.get(season_num, 0)
        if expected_count > 0:
            alias_count, alias_name = await _season_alias_emby_coverage(
                emby, lib, series, season_info, season_cache,
            )
            if alias_count >= expected_count:
                logger.info(
                    "[Gaps] 分季别名已独立入库，跳过整季缺失: %s S%02d -> %s (%d/%d)",
                    series.get("Name") or series_id,
                    season_num,
                    alias_name,
                    alias_count,
                    expected_count,
                )
                continue
        gap = {
            "id": target_id,
            "season": season_num,
            "episode": 0,
            "title": season_title or "整季缺失",
            "date": _tmdb_season_air_date(season_info),
            "status": 0,
            "source": "tmdb" if season_info else "season_inferred",
            "season_missing": True,
            "season_title": season_title,
            "episode_count": _safe_int(season_info.get("episode_count"), 0),
        }
        if expected_season_nums and season_num not in expected_season_nums:
            gap.update(
                {
                    "anomaly": True,
                    "anomaly_type": "season_number_mismatch",
                    "anomaly_message": (
                        f"TMDB 未收录 S{season_num:02d}，但本地存在更高季号，"
                        "可能是 Emby 入库季号错误"
                    ),
                    "tmdb_seasons": sorted(expected_season_nums),
                    "emby_seasons": sorted(existing_season_numbers),
                }
            )
        gaps.append(gap)

    for season_num in sorted(seasons):
        episode_map = seasons[season_num]
        if not episode_map:
            continue

        known_missing: dict[int, dict] = {}
        present_nums: list[int] = []
        for episode_num, slot in episode_map.items():
            if slot.get("present"):
                present_nums.append(episode_num)
            elif slot.get("missing_item"):
                known_missing[episode_num] = slot

        for episode_num, slot in sorted(known_missing.items()):
            expected_count = expected_episode_counts.get(season_num, 0)
            if expected_count and episode_num > expected_count:
                logger.info(
                    "[Gaps] 跳过 TMDB 集数外的 Emby 缺失项: %s S%02dE%02d > %s",
                    series.get("Name") or series_id,
                    season_num,
                    episode_num,
                    expected_count,
                )
                continue
            target_id = _episode_target_id(series_id, season_num, episode_num)
            if target_id in ignored:
                continue
            missing = slot["missing_item"] or {}
            gaps.append(
                {
                    "id": target_id,
                    "season": season_num,
                    "episode": episode_num,
                    "title": _clean_episode_title(missing.get("Name") or slot.get("title", ""), season_num, episode_num),
                    "date": missing.get("PremiereDate") or missing.get("DateCreated") or slot.get("date", ""),
                    "status": 2,
                    "source": "emby",
                }
            )

        # S00 特别季编号常常不连续，只采信 Emby 明确标记的缺失项，
        # 避免把不存在的番外/OVA 编号推断成缺集。
        if season_num == 0:
            continue

        if not present_nums:
            continue

        sorted_present = sorted(set(present_nums))
        local_max_episode = sorted_present[-1]
        expected_count = expected_episode_counts.get(season_num, 0)
        # The summary count is only a request gate: it avoids querying direct
        # season detail for complete/unknown seasons. It never creates a gap;
        # each actual tail episode still needs its own aired TMDb record below.
        if expected_count > local_max_episode:
            try:
                trailing_episodes = await _fetch_trailing_aired_tmdb_episodes(
                    _series_tmdb_id(series), season_num)
            except Exception as error:
                trailing_episodes = []
                observation["metadata_uncertain"] = True
                inventory.record_issue(observation, "tmdb_season", error, season_num)
            existing_gap_episodes = {
                _safe_int(gap.get("episode"), 0)
                for gap in gaps
                if _safe_int(gap.get("season"), -1) == season_num
                and _safe_int(gap.get("episode"), 0) > 0
            }
            for trailing in trailing_episodes:
                episode_num = _safe_int(trailing.get("episode"), 0)
                if episode_num <= local_max_episode or episode_num in existing_gap_episodes:
                    continue
                target_id = _episode_target_id(series_id, season_num, episode_num)
                if target_id in ignored:
                    continue
                gaps.append(
                    {
                        "id": target_id,
                        "season": season_num,
                        "episode": episode_num,
                        "title": _clean_episode_title(
                            str(trailing.get("title") or ""),
                            season_num,
                            episode_num,
                        ),
                        "date": str(trailing.get("date") or ""),
                        "status": 0,
                        "source": "tmdb_trailing",
                    }
                )
                existing_gap_episodes.add(episode_num)

        if expected_count:
            sorted_present = [episode_num for episode_num in sorted_present if episode_num <= expected_count]
            if not sorted_present:
                continue
        missing_set = set(known_missing)
        inferred_nums: list[int] = []

        # 只补相邻已存在集之间的小洞。长篇动画和部分剧库常把 IndexNumber
        # 写成绝对集号，跨几十集的大断层更像编号体系切换，而不是缺集。
        max_inferred_hole = 12
        first_present = sorted_present[0]
        if 1 < first_present <= max_inferred_hole + 1:
            inferred_nums.extend(range(1, first_present))
        for prev_num, next_num in zip(sorted_present, sorted_present[1:]):
            hole = next_num - prev_num - 1
            if 0 < hole <= max_inferred_hole:
                inferred_nums.extend(range(prev_num + 1, next_num))
            elif hole > max_inferred_hole:
                logger.info(
                    "[Gaps] 跳过大跨度推断: %s S%02d E%02d-E%02d",
                    series.get("Name") or series_id,
                    season_num,
                    prev_num + 1,
                    next_num - 1,
                )

        for episode_num in sorted(set(inferred_nums)):
            if expected_count and episode_num > expected_count:
                continue
            if episode_num in missing_set:
                continue
            target_id = _episode_target_id(series_id, season_num, episode_num)
            if target_id in ignored:
                continue
            gaps.append(
                {
                    "id": target_id,
                    "season": season_num,
                    "episode": episode_num,
                    "title": f"S{season_num:02d}E{episode_num:02d}",
                    "date": "",
                    "status": 0,
                    "source": "inferred",
                }
            )

    if not gaps:
        return None

    provider_ids = series.get("ProviderIds") or {}
    tmdb_id = provider_ids.get("Tmdb") or provider_ids.get("TmdbId") or ""
    return {
        "series_id": series_id,
        "series_name": display_meta.get("name") or "未命名剧集",
        "tmdb_id": str(tmdb_id or ""),
        "imdb_id": provider_ids.get("Imdb") or "",
        "year": display_meta.get("year") or series.get("ProductionYear") or "",
        "overview": series.get("Overview") or "",
        "poster": f"/api/gaps/poster/{series_id}",
        "library_id": str(lib.get("ItemId") or ""),
        "library_name": _gap_series_display_library(lib, series),
        "gap_count": len(gaps),
        "merged_series_ids": merged_ids,
        "inventory_numbering": "aired",
        "inventory_present": positive_inventory,
        "gaps": sorted(gaps, key=lambda x: (x.get("season", 0), x.get("episode", 0))),
    }


async def _scan_series_current(emby, series, lib, ignored, *, mp, season_cache, previous=None):
    series_id = str(series.get("Id") or "")
    key = inventory.OBSERVATIONS_PREFIX + series_id
    season_cache.pop(key, None)
    try:
        refreshed = await _scan_one_series(
            emby, series, lib, ignored, mp=mp, season_cache=season_cache, tmdb_timeout=3.0)
    except Exception as error:
        logger.warning("[Gaps] 库存核对未完成: %s (%s)", series_id, type(error).__name__)
        observation = season_cache.setdefault(key, {})
        code = str(getattr(error, "code", "") or "")
        metadata_failure = code.startswith(("season_summary_", "tmdb_"))
        observation["metadata_uncertain" if metadata_failure else "inventory_uncertain"] = True
        observation["numbering"] = inventory.numbering(series, season_cache.get(inventory.SETTINGS_KEY) or {})
        inventory.record_issue(
            observation,
            "season_summary" if code.startswith("season_summary_") else
            "tmdb_season" if metadata_failure else "emby_inventory",
            error,
        )
        refreshed = None
    observation = season_cache.setdefault(key, {})
    observation.update(series_id=series_id, series_name=series.get("Name") or series_id,
                       tmdb_id=str(_series_tmdb_id(series) or ""),
                       library_id=str(lib.get("ItemId") or ""),
                       library_name=_gap_series_display_library(lib, series),
                       checked_at=datetime.now().isoformat(timespec="seconds"))
    uncertain = observation.get("inventory_uncertain") or observation.get("metadata_uncertain")
    if not uncertain:
        return refreshed
    reason = ("库存读取未完成，旧缺口待核实" if observation.get("inventory_uncertain")
              else "已核对 Emby 库存，季集资料暂不可用；剩余缺口待核实")
    retained = None
    if previous:
        present = observation.get("present")
        if observation.get("numbering") != previous.get("inventory_numbering", "aired"):
            present = None
        retained = inventory.unverified(previous, reason, present)
        retained["series_id"] = series_id
        retained["gaps"] = [_retarget_gap_id(series_id, gap) for gap in retained.get("gaps", [])]
    if refreshed and retained and retained.get("gaps"):
        refreshed = _merge_gap_series_item(refreshed, retained)
    elif not refreshed and retained and retained.get("gaps"):
        refreshed = retained
    if refreshed:
        refreshed["inventory_uncertain"] = True
        refreshed["verification_message"] = reason
    return refreshed


async def _recheck_gap_series(emby, mp, item, ignored, library_map, season_cache):
    series_id = str(item.get("series_id") or "")
    key = inventory.OBSERVATIONS_PREFIX + series_id
    try:
        if series_id in ignored:
            season_cache[key] = {}
            return None
        series = await inventory.resolve_current_series(
            emby, item,
            fields="ProviderIds,Name,Overview,ImageTags,ProductionYear,PremiereDate,ChildCount,RecursiveItemCount,Path,ParentId",
        )
        if not series:
            season_cache[key] = {}
            return None
        library_id = str(item.get("library_id") or series.get("ParentId") or "")
        library = library_map.get(library_id) or await _series_library(
            emby, str(series.get("Id") or series_id), fallback_id=library_id,
            fallback_name=str(item.get("library_name") or ""))
        refreshed = await _scan_series_current(
            emby, series, library, ignored, mp=mp, season_cache=season_cache, previous=item)
        current_key = inventory.OBSERVATIONS_PREFIX + str(series.get("Id") or series_id)
        if current_key != key:
            season_cache[key] = {}
        old_ids = {str(gap.get("id") or "") for gap in (item.get("gaps") or [])}
        new_ids = {str(gap.get("id") or "") for gap in ((refreshed or {}).get("gaps") or [])}
        if old_ids != new_ids:
            logger.info("[Gaps] 复核更新缺集: %s(%s) %s -> %s",
                        item.get("series_name") or series_id, series_id, len(old_ids), len(new_ids))
        return refreshed
    except Exception as error:
        logger.warning("[Gaps] 复核缺集失败: %s type=%s", series_id, type(error).__name__)
        observation = {field: item.get(field) for field in
                       ("series_id", "series_name", "tmdb_id", "library_id", "library_name")}
        observation.update(inventory_uncertain=True, checked_at=datetime.now().isoformat(timespec="seconds"))
        inventory.record_issue(observation, "emby_inventory", error)
        season_cache[key] = observation
        return inventory.unverified(item, "库存读取失败，旧缺口待核实") if item.get("gaps") else None


async def _retry_unverified_gap_series(
    emby,
    mp,
    results,
    ignored,
    cache,
    libraries,
    *,
    budget_seconds=None,
    max_attempts=2,
    attempt_offset=0,
    progress_total=None,
    progress_processed=0,
):
    initial_count = len(inventory.pending_series(cache, ignored))
    if budget_seconds is None:
        budget_seconds = max(300.0, min(900.0, 180.0 + initial_count * 0.75))
    deadline = time.monotonic() + budget_seconds
    library_map = {str(lib.get("ItemId") or ""): lib for lib in libraries}
    current = list(results)
    attempted = set()
    for attempt in range(1, max(1, int(max_attempts or 1)) + 1):
        pending = inventory.pending_series(cache, ignored)
        if not pending or time.monotonic() >= deadline:
            break
        while _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL and _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL > datetime.now():
            wait_started = time.monotonic()
            remaining = min((_TRAILING_AIRED_TMDB_CIRCUIT_UNTIL - datetime.now()).total_seconds(),
                            deadline - time.monotonic())
            if remaining <= 0:
                break
            _scan_status["current_item"] = f"待核实补查 {len(pending)} 部，等待 TMDB 恢复 {int(remaining) + 1} 秒"
            await asyncio.sleep(min(1.0, remaining))
            deadline += time.monotonic() - wait_started
        batch_size = 6
        for start in range(0, len(pending), batch_size):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            batch = pending[start:start + batch_size]
            replacements = {}

            async def recheck(row):
                series_id = row["series_id"]
                previous = next((item for item in current if str(item.get("series_id")) == series_id), None)
                _scan_status["current_item"] = f"待核实补查 {start + 1}/{len(pending)}：{row.get('series_name') or series_id}"
                attempted.add(series_id)
                try:
                    refreshed = await _recheck_gap_series(
                        emby, mp, previous or row, ignored, library_map, cache)
                except asyncio.CancelledError:
                    observation = dict(row)
                    inventory.record_issue(observation, "retry", inventory.VerificationError(
                        "retry_incomplete", "补查未完成，保留待核实状态"))
                    cache[inventory.OBSERVATIONS_PREFIX + series_id] = observation
                    raise
                observation = cache.get(inventory.OBSERVATIONS_PREFIX + series_id)
                if observation is not None:
                    observation["retry_count"] = max(
                        _safe_int(observation.get("retry_count"), 0),
                        int(attempt_offset) + attempt,
                    )
                replacements[series_id] = refreshed

            try:
                await asyncio.wait_for(asyncio.gather(*(recheck(row) for row in batch)), timeout=remaining)
            except asyncio.TimeoutError:
                logger.info("[Gaps] 待核实补查达到时间上限，保留尚未完成的名单")
            current = [item for item in current if str(item.get("series_id")) not in replacements]
            current.extend(item for item in replacements.values() if item)
            total_now = max(_safe_int(progress_total, 0), initial_count, len(attempted))
            _scan_status["processed"] = min(
                total_now,
                max(0, _safe_int(progress_processed, 0)) + len(attempted),
            )
            _scan_status["total"] = total_now
            _scan_status["progress"] = min(
                99,
                int(_scan_status["processed"] / total_now * 100) if total_now else 0,
            )
            if _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL and _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL > datetime.now():
                break
    pending = inventory.pending_series(cache, ignored)
    logger.info("[Gaps] 待核实补查结束: 初始=%s 已尝试=%s 剩余=%s", initial_count, len(attempted), len(pending))
    return _dedupe_gap_series_results(current), {
        "initial_count": initial_count, "attempted_count": len(attempted), "remaining_count": len(pending)}


def _verification_cache_from_summary(summary: dict | None) -> dict:
    cache: dict[str, dict] = {}
    for row in (summary or {}).get("unverified_series") or []:
        if not isinstance(row, dict):
            continue
        series_id = str(row.get("series_id") or "").strip()
        if series_id:
            cache[inventory.OBSERVATIONS_PREFIX + series_id] = copy.deepcopy(row)
    return cache


def _verification_retry_due(summary: dict | None) -> bool:
    summary = summary or {}
    if not summary.get("unverified_series"):
        return False
    state = summary.get("verification_retry") or {}
    raw_next = str(state.get("next_retry_at") or "").strip()
    if not raw_next:
        return True
    try:
        return datetime.fromisoformat(raw_next) <= datetime.now()
    except ValueError:
        return True


async def _run_gap_auto_fill_after_scan(results: list[dict], summary: dict) -> None:
    if not await get_gap_auto_fill_enabled():
        return
    inventory_complete = not bool((summary or {}).get("partial"))
    synced = await sync_gap_auto_fill_jobs(
        _gap_auto_fill_job_inputs(results),
        prune_missing=inventory_complete,
    )
    logger.info("[Gaps] 已同步 %s 个季/集缺口到自动补季/集", synced)
    if await get_gap_auto_fill_enabled():
        if _start_gap_auto_fill_task(
            results,
            uncertain_absences=not inventory_complete,
        ):
            logger.info("[Gaps] 缺集核实完成，已检查自动补季/集任务")
    else:
        await disable_gap_auto_fill_jobs()


def _start_verification_retry_task(
    results: list[dict],
    summary: dict,
    libraries: list[dict] | None = None,
    *,
    allow_active_scan: bool = False,
) -> bool:
    global _verification_retry_task, _verification_retry_cancel
    pending = list((summary or {}).get("unverified_series") or [])
    if (not pending or _verification_retry_is_running()
            or _gap_auto_fill_is_running()
            or (_cache_repair_task is not None and not _cache_repair_task.done())
            or (_gap_scan_is_running() and not allow_active_scan)):
        return False
    _verification_retry_cancel = threading.Event()
    now_text = datetime.now().isoformat(timespec="seconds")
    active_summary = copy.deepcopy(summary or {})
    active_summary["verification_retry"] = {
        "active": True,
        "initial_count": len(pending),
        "round_count": 0,
        "max_rounds": _VERIFICATION_RETRY_MAX_ROUNDS,
        "attempted_count": 0,
        "remaining_count": len(pending),
        "started_at": now_text,
    }
    _scan_status.update({
        "is_scanning": True,
        "cancelled": False,
        "progress": 0,
        "total": len(pending),
        "processed": 0,
        "current_item": f"准备自动补查 {len(pending)} 部待核实剧集",
        "results": [dict(item) for item in results],
        "summary": active_summary,
        "error": "",
        "started_at": now_text,
        "finished_at": "",
    })
    _verification_retry_task = asyncio.create_task(
        _run_verification_retry_task(
            [dict(item) for item in results],
            copy.deepcopy(summary or {}),
            [dict(lib) for lib in (libraries or [])] or None,
        )
    )
    return True


async def _stop_verification_retry_task() -> bool:
    task = _verification_retry_task
    if task is None or task.done():
        return False
    _verification_retry_cancel.set()
    task.cancel()
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
    except (asyncio.CancelledError, asyncio.TimeoutError):
        pass
    if _scan_status.get("is_scanning"):
        _scan_status.update({
            "is_scanning": False,
            "current_item": "自动补查已停止",
            "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        })
    return True


@background_reads(lambda: _verification_retry_cancel)
async def _run_verification_retry_task(
    initial_results: list[dict],
    initial_summary: dict,
    libraries: list[dict] | None = None,
):
    global _verification_retry_task
    emby = None
    mp = None
    acquired = False
    current_results = [dict(item) for item in initial_results]
    summary = copy.deepcopy(initial_summary or {})
    cache = _verification_cache_from_summary(summary)
    initial_count = len(inventory.pending_series(cache))
    retry_count_base = max(
        [
            _safe_int(row.get("retry_count"), 0)
            for row in inventory.pending_series(cache)
        ]
        or [0]
    )
    attempted_total = 0
    round_count = 0
    try:
        await _refresh_lock.acquire()
        acquired = True
        emby = EmbyClient()
        mp = MoviePilotClient()
        if libraries is None:
            libraries = await _get_gap_libraries(emby)
        ignored = await get_gap_ignore_targets()
        while (round_count < _VERIFICATION_RETRY_MAX_ROUNDS
               and inventory.pending_series(cache, ignored)
               and not _verification_retry_cancel.is_set()):
            round_count += 1
            pending_before = inventory.pending_series(cache, ignored)
            _scan_status.update({
                "is_scanning": True,
                "current_item": f"自动补查第 {round_count}/{_VERIFICATION_RETRY_MAX_ROUNDS} 轮，剩余 {len(pending_before)} 部",
                "total": initial_count,
                "processed": max(0, initial_count - len(pending_before)),
                "progress": min(99, int(max(0, initial_count - len(pending_before)) / initial_count * 100) if initial_count else 0),
            })
            current_results, retry_summary = await _retry_unverified_gap_series(
                emby,
                mp,
                current_results,
                ignored,
                cache,
                libraries,
                budget_seconds=_VERIFICATION_RETRY_ROUND_BUDGET_SECONDS,
                max_attempts=1,
                attempt_offset=retry_count_base + round_count - 1,
                progress_total=initial_count,
                progress_processed=max(0, initial_count - len(pending_before)),
            )
            attempted_total += _safe_int(retry_summary.get("attempted_count"), 0)
            ignored = await get_gap_ignore_targets()
            pending = inventory.pending_series(cache, ignored)
            current_results = _filter_gap_results_by_ignored(current_results, ignored)
            current_results.sort(key=lambda item: (
                -_safe_int(item.get("gap_count"), 0),
                item.get("series_name", ""),
            ))
            summary = _gap_summary_from_results(current_results, summary)
            summary["partial"] = bool(
                summary.get("partial")
                or summary.get("pending_full_scan")
                or pending
                or any(item.get("inventory_uncertain") for item in current_results)
            )
            summary["unverified_series_count"] = len(pending)
            summary["unverified_series"] = pending
            summary["verification_retry"] = {
                "active": True,
                "initial_count": initial_count,
                "round_count": round_count,
                "max_rounds": _VERIFICATION_RETRY_MAX_ROUNDS,
                "attempted_count": attempted_total,
                "remaining_count": len(pending),
                "updated_at": datetime.now().isoformat(timespec="seconds"),
            }
            await save_gap_cache(current_results, summary)
            resolved = max(0, initial_count - len(pending))
            _scan_status.update({
                "summary": summary,
                "results": current_results,
                "processed": resolved,
                "total": initial_count,
                "progress": min(99, int(resolved / initial_count * 100) if initial_count else 0),
            })

        ignored = await get_gap_ignore_targets()
        pending = inventory.pending_series(cache, ignored)
        current_results = _filter_gap_results_by_ignored(current_results, ignored)
        current_results.sort(key=lambda item: (
            -_safe_int(item.get("gap_count"), 0),
            item.get("series_name", ""),
        ))
        summary = _gap_summary_from_results(current_results, summary)
        summary["partial"] = bool(
            summary.get("partial")
            or summary.get("pending_full_scan")
            or pending
            or any(item.get("inventory_uncertain") for item in current_results)
        )
        summary["unverified_series_count"] = len(pending)
        summary["unverified_series"] = pending
        summary["verification_retry"] = {
            "active": False,
            "initial_count": initial_count,
            "round_count": round_count,
            "max_rounds": _VERIFICATION_RETRY_MAX_ROUNDS,
            "attempted_count": attempted_total,
            "remaining_count": len(pending),
            "finished_at": datetime.now().isoformat(timespec="seconds"),
            **({
                "next_retry_at": (
                    datetime.now() + _VERIFICATION_RETRY_RESTART_DELAY
                ).isoformat(timespec="seconds")
            } if pending else {}),
        }
        await save_gap_cache(current_results, summary)
        resolved = max(0, initial_count - len(pending))
        _scan_status.update({
            "is_scanning": False,
            "summary": summary,
            "results": current_results,
            "processed": resolved,
            "total": initial_count,
            "progress": 100,
            "current_item": (
                "自动补查完成，待核实已清零"
                if not pending else
                f"自动补查本轮结束，仍有 {len(pending)} 部待核实"
            ),
            "error": "",
            "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        })
        logger.info(
            "[Gaps] 自动补查任务结束: 初始=%s 轮次=%s 已尝试=%s 剩余=%s",
            initial_count, round_count, attempted_total, len(pending),
        )
        try:
            await _run_gap_auto_fill_after_scan(current_results, summary)
        except Exception:
            logger.exception("[Gaps] 自动补查完成，但自动补季/集同步失败")
    except asyncio.CancelledError:
        summary["verification_retry"] = {
            "active": False,
            "initial_count": initial_count,
            "round_count": round_count,
            "attempted_count": attempted_total,
            "remaining_count": len(inventory.pending_series(cache)),
            "cancelled": True,
            "finished_at": datetime.now().isoformat(timespec="seconds"),
        }
        _scan_status.update({
            "is_scanning": False,
            "summary": summary,
            "current_item": "自动补查已停止",
            "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        })
        raise
    except Exception as error:
        logger.exception("[Gaps] 自动补查任务失败")
        pending = inventory.pending_series(cache)
        summary["verification_retry"] = {
            "active": False,
            "initial_count": initial_count,
            "round_count": round_count,
            "attempted_count": attempted_total,
            "remaining_count": len(pending),
            "error": "接口读取失败，将稍后自动重试",
            "next_retry_at": (
                datetime.now() + _VERIFICATION_RETRY_RESTART_DELAY
            ).isoformat(timespec="seconds"),
        }
        await save_gap_cache(current_results, summary)
        _scan_status.update({
            "is_scanning": False,
            "summary": summary,
            "results": current_results,
            "current_item": "自动补查暂不可用，稍后自动重试",
            "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        })
    finally:
        if emby is not None:
            await emby.close()
        if mp is not None:
            await mp.close()
        if acquired:
            _refresh_lock.release()
        _verification_retry_task = None


def _clear_legacy_checkpoint_markers(results: list[dict]) -> tuple[list[dict], list[str]]:
    cleaned: list[dict] = []
    repaired_ids: list[str] = []
    for item in results:
        if (item.get("inventory_uncertain")
                and item.get("verification_message") == _LEGACY_CHECKPOINT_REASON
                and not item.get("issues")):
            row = dict(item)
            row.pop("inventory_uncertain", None)
            row.pop("verification_message", None)
            cleaned.append(row)
            repaired_ids.append(str(item.get("series_id") or ""))
        else:
            cleaned.append(item)
    return cleaned, [value for value in repaired_ids if value]


def _start_interrupted_cache_repair(repaired_count: int) -> bool:
    global _cache_repair_task, _cache_repair_cancel
    if (repaired_count <= 0 or _gap_scan_is_running()
            or (_cache_repair_task is not None and not _cache_repair_task.done())):
        return False
    _cache_repair_cancel = threading.Event()
    _scan_status["cache_repair"] = {
        "active": True,
        "progress": 0,
        "total": repaired_count,
        "current_item": "核实上次中断扫描留下的现有缺口",
        "error": "",
    }
    _cache_repair_task = asyncio.create_task(_repair_interrupted_gap_cache())
    return True


@background_reads(lambda: _cache_repair_cancel)
async def _repair_interrupted_gap_cache():
    global _cache_repair_task
    acquired = False
    emby = None
    mp = None
    try:
        await _refresh_lock.acquire()
        acquired = True
        results, summary, created_at = await load_gap_cache()
        cleaned, repaired_ids = _clear_legacy_checkpoint_markers(results)
        if not repaired_ids:
            return
        emby = EmbyClient()
        mp = MoviePilotClient()
        ignored = await get_gap_ignore_targets()
        libraries = await _get_gap_libraries(emby)
        repair_state = dict(_scan_status.get("cache_repair") or {})
        repair_state.update(
            active=True,
            progress=0,
            total=len(repaired_ids),
            current_item="读取最新 Emby 库存并复核现有缺口",
            error="",
        )
        _scan_status["cache_repair"] = repair_state
        verification_cache: dict = {}
        refreshed = await _revalidate_gap_scan_results(
            emby,
            mp,
            cleaned,
            ignored,
            verification_cache,
            libraries=libraries,
        )
        refreshed, retry_summary = await _retry_unverified_gap_series(
            emby,
            mp,
            refreshed,
            ignored,
            verification_cache,
            libraries,
        )
        ignored = await get_gap_ignore_targets()
        pending_series = inventory.pending_series(verification_cache, ignored)
        refreshed = _filter_gap_results_by_ignored(refreshed, ignored)
        refreshed.sort(key=lambda item: (-_safe_int(item.get("gap_count"), 0), item.get("series_name", "")))
        pending_full_scan = bool(summary.get("partial") or summary.get("pending_full_scan"))
        repaired_summary = _gap_summary_from_results(refreshed, summary)
        repaired_summary["partial"] = bool(
            pending_full_scan or pending_series
            or any(item.get("inventory_uncertain") for item in refreshed)
        )
        repaired_summary["pending_full_scan"] = pending_full_scan
        repaired_summary["unverified_series_count"] = len(pending_series)
        repaired_summary["unverified_series"] = pending_series
        repaired_summary["verification_retry"] = retry_summary
        repaired_summary["cache_repair"] = {
            "repaired_count": len(repaired_ids),
            "attempted_count": retry_summary.get("attempted_count", 0),
            "remaining_count": len(pending_series),
            "completed_at": datetime.now().isoformat(timespec="seconds"),
        }
        await save_gap_cache(refreshed, repaired_summary)
        finished_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _scan_status.update(
            results=refreshed,
            summary=repaired_summary,
            progress=100,
            processed=len(refreshed),
            created_at=finished_at,
            current_item=(
                "现有缺口已按最新库存核对"
                if not pending_series
                else f"现有缺口已核对，{len(pending_series)} 部仍需补查"
            ),
            cache_repair={
                "active": False,
                "progress": 100,
                "total": len(repaired_ids),
                "current_item": "核实完成",
                "error": "",
            },
        )
        logger.info(
            "[Gaps] 中断扫描缓存复核完成: 初始=%s 剩余待核实=%s",
            len(repaired_ids),
            len(pending_series),
        )
    except asyncio.CancelledError:
        _scan_status["cache_repair"] = {
            **(dict(_scan_status.get("cache_repair") or {})),
            "active": False,
            "error": "核实已取消",
        }
        raise
    except Exception as e:
        logger.exception("[Gaps] 中断扫描缓存复核失败")
        _scan_status["cache_repair"] = {
            **(dict(_scan_status.get("cache_repair") or {})),
            "active": False,
            "error": str(e),
        }
    finally:
        if emby is not None:
            await emby.close()
        if mp is not None:
            await mp.close()
        if acquired:
            _refresh_lock.release()
        _cache_repair_task = None


async def _revalidate_gap_scan_results(
    emby: EmbyClient,
    mp: MoviePilotClient,
    results: list[dict],
    ignored: set[str],
    verification_cache: dict | None = None,
    libraries: list[dict] | None = None,
) -> list[dict]:
    """全库扫描结束前复核已命中的剧，避免长扫描期间已补全的旧缺口被写回缓存。"""
    candidates = _dedupe_gap_series_results(results)
    if not candidates:
        return []

    try:
        libraries = list(libraries) if libraries is not None else await _get_gap_libraries(emby)
    except Exception as e:
        logger.warning("[Gaps] 复核缺集时读取媒体库失败，保留扫描结果: %s", e)
        if verification_cache is not None:
            for item in candidates:
                if not _is_movie_collection_gap_item(item):
                    observation = {field: item.get(field) for field in
                                   ("series_id", "series_name", "tmdb_id", "library_id", "library_name")}
                    observation["inventory_uncertain"] = True
                    inventory.record_issue(observation, "emby_libraries", e)
                    verification_cache[inventory.OBSERVATIONS_PREFIX + str(item.get("series_id"))] = observation
        return [inventory.unverified(item, "媒体库读取失败，旧缺口待核实") for item in candidates]

    library_map = {str(lib.get("ItemId") or ""): lib for lib in libraries}
    cfg = await get_gap_config()
    excluded = {str(value) for value in cfg.get("excluded_libraries", [])}
    movie_libraries = [lib for lib in libraries
                       if str(lib.get("CollectionType") or "").lower() in {"movies", "movie"}
                       and str(lib.get("ItemId") or "") not in excluded]
    candidates, movie_healthy = await inventory.prune_present_movie_gaps(
        emby, candidates, movie_libraries, _fetch_all_items)
    if not movie_healthy:
        logger.warning("[Gaps] Final movie inventory incomplete; retaining unconfirmed gaps")
        for item in candidates:
            if _is_movie_collection_gap_item(item):
                item["inventory_uncertain"] = True
    season_cache = verification_cache if verification_cache is not None else {}
    semaphore = asyncio.Semaphore(6)

    async def recheck(item: dict) -> dict | None:
        if _is_movie_collection_gap_item(item):
            return item
        series_id = str(item.get("series_id") or "")
        if not series_id:
            return item
        async with semaphore:
            return await _recheck_gap_series(emby, mp, item, ignored, library_map, season_cache)

    refreshed_results = [item for item in await asyncio.gather(*(recheck(item) for item in candidates)) if item]
    return _dedupe_gap_series_results(refreshed_results)


@background_reads(lambda: _scan_cancel)
async def _scan_gaps_task(*, force_refresh: bool = False):
    global _scan_status, _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL
    _TRAILING_AIRED_TMDB_CACHE.clear()
    _TRAILING_AIRED_TMDB_CIRCUIT_UNTIL = None
    emby = EmbyClient()
    mp = MoviePilotClient()
    season_cache: dict[str, dict[int, dict]] = {}
    previous_results: list[dict] = []
    previous_summary: dict = {}
    previous_created_at = ""
    started_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    _scan_status.update(
        {
            "is_scanning": True,
            "cancelled": False,
            "progress": 0,
            "total": 0,
            "processed": 0,
            "current_item": "读取媒体库",
            "results": [],
            "summary": {},
            "error": "",
            "started_at": started_at,
            "finished_at": "",
            "skipped_libraries": [],
            "cache_repair": {},
        }
    )
    try:
        from overlay.gap_refresh_schedule import record_scan_attempt
        await record_scan_attempt()
        cached_results, cached_summary, cached_created_at = await load_gap_cache()
        ignored = await get_gap_ignore_targets()
        previous_results = _filter_gap_results_by_ignored(cached_results, ignored)
        previous_summary = _gap_summary_from_results(previous_results, cached_summary)
        previous_created_at = str(cached_created_at or "")
        previous_by_id = {}
        for old in previous_results:
            for value in [old.get("series_id"), *(old.get("merged_series_ids") or [])]:
                previous_by_id[str(value or "")] = old

        cfg = await get_gap_config()
        excluded = {str(x) for x in cfg.get("excluded_libraries", [])}

        _scan_status["current_item"] = "重建 CMS 缺失的 STRM"
        try:
            from overlay.gap_pipeline_consistency import (
                get_inventory as get_pipeline_inventory,
                repair_cms_strm_inventory,
            )

            pipeline_inventory = await get_pipeline_inventory(force=True)
            cms_repair = await repair_cms_strm_inventory(
                pipeline_inventory,
                emby=emby,
                max_files=20000,
            )
            _scan_status["cms_strm_repair"] = cms_repair
            if cms_repair.get("written"):
                await get_pipeline_inventory(force=True)
        except Exception as error:
            logger.info("[Gaps] CMS STRM 批量重建失败: %s", type(error).__name__)
            _scan_status["cms_strm_repair"] = {
                "available": False,
                "written": 0,
                "failed": 0,
                "error": type(error).__name__,
            }

        libraries = await _get_gap_libraries(emby)
        tv_libraries = [
            lib for lib in libraries
            if (lib.get("CollectionType") == "tvshows" or str(lib.get("CollectionType") or "").lower() == "tv")
            and str(lib.get("ItemId") or "") not in excluded
        ]
        movie_libraries = [
            lib for lib in libraries
            if str(lib.get("CollectionType") or "").lower() in {"movies", "movie"}
            and str(lib.get("ItemId") or "") not in excluded
        ]
        scan_libraries = [*tv_libraries, *movie_libraries]
        if not scan_libraries:
            raise RuntimeError("未发现可扫描的剧集库或电影库，已保留上次缺集结果")

        total = 0
        skipped_libraries: list[dict] = []
        scannable_libraries: list[tuple[dict, int]] = []
        scannable_movie_libraries: list[tuple[dict, int]] = []
        for lib in tv_libraries:
            lib_id = str(lib.get("ItemId") or "")
            lib_name = _gap_library_label(lib)
            try:
                series_total = await _estimate_series_total(emby, lib_id)
                scannable_libraries.append((lib, series_total))
                total += series_total
            except Exception as e:
                logger.warning("[Gaps] 跳过剧集库 %s(%s): %s", lib_name, lib_id, e)
                skipped_libraries.append({"id": lib_id, "name": lib_name, "error": str(e)})
                _scan_status["skipped_libraries"] = skipped_libraries
                _scan_status["current_item"] = f"跳过 {lib_name}: {e}"
        # Movie gaps come only from Emby BoxSet members. Keep the enabled
        # library roots for path scoping without paging every movie.
        scannable_movie_libraries = [(lib, 0) for lib in movie_libraries]
        if not scannable_libraries and not scannable_movie_libraries:
            raise RuntimeError("所有剧集库和电影库均无法读取，已保留上次缺集结果")
        _scan_status["total"] = total

        skipped_ids = {str(item["id"]) for item in skipped_libraries}
        results = [inventory.unverified(item, "媒体库读取失败，旧缺口待核实")
                   for item in previous_results if str(item.get("library_id")) in skipped_ids]
        processed = 0
        series_error_count = 0
        scanned_library_count = 0
        movie_scan_healthy = True
        previous_movie_results = [
            item for item in previous_results if _is_movie_collection_gap_item(item)
        ]

        def publish_scan_snapshot(current_item: str = ""):
            visible_results = sorted(
                _dedupe_gap_series_results(results),
                key=lambda item: (-_safe_int(item.get("gap_count"), 0), item.get("series_name", "")),
            )
            summary = _gap_scan_summary(
                visible_results,
                scan_libraries,
                scannable_libraries + scannable_movie_libraries,
                skipped_libraries,
                processed,
                total=total,
                partial=True,
            )
            _scan_status.update(
                {
                    "results": visible_results,
                    "summary": summary,
                    "processed": processed,
                    "progress": min(99, int(processed / total * 100) if total else 0),
                    "skipped_libraries": skipped_libraries,
                }
            )
            if current_item:
                _scan_status["current_item"] = current_item

        # Resolve the small BoxSet inventory before the long TV scan so
        # movie gaps become visible and durable within seconds.
        movie_library_items = [
            (lib, []) for lib, _estimated_total in scannable_movie_libraries
        ]
        publish_scan_snapshot("读取电影系列合集")
        try:
            movie_results, collection_healthy = await _scan_movie_collection_gaps(
                emby,
                movie_library_items,
                ignored,
                _fetch_all_items,
                force_refresh=force_refresh,
            )
            movie_scan_healthy = movie_scan_healthy and collection_healthy
            checkpoint_movie_results = (
                list(movie_results)
                if movie_scan_healthy
                else _dedupe_gap_series_results(
                    [*previous_movie_results, *movie_results]
                )
            )
            results.extend(checkpoint_movie_results)
            if movie_scan_healthy:
                scanned_library_count += len(scannable_movie_libraries)
            movie_safe_results = _filter_gap_results_by_ignored(
                [
                    *[
                        item for item in previous_results
                        if not _is_movie_collection_gap_item(item)
                    ],
                    *results,
                ],
                ignored,
            )
            movie_safe_summary = _gap_scan_summary(
                movie_safe_results,
                scan_libraries,
                scannable_libraries + scannable_movie_libraries,
                skipped_libraries,
                processed,
                total=total,
                partial=True,
            )
            await save_gap_cache(movie_safe_results, movie_safe_summary)
            previous_results = movie_safe_results
            previous_summary = movie_safe_summary
            previous_created_at = started_at
            publish_scan_snapshot(
                f"已发现 {len(checkpoint_movie_results)} 个电影系列缺片"
                + ("" if movie_scan_healthy else "（部分数据）")
            )
        except Exception as e:
            movie_scan_healthy = False
            results.extend(inventory.unverified(item, "电影库存读取失败，旧缺口待核实")
                           for item in previous_movie_results)
            logger.warning("[Gaps] 电影系列扫描失败，保留旧结果: %s", e)

        for lib, estimated_total in scannable_libraries:
            lib_id = str(lib.get("ItemId") or "")
            lib_name = _gap_library_label(lib)
            _scan_status["current_item"] = f"{lib_name} / 读取剧集"
            try:
                series_items = await _fetch_all_items(
                    emby,
                    lib_id,
                    "Series",
                    "ProviderIds,Overview,ImageTags,ProductionYear,PremiereDate,ChildCount,RecursiveItemCount,Path",
                    limit=200,
                )
            except Exception as e:
                logger.warning("[Gaps] 跳过剧集库 %s(%s): %s", lib_name, lib_id, e)
                skipped_libraries.append({"id": lib_id, "name": lib_name, "error": str(e)})
                results.extend(inventory.unverified(item, "媒体库读取失败，旧缺口待核实")
                               for item in previous_results if str(item.get("library_id")) == lib_id)
                processed += estimated_total
                publish_scan_snapshot(f"跳过 {lib_name}: {e}")
                await asyncio.sleep(0.4)
                continue
            scanned_library_count += 1
            season_cache[inventory.PEERS_PREFIX + lib_id] = series_items

            semaphore = asyncio.Semaphore(6)
            failed_count = 0

            async def run_one(series: dict) -> dict | None:
                async with semaphore:
                    return await _scan_series_current(
                        emby,
                        series,
                        lib,
                        ignored,
                        mp=mp,
                        season_cache=season_cache,
                        previous=previous_by_id.get(str(series.get("Id") or "")),
                    )

            for start in range(0, len(series_items), 6):
                batch = series_items[start:start + 6]
                if not batch:
                    continue
                first_name = batch[0].get("Name") or ""
                _scan_status["current_item"] = f"{lib_name} / {first_name}"
                batch_results = await asyncio.gather(*(run_one(series) for series in batch), return_exceptions=True)
                for scanned_series, item in zip(batch, batch_results):
                    processed += 1
                    observation = season_cache.get(inventory.OBSERVATIONS_PREFIX + str(scanned_series.get("Id"))) or {}
                    if observation.get("inventory_uncertain"):
                        failed_count += 1
                        series_error_count += 1
                    if isinstance(item, Exception):
                        from app.routers.gaps import TMDBNotFound
                        if not isinstance(item, TMDBNotFound):
                            failed_count += 1
                        series_error_count += 1
                        logger.warning("[Gaps] 扫描剧集异常: %s", item)
                        # Match upstream strict-error behavior: a transient TMDB
                        # failure must not erase an earlier gap card.
                        failed_id = str(scanned_series.get("Id") or "")
                        observation = season_cache.setdefault(inventory.OBSERVATIONS_PREFIX + failed_id, {})
                        observation.update(series_id=failed_id, series_name=scanned_series.get("Name") or failed_id,
                                           library_id=lib_id, library_name=lib_name, inventory_uncertain=True)
                        inventory.record_issue(observation, "scan", item)
                        results.extend(inventory.unverified(old, "库存读取失败，旧缺口待核实") for old in previous_results
                                       if str(old.get("series_id") or "") == failed_id
                                       or failed_id in {str(value) for value in (old.get("merged_series_ids") or [])})
                    elif item:
                        results.append(item)
                    publish_scan_snapshot(f"{lib_name} / 已发现 {len(results)} 部缺集剧集")
                if failed_count > max(5, int(total * 0.05)):
                    raise RuntimeError(f"Emby 请求失败过多，已停止扫描（失败 {failed_count} 项）")
                await asyncio.sleep(0.2)

        if scanned_library_count == 0:
            raise RuntimeError("所有剧集库和电影库均扫描失败，已保留上次缺集结果")

        _scan_status.update(
            {
                "current_item": f"复核已发现缺集 {len(results)} 部",
                "progress": 99,
            }
        )
        # 扫描可能持续较久，期间用户新增的忽略项必须在落盘前重新读取。
        ignored = await get_gap_ignore_targets()
        verification_cache = {}
        results = await _revalidate_gap_scan_results(emby, mp, results, ignored, verification_cache)
        observations = {key: value for key, value in season_cache.items()
                        if key.startswith(inventory.OBSERVATIONS_PREFIX)}
        observations.update({key: value for key, value in verification_cache.items()
                             if key.startswith(inventory.OBSERVATIONS_PREFIX)})
        verification_cache.update(observations)
        results, retry_summary = await _retry_unverified_gap_series(
            emby, mp, results, ignored, verification_cache, scan_libraries)
        ignored = await get_gap_ignore_targets()
        pending_series = inventory.pending_series(verification_cache, ignored)
        results = _filter_gap_results_by_ignored(results, ignored)
        results.sort(key=lambda x: (-_safe_int(x.get("gap_count"), 0), x.get("series_name", "")))
        pipeline_repair = {"available": 0, "queued": 0, "remaining": 0, "ok": True}
        cancel_event = globals().get("_scan_cancel")
        if not (cancel_event is not None and cancel_event.is_set()):
            try:
                from overlay.gap_pipeline_consistency import repair_stale_paths
                pipeline_repair = await repair_stale_paths(emby, results)
            except Exception as error:
                logger.info("[Gaps] 批量刷新 Emby 入库失败: %s", type(error).__name__)
        summary = _gap_scan_summary(
            results,
            scan_libraries,
            scannable_libraries + scannable_movie_libraries,
            skipped_libraries,
            processed,
            total=total,
            partial=bool(skipped_libraries or pending_series or not movie_scan_healthy
                         or any(item.get("inventory_uncertain") for item in results)),
        )
        summary["unverified_series_count"] = len(pending_series)
        summary["unverified_series"] = pending_series
        summary["verification_retry"] = retry_summary
        summary["pipeline_repair"] = pipeline_repair
        await save_gap_cache(results, summary, full_scan=True)
        finished_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        _scan_status.update(
            {
                "is_scanning": False,
                "progress": 100,
                "current_item": "扫描结束，部分条目待核实" if summary["partial"] else "扫描完成",
                "results": results,
                "summary": summary,
                "error": "",
                "finished_at": finished_at,
                "created_at": finished_at,
                "skipped_libraries": skipped_libraries,
            }
        )
        logger.info("[Gaps] 缺集扫描完成: %s 部剧集 / %s 个缺口", summary["series_count"], summary["gap_count"])
        retry_started = _start_verification_retry_task(
            results,
            summary,
            scan_libraries,
            allow_active_scan=True,
        )
        if not retry_started:
            await _run_gap_auto_fill_after_scan(results, summary)
    except asyncio.CancelledError:
        # The latest movie checkpoint plus the previous TV inventory is durable;
        # never publish an incomplete TV batch as a complete replacement.
        if previous_results or previous_created_at:
            await save_gap_cache(previous_results, previous_summary)
        _scan_status.update({
            "is_scanning": False, "progress": 100 if previous_created_at else 0,
            "current_item": "扫描已取消，已保留上次结果", "error": "",
            "results": previous_results, "summary": previous_summary,
            "created_at": previous_created_at, "cancelled": True,
            "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        })
    except Exception as e:
        logger.exception("[Gaps] 缺集扫描失败")
        restored = bool(previous_results)
        _scan_status.update(
            {
                "is_scanning": False,
                "progress": 100 if restored else 0,
                "error": str(e),
                "current_item": "扫描失败，已保留上次结果" if restored else "扫描失败",
                "results": previous_results,
                "summary": previous_summary,
                "created_at": previous_created_at,
                "finished_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        )
    finally:
        await emby.close()
        await mp.close()


async def _hydrate_cache_if_needed():
    # Do not replace an active scan's in-memory progress with its checkpoint.
    if _scan_status.get("is_scanning") or (_scan_task is not None and not _scan_task.done()):
        return
    async with _cache_hydrate_lock:
        revision = await load_gap_cache_revision()
        current = str((_scan_status.get("summary") or {}).get("cache_revision") or "")
        if revision and revision == current:
            return
        results, summary, created_at = await load_gap_cache()
        if created_at is None:
            return
        # An empty new snapshot is authoritative too; otherwise old cards stick.
        ignored = await get_gap_ignore_targets()
        results = _filter_gap_results_by_ignored(results, ignored)
        results, repaired_ids = _clear_legacy_checkpoint_markers(results)
        results, reclassified_count = await _reclassify_gap_results_by_path(results)
        summary = _gap_summary_from_results(results, summary)
        if repaired_ids:
            summary["partial"] = True
            summary["pending_full_scan"] = True
            summary["legacy_checkpoint_count"] = len(repaired_ids)
        if reclassified_count:
            summary["library_category_reclassified"] = reclassified_count
            await save_gap_cache(results, summary)
            revision = await load_gap_cache_revision()
        summary.setdefault("cache_revision", revision)
        _scan_status.update({
            "results": results, "summary": summary,
            "created_at": created_at or "", "progress": 100,
            "cache_revision": summary.get("cache_revision") or revision,
            "current_item": (
                "正在核实上次中断扫描的现有缺口"
                if repaired_ids else
                "已加载部分缓存（尚未完整复核）" if summary.get("partial") else
                "已加载缓存"
            ),
        })
        repair_started = _start_interrupted_cache_repair(len(repaired_ids))
        if not repair_started and _verification_retry_due(summary):
            _start_verification_retry_task(results, summary)


@router.post("/scan/start")
async def start_gap_scan():
    """启动缺集扫描。"""
    if _verification_retry_is_running():
        await _stop_verification_retry_task()
    if _gap_scan_is_running():
        return _error("缺集扫描正在运行")
    if _gap_auto_fill_is_running():
        return _error("自动补季/集正在运行，请稍后再扫描")
    _start_gap_scan_task("准备扫描电影系列与剧集", force_refresh=True)
    return _success({"started": True}, "已启动缺集扫描")


@router.post("/scan/stop")
async def stop_gap_scan():
    """Cancel only this Refiner task; the calendar owns a separate token."""
    task = _scan_task
    if task is None or task.done():
        if await _stop_verification_retry_task():
            return _success({"stopped": True}, "已停止自动补查")
        return _success({"stopped": False}, "当前没有正在运行的缺集扫描")
    from overlay.gap_refresh_schedule import record_scan_attempt
    await record_scan_attempt()
    _scan_cancel.set()
    task.cancel()
    try:
        await asyncio.wait_for(asyncio.shield(task), timeout=5.0)
    except (asyncio.CancelledError, asyncio.TimeoutError):
        pass
    if task.done() and _scan_status.get("is_scanning"):
        # A task cancelled before its first coroutine step cannot run its handler.
        rows, summary, created_at = await load_gap_cache()
        _scan_status.update({"is_scanning": False, "cancelled": True,
                             "results": rows, "summary": summary,
                             "created_at": created_at or "", "error": "",
                             "progress": 100 if created_at else 0,
                             "current_item": "扫描已取消，已保留上次结果"})
    return _success({"stopped": task.done()}, "已停止扫描" if task.done() else "正在停止扫描")


@router.get("/scan/progress")
async def gap_scan_progress():
    """获取缺集扫描进度和最新结果。"""
    await _hydrate_cache_if_needed()
    status = dict(_scan_status)
    ignored = await get_gap_ignore_targets()
    status["results"] = _filter_gap_results_by_ignored(status.get("results") or [], ignored)
    status["summary"] = _gap_summary_from_results(status["results"], status.get("summary") or {})
    status["schedule"] = await _gap_schedule_state(str(status.get("created_at") or ""))
    status["auto_fill"] = dict(_auto_fill_status)
    auto_fill_view = await _gap_auto_fill_view_state()
    status["auto_fill_jobs"] = auto_fill_view["jobs"]
    status["auto_fill_view"] = auto_fill_view["cache"]
    status["auto_fill_enabled"] = auto_fill_view["enabled"]
    return _success(status)


async def _gap_auto_fill_view_state():
    """Project saved jobs onto the latest persisted gap snapshot; never enqueue."""
    from overlay.refiner_engine.gap_auto_fill_view import project_jobs

    jobs = await list_gap_auto_fill_jobs()
    enabled = await get_gap_auto_fill_enabled()
    results, summary, created_at = [], {}, None
    cache_available = False
    try:
        results, summary, created_at = await load_gap_cache()
        # Corrupt JSON can be returned as [] by the cache reader. Do not treat
        # that as proof that every historical target has disappeared.
        cache_available = bool(created_at) and summary.get("series_count") == len(results)
        if cache_available:
            results = _filter_gap_results_by_ignored(results, await get_gap_ignore_targets())
    except Exception:
        logger.exception("[Gaps] 自动补季/集列表读取缺失缓存失败")
        cache_available = False
    inputs = _gap_auto_fill_job_inputs(results) if cache_available else []
    complete = cache_available and not bool(summary.get("partial"))
    view = project_jobs(
        inputs, jobs, cache_available=cache_available, complete=complete,
        uncertain_ids={str(item.get("series_id") or "") for item in results if item.get("inventory_uncertain")},
    )
    return {
        "enabled": enabled, "jobs": view, "run": dict(_auto_fill_status),
        "cache": {"available": cache_available, "complete": complete, "created_at": created_at or ""},
    }


@router.get("/auto-fill")
async def gap_auto_fill_jobs():
    """读取自动补季/集任务和当前运行状态。"""
    return _success(await _gap_auto_fill_view_state())


@router.post("/auto-fill/toggle-all")
async def toggle_gap_auto_fill_all(payload: GapAutoFillAllPayload):
    """启用或关闭全局自动补季/集。"""
    enabled = bool(payload.enabled)
    await set_gap_auto_fill_enabled(enabled)

    if not enabled:
        disabled = await disable_gap_auto_fill_jobs()
        return _success(
            {
                "enabled": False,
                "jobs": await list_gap_auto_fill_jobs(),
                "disabled": disabled,
            },
            "已关闭自动补季/集",
        )

    await _hydrate_cache_if_needed()
    if _gap_scan_is_running():
        return _success(
            {
                "enabled": True,
                "jobs": await list_gap_auto_fill_jobs(),
                "synced": 0,
            },
            "已启用，将在本次缺集扫描完成后同步季/集缺口",
        )

    results = [dict(item) for item in (_scan_status.get("results") or [])]
    summary = dict(_scan_status.get("summary") or {})
    synced = await sync_gap_auto_fill_jobs(
        _gap_auto_fill_job_inputs(results),
        reset_completed=True,
        prune_missing=bool(_scan_status.get("created_at")) and not bool(summary.get("partial")),
    )
    return _success(
        {
            "enabled": True,
            "jobs": await list_gap_auto_fill_jobs(),
            "synced": synced,
        },
        f"已启用自动补季/集，共纳入 {synced} 个季/集缺口",
    )


@router.post("/auto-fill/toggle")
async def toggle_gap_auto_fill(payload: GapAutoFillPayload):
    """启用或取消单季影巢自动补齐。"""
    series_id = str(payload.series_id or "").strip()
    season_number = _safe_int(payload.season_number, -1)
    if not series_id or season_number < 0:
        return _error("缺少剧集或季号参数")

    if not payload.enabled:
        job = await update_gap_auto_fill_job(
            series_id,
            season_number,
            enabled=False,
            status="disabled",
            message="已手动取消自动补季",
        )
        return _success({"job": job}, "已取消自动补季/集")

    if _gap_scan_is_running():
        return _error("缺集扫描正在运行，请稍后再启用")
    await _hydrate_cache_if_needed()
    series = next(
        (
            item
            for item in (_scan_status.get("results") or [])
            if str(item.get("series_id") or "") == series_id
        ),
        None,
    )
    gap = _gap_auto_fill_target(series, season_number)
    if not gap:
        return _error("当前缓存中没有该季/集缺口，请先刷新该剧")
    if gap.get("anomaly"):
        return _error("该缺口存在数据异常，不能启用自动补季/集")
    canonical = _gap_auto_fill_canonical_series(
        [item for item in (_scan_status.get("results") or []) if isinstance(item, dict)]
    ).get(_gap_auto_fill_series_identity(series))
    if canonical and str(canonical.get("series_id") or "") != series_id:
        canonical_library = str(canonical.get("library_name") or "其他媒体库")
        return _error(f"同一剧集已有更完整的“{canonical_library}”副本，请在该条目启用自动补季")

    job = await enable_gap_auto_fill_job(
        series_id=series_id,
        season_number=season_number,
        series_name=series.get("series_name") or "",
        year=series.get("year") or "",
        tmdb_id=series.get("tmdb_id") or 0,
        imdb_id=series.get("imdb_id") or "",
        library_name=series.get("library_name") or "",
        episodes=gap.get("episodes") or [],
    )
    return _success(
        {"job": job},
        "已启用：整季缺口优先核验影巢，必要时回退 MoviePilot；缺失集仅在 MoviePilot 能确认覆盖后拆包下载",
    )


@router.get("/series/{series_id}/episodes")
async def gap_series_episodes(series_id: str):
    """查看单部剧集的 Emby 集数和文件名列表。"""
    series_id = str(series_id or "").strip()
    if not series_id:
        return _error("缺少剧集 ID")
    if series_id.startswith("movie-collection:"):
        return _error("电影系列不支持剧集文件明细")

    await _hydrate_cache_if_needed()
    cached = next(
        (
            item
            for item in (_scan_status.get("results") or [])
            if str(item.get("series_id") or "") == series_id
        ),
        None,
    )
    cached_gaps = {
        (_safe_int(gap.get("season"), -1), _safe_int(gap.get("episode"), -1)): gap
        for gap in (cached or {}).get("gaps", [])
        if _safe_int(gap.get("season"), -1) >= 0
        and (_safe_int(gap.get("episode"), -1) > 0 or bool(gap.get("season_missing")))
    }

    rows: dict[tuple[int, int], dict] = {}
    series: dict | None = None
    emby = EmbyClient()
    try:
        series = await emby.get_item(
            series_id,
            fields=(
                "ProviderIds,Overview,ImageTags,ProductionYear,PremiereDate,"
                "ChildCount,RecursiveItemCount,Path,ParentId"
            ),
        )
        if series:
            fields = (
                "ParentIndexNumber,IndexNumber,Name,Overview,PremiereDate,DateCreated,"
                "SeriesId,SeriesName,SeasonId,SeasonName,LocationType,IsMissing,"
                "IsVirtualItem,MissingEpisode,ProviderIds,Path,MediaSources"
            )
            episodes = await _fetch_all_items(emby, series_id, "Episode", fields, limit=500)
            for item in episodes:
                season = _safe_int(item.get("ParentIndexNumber"), -1)
                episode = _safe_int(item.get("IndexNumber"), -1)
                if season < 0 or episode <= 0:
                    continue
                key = (season, episode)
                row = _episode_file_row(item, cached_gaps.get(key))
                existing = rows.get(key)
                if not existing or (existing.get("missing") and not row.get("missing")):
                    rows[key] = row
                    continue
                if row.get("media_sources"):
                    known = {
                        (str(source.get("id") or ""), str(source.get("path") or ""))
                        for source in existing.get("media_sources", [])
                    }
                    for source in row.get("media_sources", []):
                        source_key = (str(source.get("id") or ""), str(source.get("path") or ""))
                        if source_key not in known:
                            existing.setdefault("media_sources", []).append(source)
                            known.add(source_key)
                    if not existing.get("filename"):
                        existing["filename"] = row.get("filename") or ""
                    if not existing.get("path"):
                        existing["path"] = row.get("path") or ""

        for key, gap in cached_gaps.items():
            if key not in rows:
                rows[key] = _episode_file_row({}, gap)

        if not series and not cached:
            return _error("Emby 中找不到该剧集，且缺集缓存里没有该剧")

        provider_ids = (series or {}).get("ProviderIds") or {}
        episode_rows = sorted(rows.values(), key=lambda item: (_safe_int(item.get("season"), 0), _safe_int(item.get("episode"), 0)))
        summary = {
            "episode_count": len(episode_rows),
            "present_count": sum(1 for item in episode_rows if not item.get("missing")),
            "missing_count": sum(1 for item in episode_rows if item.get("missing")),
            "virtual_count": sum(1 for item in episode_rows if item.get("virtual")),
            "season_missing_count": sum(1 for item in episode_rows if item.get("season_missing")),
            "source_count": sum(len(item.get("media_sources") or []) for item in episode_rows),
        }
        return _success(
            {
                "series": {
                    "series_id": series_id,
                    "series_name": (series or {}).get("Name") or (cached or {}).get("series_name") or "未命名剧集",
                    "tmdb_id": provider_ids.get("Tmdb") or provider_ids.get("TmdbId") or (cached or {}).get("tmdb_id") or "",
                    "imdb_id": provider_ids.get("Imdb") or (cached or {}).get("imdb_id") or "",
                    "year": (series or {}).get("ProductionYear") or (cached or {}).get("year") or "",
                    "library_id": (series or {}).get("ParentId") or (cached or {}).get("library_id") or "",
                    "library_name": (cached or {}).get("library_name") or "",
                    "path": (series or {}).get("Path") or (cached or {}).get("path") or "",
                },
                "summary": summary,
                "episodes": episode_rows,
            }
        )
    except Exception as e:
        logger.exception("[Gaps] 读取剧集文件列表失败: %s", series_id)
        return _error(f"读取文件列表失败: {e}")
    finally:
        await emby.close()


async def _scan_movie_collection_target(
    emby: EmbyClient,
    existing: dict,
    collection_id: int,
    ignored: set[str],
) -> tuple[list[dict], bool]:
    """Refresh one movie collection without running the full media scan."""
    cfg = await get_gap_config()
    excluded = {
        str(value or "").strip()
        for value in (cfg.get("excluded_libraries") or [])
        if str(value or "").strip()
    }
    libraries = await _get_gap_libraries(emby)
    movie_libraries = [
        lib
        for lib in libraries
        if str(lib.get("CollectionType") or "").lower() in {"movies", "movie"}
        and str(lib.get("ItemId") or "") not in excluded
    ]
    movie_library_items = [(lib, []) for lib in movie_libraries]

    async def fetch_target_items(
        emby_client: EmbyClient,
        *,
        parent_id: str,
        include_types: str,
        fields: str,
        limit: int,
        provider_ids: list[int] | None = None,
    ) -> list[dict]:
        rows = await _fetch_all_items(
            emby_client,
            parent_id=parent_id,
            include_types=include_types,
            fields=fields,
            limit=limit,
            provider_ids=provider_ids,
        )
        if str(include_types or "").strip().lower() in {"boxset", "boxsets"}:
            return [
                row
                for row in rows
                if _safe_int(
                    _movie_collection_id_from_item(row, is_box_set=True),
                    0,
                )
                == collection_id
            ]
        return rows

    return await _scan_movie_collection_gaps(
        emby,
        movie_library_items,
        ignored,
        fetch_target_items,
        force_refresh=True,
        target_collection_id=collection_id,
    )


@router.post("/refresh_series")
@background_reads()
async def refresh_gap_series(payload: GapRefreshSeriesPayload):
    """只刷新单部剧集的缺集缓存，避免等待下一次全库扫描。"""
    series_id = str(payload.series_id or "").strip()
    if not series_id:
        return _error("缺少剧集 ID")
    movie_collection_match = re.fullmatch(r"movie-collection:(\d+)", series_id)
    if series_id.startswith("movie-collection:") and not movie_collection_match:
        return _error("无效的电影系列 ID")
    movie_collection_id = (
        _safe_int(movie_collection_match.group(1), 0)
        if movie_collection_match
        else 0
    )
    if _refresh_lock.locked():
        return _error("另一个条目正在刷新，请等待完成后再试")
    if _gap_scan_is_running():
        return _error("全库缺集扫描正在运行，请稍后再刷新单部剧集")
    if _gap_auto_fill_is_running():
        return _error("自动补季/集正在运行，请稍后再刷新")

    async with _refresh_lock:
        await _hydrate_cache_if_needed()
        results = [dict(item) for item in (_scan_status.get("results") or [])]
        base_summary = dict(_scan_status.get("summary") or {})
        existing = next((item for item in results if str(item.get("series_id") or "") == series_id), None)
        cached_series_id = series_id
        refresh_series_id = series_id
        item_fields = (
            "ProviderIds,Overview,ImageTags,ProductionYear,PremiereDate,"
            "ChildCount,RecursiveItemCount,Path,ParentId"
        )

        emby = EmbyClient()
        mp = MoviePilotClient()
        try:
            if movie_collection_id:
                if not existing:
                    return _error("缺失缓存中没有该电影系列，无法刷新")
                ignored = await get_gap_ignore_targets()
                try:
                    refreshed_items, healthy = await asyncio.wait_for(
                        _scan_movie_collection_target(emby, existing, movie_collection_id, ignored),
                        timeout=40.0,
                    )
                except asyncio.TimeoutError:
                    return _error("电影系列刷新超时，已保留原缺片数据，请稍后重试")
                if not healthy:
                    return _error("电影系列刷新暂时不可用，已保留当前卡片，请稍后重试")
                refreshed = next(
                    (
                        item
                        for item in refreshed_items
                        if str(item.get("series_id") or "") == series_id
                    ),
                    None,
                )
                results = [
                    item
                    for item in results
                    if str(item.get("series_id") or "") != series_id
                ]
                if refreshed:
                    results.append(refreshed)
                results = _filter_gap_results_by_ignored(results, ignored)
                results.sort(
                    key=lambda x: (
                        -_safe_int(x.get("gap_count"), 0),
                        x.get("series_name", ""),
                    )
                )
                summary = _gap_summary_from_results(results, base_summary)
                await save_gap_cache(results, summary)
                refreshed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                refreshed_name = str(
                    (refreshed or existing).get("series_name") or series_id
                )
                _scan_status.update(
                    {
                        "is_scanning": False,
                        "progress": 100,
                        "results": results,
                        "summary": summary,
                        "error": "",
                        "current_item": f"已刷新 {refreshed_name}",
                        "finished_at": refreshed_at,
                        "created_at": refreshed_at,
                    }
                )
                old_ids = {str(gap.get("id")) for gap in existing.get("gaps") or []}
                new_ids = {str(gap.get("id")) for gap in (refreshed or {}).get("gaps") or []}
                if not refreshed:
                    message = f"《{refreshed_name}》当前无缺片，已从列表移除"
                elif old_ids == new_ids:
                    message = f"《{refreshed_name}》核对完成，仍缺 {len(new_ids)} 部，缺片未变化"
                else:
                    message = f"《{refreshed_name}》缺片已更新：{len(old_ids)} → {len(new_ids)} 部"
                return _success(
                    {
                        "series": refreshed,
                        "removed": refreshed is None,
                        "status": dict(_scan_status),
                    },
                    message,
                )
            series = await emby.get_item(
                series_id,
                fields=item_fields,
            )
            if not series:
                # get_item deliberately normalizes all HTTP failures to None.  Only
                # item_exists=False means Emby positively returned HTTP 404, so a
                # transient outage or permission error can never erase a cached card.
                exists = await emby.item_exists(series_id)
                if exists is False:
                    # A visible card may merge duplicate Emby entries.  Keep it when
                    # another merged copy still exists, and refresh from that copy.
                    unresolved_fallback = False
                    fallback_ids: list[str] = []
                    for value in (existing or {}).get("merged_series_ids") or []:
                        fallback_id = str(value or "").strip()
                        if fallback_id and fallback_id != series_id and fallback_id not in fallback_ids:
                            fallback_ids.append(fallback_id)
                    for fallback_id in fallback_ids:
                        fallback_series = await emby.get_item(fallback_id, fields=item_fields)
                        if fallback_series:
                            series = fallback_series
                            refresh_series_id = fallback_id
                            logger.info(
                                "[Gaps] 刷新时主副本已删除，改用合并副本: %s -> %s",
                                series_id,
                                fallback_id,
                            )
                            break
                        fallback_exists = await emby.item_exists(fallback_id)
                        if fallback_exists is not False:
                            unresolved_fallback = True

                    if not series:
                        if unresolved_fallback:
                            return _error("无法确认合并副本是否仍存在，已保留缺失缓存，请稍后重试")
                        results = [
                            item
                            for item in results
                            if str(item.get("series_id") or "") != cached_series_id
                        ]
                        results = _dedupe_gap_series_results(results)
                        summary = _gap_summary_from_results(results, base_summary)
                        await save_gap_cache(results, summary)
                        refreshed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        _scan_status.update(
                            {
                                "is_scanning": False,
                                "progress": 100,
                                "results": results,
                                "summary": summary,
                                "error": "",
                                "current_item": f"已清理已删除剧集 {(existing or {}).get('series_name') or series_id}",
                                "finished_at": refreshed_at,
                                "created_at": refreshed_at,
                            }
                        )
                        logger.info("[Gaps] 刷新时确认 Emby 已删除剧集，已清理缓存: %s", series_id)
                        return _success(
                            {
                                "series": None,
                                "removed": True,
                                "status": dict(_scan_status),
                            },
                            "已清理：该剧已从 Emby 删除",
                        )
                if not series:
                    return _error("无法确认 Emby 中该剧是否仍存在，已保留缺失缓存，请稍后重试")

            library_id = str((existing or {}).get("library_id") or series.get("ParentId") or "")
            library = await _series_library(
                emby,
                refresh_series_id,
                fallback_id=library_id,
                fallback_name=(existing or {}).get("library_name") or "",
            )
            ignored = await get_gap_ignore_targets()
            for key in list(_TRAILING_AIRED_TMDB_CACHE):
                if key[0] == _series_tmdb_id(series):
                    _TRAILING_AIRED_TMDB_CACHE.pop(key, None)
            refresh_cache = {}
            refreshed = await _scan_series_current(emby, series, library, ignored, mp=mp, season_cache=refresh_cache, previous=existing)
            observation = refresh_cache.get(inventory.OBSERVATIONS_PREFIX + str(series.get("Id"))) or {}
            if observation.get("inventory_uncertain") and not existing and not refreshed:
                return _error("库存读取未完成，无法确认缺失状态，请稍后重试")

            results = [item for item in results if str(item.get("series_id") or "") != cached_series_id]
            if refreshed:
                results.append(refreshed)
            results = _dedupe_gap_series_results(results)
            results.sort(key=lambda x: (-_safe_int(x.get("gap_count"), 0), x.get("series_name", "")))

            summary = _gap_summary_from_results(results, base_summary)
            if observation.get("metadata_uncertain") or observation.get("inventory_uncertain"):
                summary["partial"] = True
            await save_gap_cache(results, summary)
            refreshed_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            _scan_status.update(
                {
                    "is_scanning": False,
                    "progress": 100,
                    "results": results,
                    "summary": summary,
                    "error": "",
                    "current_item": f"已刷新 {series.get('Name') or (existing or {}).get('series_name') or series_id}",
                    "finished_at": refreshed_at,
                    "created_at": refreshed_at,
                }
            )
            message = "已刷新该剧缺集数据" if refreshed else "已刷新：该剧当前无缺集，已从列表移除"
            if refreshed and refreshed.get("inventory_uncertain"):
                message = refreshed.get("verification_message") or "部分缺口待核实"
            elif refreshed and _safe_int(refreshed.get("pipeline_pending_count"), 0) > 0:
                message = (
                    f"已刷新：{_safe_int(refreshed.get('pipeline_pending_count'), 0)} 项"
                    "已在 115/CMS，等待 Emby 入库，未计入真实缺口"
                )
            return _success(
                {
                    "series": refreshed,
                    "removed": refreshed is None,
                    "status": dict(_scan_status),
                },
                message,
            )
        except Exception as e:
            logger.exception("[Gaps] 刷新单剧缺集失败: %s", series_id)
            return _error(f"刷新失败: {e}")
        finally:
            await emby.close()
            await mp.close()


@router.post("/scan/series/{series_id}")
async def rescan_official_series(series_id: str):
    """Official route contract, sharing the existing Refiner cache and lock."""
    response = await refresh_gap_series(GapRefreshSeriesPayload(series_id=series_id))
    if response.get("status") == "success":
        data = response.setdefault("data", {})
        data["series_id"] = series_id
        data["gap_count"] = int((data.get("series") or {}).get("gap_count") or 0)
    return response


@router.post("/scan/verify")
async def verify_gap_scan():
    """兼容 EmbyPulse 前端的状态校验接口。"""
    await _hydrate_cache_if_needed()
    return _success({"is_scanning": bool(_scan_status.get("is_scanning"))})


@router.get("/config")
async def gap_config():
    cfg = await get_gap_config()
    schedule = await _gap_schedule_state()
    # Emby connection is system-level; do NOT put it into client_* fields.
    # client_* is only for optional qB/Transmission intercept. Empty means
    # "不启用截胡，让 MP 处理".
    data = {
        "client_type": "",
        "client_url": "",
        "client_user": "",
        "client_pass": "",
        "emby_url": settings.emby_host,
        "emby_configured": bool(settings.emby_host and settings.emby_api_key),
        "excluded_libraries": cfg.get("excluded_libraries", []),
        "cache_interval_hours": cfg.get("cache_interval_hours", 6),
        "auto_fill_enabled": bool(cfg.get("auto_fill_enabled")),
        "scan_schedule": schedule,
    }
    return _success(data)


@router.post("/config")
async def save_gap_config_endpoint(payload: GapConfigPayload):
    excluded = payload.excluded_libraries
    if isinstance(excluded, str):
        stripped = excluded.strip()
        if stripped.startswith("["):
            try:
                import json

                excluded = json.loads(stripped)
            except Exception:
                excluded = []
        else:
            excluded = [x.strip() for x in stripped.split(",") if x.strip()]
    excluded = [str(x) for x in excluded if str(x).strip()]
    cache_hours = _safe_int(payload.cache_interval_hours, 6)
    await save_gap_config(excluded, cache_hours)
    return _success({"excluded_libraries": excluded, "cache_interval_hours": max(1, cache_hours),
                     "scan_schedule": await _gap_schedule_state()}, "扫描与缓存刷新周期已保存")


@router.get("/libraries")
async def gap_libraries():
    cfg = await get_gap_config()
    excluded = {str(x) for x in cfg.get("excluded_libraries", [])}
    emby = EmbyClient()
    try:
        libraries = await emby.get_libraries()
        candidates = [
            lib for lib in libraries
            if str(lib.get("CollectionType") or "").lower() in {"tvshows", "tv", "movies", "movie"}
        ]
        counts = await asyncio.gather(
            *(_estimate_gap_library_item_total(emby, lib) for lib in candidates),
            return_exceptions=True,
        )
        tv_libraries = []
        for lib, count in zip(candidates, counts):
            collection_type = str(lib.get("CollectionType") or "").lower()
            lib_id = str(lib.get("ItemId") or "")
            tv_libraries.append(
                {
                    "id": lib_id,
                    "name": lib.get("Name") or "",
                    "type": lib.get("CollectionType") or "",
                    "media_kind": "movie" if str(lib.get("CollectionType") or "").lower() in {"movies", "movie"} else "tv",
                    "series_count": None if isinstance(count, Exception) else _safe_int(count, 0),
                    "excluded": lib_id in excluded,
                }
            )
        return _success(tv_libraries)
    finally:
        await emby.close()


@router.get("/ignores")
async def gap_ignores(target: str = Query(default="")):
    items = await list_gap_ignores(target)
    return _success(items)


@router.post("/ignore")
async def ignore_gap_episode(payload: GapEpisodePayload):
    target_id = str(payload.target_id or "").strip()
    if str(payload.missing_kind or "").strip().lower() == "movie" and re.fullmatch(r"movie-collection:\d+:movie:\d+", target_id):
        await add_gap_ignore_series(target_id, payload.series_name)
        await _apply_current_gap_ignores()
        return _success(message="已忽略该缺失电影")
    if not payload.series_id or payload.season_number < 0 or (payload.episode_number <= 0 and payload.season_number <= 0):
        return _error("缺少剧集或集数参数")
    if payload.episode_number <= 0:
        await add_gap_ignore_season(payload.series_id, payload.series_name, payload.season_number)
        await _apply_current_gap_ignores()
        return _success(message="已忽略该整季缺失")
    await add_gap_ignore_episode(payload.series_id, payload.series_name, payload.season_number, payload.episode_number)
    await _apply_current_gap_ignores()
    return _success(message="已忽略该缺集")


@router.post("/ignore/series")
async def ignore_gap_series(payload: GapSeriesPayload):
    if not payload.series_id:
        return _error("缺少剧集 ID")
    await add_gap_ignore_series(payload.series_id, payload.series_name)
    await _apply_current_gap_ignores()
    return _success(message="已忽略该剧集")


@router.post("/ignore/batch_series")
async def ignore_gap_series_batch(payload: GapSeriesPayload):
    items = payload.items or []
    if not items and payload.series_ids:
        items = [{"series_id": sid, "series_name": ""} for sid in payload.series_ids]
    if payload.series_id:
        items.append({"series_id": payload.series_id, "series_name": payload.series_name})
    count = 0
    for item in items:
        series_id = str(item.get("series_id") or item.get("id") or "")
        if not series_id:
            continue
        await add_gap_ignore_series(series_id, item.get("series_name") or item.get("name") or "")
        count += 1
    if count:
        await _apply_current_gap_ignores()
    return _success({"count": count}, f"已忽略 {count} 部剧集")


@router.post("/unignore")
async def unignore_gap_item(payload: GapUnignorePayload):
    target_id = payload.id
    ok = await remove_gap_ignore(target_id, payload.type or payload.target)
    return _success({"removed": ok}, "已恢复")


@router.post("/unignore/batch")
async def unignore_gap_batch(payload: GapUnignorePayload):
    ids = payload.ids or ([payload.id] if payload.id else [])
    count = await remove_gap_ignores([str(x) for x in ids])
    return _success({"count": count}, f"已恢复 {count} 项")


@router.post("/ignore/delete")
async def delete_gap_ignore(payload: GapUnignorePayload):
    ok = await remove_gap_ignore(payload.id, payload.type or payload.target)
    return _success({"removed": ok}, "已删除忽略项")


@router.post("/ignore/batch_delete")
async def delete_gap_ignore_batch(payload: GapUnignorePayload):
    ids = payload.ids or ([payload.id] if payload.id else [])
    count = await remove_gap_ignores([str(x) for x in ids])
    return _success({"count": count}, f"已删除 {count} 项")


def _normalise_title(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").lower())


def _chinese_num_to_int(text: str) -> int:
    text = (text or "").strip()
    if not text:
        return 0
    digits = {"零": 0, "〇": 0, "一": 1, "二": 2, "两": 2, "三": 3, "四": 4, "五": 5, "六": 6, "七": 7, "八": 8, "九": 9}
    if text in digits:
        return digits[text]
    if text == "十":
        return 10
    if "十" in text:
        left, _, right = text.partition("十")
        tens = digits.get(left, 1) if left else 1
        ones = digits.get(right, 0) if right else 0
        return tens * 10 + ones
    return 0


def _season_collection_count(text: str) -> int:
    """识别“两季全 / 全2季 / 2季合集 / 一二季全”这类整包资源覆盖的季数。"""
    number = r"(\d{1,2}|[零〇一二两三四五六七八九十]{1,3})"
    patterns = [
        rf"(?<!第){number}\s*季\s*(?:全|全集|合集|完整|完结|完)",
        rf"(?:全|全集|合集|完整)\s*{number}\s*季",
    ]
    for pattern in patterns:
        match = re.search(pattern, text)
        if not match:
            continue
        raw = match.group(1)
        count = _safe_int(raw, 0) if raw.isdigit() else _chinese_num_to_int(raw)
        if count > 0:
            return count
    # “一二季全”按连续中文季号的最大季号计覆盖数。
    for raw in re.findall(r"([零〇一二两三四五六七八九十]{2,})\s*季\s*(?:全|全集|合集|完整|完结|完)?", text):
        values = []
        for ch in raw:
            if ch == "十":
                values = []
                break
            value = _chinese_num_to_int(ch)
            if value <= 0:
                values = []
                break
            values.append(value)
        if values:
            return max(values)
    if "双季" in text or "两季" in text:
        return 2
    return 0


def _explicit_episode_upper_bound(text: str) -> int:
    """识别“全26集 / 26集完结 / 1-26集”这类资源明确覆盖到第几集。"""
    bounds: list[int] = []
    patterns = [
        r"(?:全|共|总共|全集)\s*0*(\d{1,4})\s*[集期话話]",
        r"0*(\d{1,4})\s*[集期话話]\s*(?:全|全集|完结|完|complete)",
        r"(?:更新到|更新至|更到|更至|至|到)\s*0*(\d{1,4})\s*[集期话話]",
        r"(?:第\s*)?0*1\s*(?:-|~|至|到)\s*0*(\d{1,4})\s*[集期话話]",
    ]
    for pattern in patterns:
        for match in re.finditer(pattern, text, re.I):
            bound = _safe_int(match.group(1), 0)
            if bound > 0:
                bounds.append(bound)
    return max(bounds) if bounds else 0


def _episode_range(start: int, end: int, targets: set[int]) -> list[int]:
    return [ep for ep in _episode_span(start, end) if ep in targets]


def _episode_span(start: int, end: int) -> list[int]:
    if start <= 0:
        return []
    if end <= 0:
        end = start
    if end < start:
        start, end = end, start
    return list(range(start, min(end, start + 500) + 1))


def _season_span(start: int, end: int) -> list[int]:
    if start < 0:
        return []
    if end < 0:
        end = start
    if end < start:
        start, end = end, start
    return list(range(start, min(end, start + 99) + 1))


def _explicit_title_seasons(title: str) -> set[int]:
    """提取资源标题中明确声明的季号，供缺集匹配和分季别名映射共用。"""
    text = _normalise_title(title)
    explicit_seasons = {
        _safe_int(value, 0)
        for value in re.findall(r"(?<![a-z0-9])s0?(\d{1,2})(?!\d)", text)
    }
    # “一二季全 / 一二三季”这类连续中文季号，按每个数字字面展开。
    for raw in re.findall(r"([零〇一二两三四五六七八九十]{2,})\s*季", text):
        seasons = []
        for ch in raw:
            if ch == "十":
                seasons = []
                break
            value = _chinese_num_to_int(ch)
            if value <= 0:
                seasons = []
                break
            seasons.append(value)
        if seasons:
            explicit_seasons.update(seasons)
    explicit_seasons.update(
        _safe_int(value, 0)
        for value in re.findall(r"(?<![a-z0-9])season[ ._-]*0?(\d{1,2})(?!\d)", text, re.I)
    )
    for left, right in re.findall(
        r"(?<![a-z0-9])s0?(\d{1,2})\s*(?:-|~|至|到|to)\s*s?0?(\d{1,2})(?!\d)",
        text,
        re.I,
    ):
        explicit_seasons.update(_season_span(_safe_int(left, -1), _safe_int(right, -1)))
    for left, right in re.findall(
        r"(?<![a-z0-9])season[ ._-]*0?(\d{1,2})\s*(?:-|~|至|到|to)\s*(?:season[ ._-]*)?0?(\d{1,2})(?!\d)",
        text,
        re.I,
    ):
        explicit_seasons.update(_season_span(_safe_int(left, -1), _safe_int(right, -1)))
    explicit_seasons.update(
        _safe_int(value, 0)
        for value in re.findall(r"第\s*(\d{1,2})\s*季", text)
    )
    for left, right in re.findall(r"第\s*(\d{1,2})\s*(?:-|~|至|到)\s*(\d{1,2})\s*季", text):
        start = _safe_int(left, 0)
        end = _safe_int(right, 0)
        if start > 0 and end > 0:
            explicit_seasons.update(range(min(start, end), max(start, end) + 1))
    explicit_seasons.update(
        _chinese_num_to_int(value)
        for value in re.findall(r"第\s*([零〇一二两三四五六七八九十]{1,3})\s*季", text)
    )
    for left, right in re.findall(
        r"第\s*([零〇一二两三四五六七八九十]{1,3})\s*(?:-|~|至|到)\s*([零〇一二两三四五六七八九十]{1,3})\s*季",
        text,
    ):
        start = _chinese_num_to_int(left)
        end = _chinese_num_to_int(right)
        if start > 0 and end > 0:
            explicit_seasons.update(range(min(start, end), max(start, end) + 1))
    return {season for season in explicit_seasons if season >= 0}


def _series_file_season_override(series_name: str, title: str, target_season: int) -> int:
    """处理 Emby 季号和资源站文件季号不一致的长连载。"""
    target_season = _safe_int(target_season, 0)
    combined = _normalise_title(f"{series_name} {title}")
    title_text = _normalise_title(title)
    is_pokemon = any(token in combined for token in ("宝可梦", "寶可夢", "精灵宝可梦", "神奇宝贝", "宠物小精灵", "pokemon", "pokémon", "pocket monsters"))
    if is_pokemon:
        arc_rules = [
            (range(6, 10), ("advanced", "advance", "generation", "ag", "超世代", "丰缘"), 5),
            (range(10, 14), ("diamond", "pearl", "dp", "钻石", "鑽石", "珍珠", "神奥", "神奧", "2006"), 9),
            (range(14, 17), ("best wishes", "bestwish", "black", "white", "bw", "超级愿望", "超級願望", "黑白", "2010"), 13),
            (range(17, 20), (" xy", "xy", "xyz", "卡洛斯", "2013"), 16),
            (range(20, 23), ("sun", "moon", "sm", "太阳", "太陽", "月亮", "2016"), 19),
            (range(23, 26), ("journeys", "journey", "旅途", "2019"), 22),
        ]
        for seasons, tokens, offset in arc_rules:
            if target_season in seasons and any(token in title_text for token in tokens):
                return target_season - offset
    is_shinchan = any(token in combined for token in ("蜡笔小新", "蠟筆小新", "crayon shin", "kureyon shin", "shin-chan", "shinchan", "クレヨンしんちゃん"))
    if is_shinchan and target_season > 1 and re.search(r"(?<![a-z0-9])s0?1(?!\d)", title_text):
        return 1
    return 0


def _episode_match_ratio(
    title: str,
    season: int,
    episodes: list[int],
    assume_first_season_when_ambiguous: bool = False,
    series_name: str = "",
    file_season_hint: int | None = None,
) -> tuple[float, list[int], str, int]:
    text = _normalise_title(title)
    if not text:
        return 0.0, [], "none", 0

    season = _safe_int(season, 0)
    targets = sorted({_safe_int(ep, 0) for ep in episodes if _safe_int(ep, 0) > 0})
    target_set = set(targets)
    if season < 0:
        return 0.0, [], "none", 0
    hinted_file_season = _safe_int(file_season_hint, -1)
    file_season = (
        hinted_file_season
        if hinted_file_season >= 0
        else (_series_file_season_override(series_name, title, season) or season)
    )
    match_seasons = {season}
    if file_season:
        match_seasons.add(file_season)

    season_tokens = [
        token
        for item_season in sorted(match_seasons)
        for token in (
            f"s{item_season:02d}",
            f"s{item_season}",
            f"season {item_season}",
            f"season.{item_season}",
            f"第{item_season}季",
        )
    ]
    if season == 0:
        season_tokens.extend(["specials", "special", "特别篇", "特别", "番外", "ova"])
    explicit_seasons = _explicit_title_seasons(text)
    collection_count = _season_collection_count(text)
    has_episode_markers = bool(
        re.search(
            r"(?<![a-z0-9])s\d{1,2}[ ._-]*e\d{1,4}(?!\d)"
            r"|(?<![a-z0-9])e\d{1,4}(?!\d)"
            r"|(?<![a-z0-9])episode[ ._-]*\d{1,4}(?!\d)"
            r"|第\s*\d{1,4}\s*[集期话話]"
            r"|(?:更新到|更新至|更到|更至|至|到)\s*\d{1,4}\s*[集期话話]",
            text,
        )
    )
    ongoing_episode_marker = bool(re.search(r"(?:更新到|更新至|更到|更至)\s*0*\d{1,4}\s*[集期话話]", text))
    has_target_season = (
        season in explicit_seasons
        or any(token in text for token in season_tokens if token)
        or (season > 0 and collection_count >= season)
        or hinted_file_season >= 0
    )
    if (
        assume_first_season_when_ambiguous
        and season == 1
        and not explicit_seasons
        and collection_count == 0
        and (not has_episode_markers or ongoing_episode_marker)
    ):
        has_target_season = True
    if season == 0 and re.search(r"(?<![a-z0-9])sp(?![a-z0-9])", text):
        has_target_season = True
    if explicit_seasons and not explicit_seasons.intersection(match_seasons):
        return 0.0, [], "none", 0
    explicit_upper_bound = _explicit_episode_upper_bound(text)
    if targets and has_target_season and explicit_upper_bound > 0 and min(targets) > explicit_upper_bound:
        return 0.0, [], "none", 0

    matched: set[int] = set()
    explicit_episode_numbers: set[int] = set()
    for item_season in sorted(match_seasons):
        for match in re.finditer(rf"(?<![a-z0-9])s0?{item_season}[ ._-]*e0*(\d{{1,4}})(?:\s*(?:-|~|至|到)\s*(?:s0?{item_season}[ ._-]*)?e?0*(\d{{1,4}}))?(?!\d)", text):
            span = _episode_span(_safe_int(match.group(1)), _safe_int(match.group(2)))
            explicit_episode_numbers.update(span)
            matched.update(ep for ep in span if ep in target_set)

    if has_target_season:
        for match in re.finditer(r"(?<![a-z0-9])e0*(\d{1,4})(?:\s*(?:-|~|至|到)\s*e?0*(\d{1,4}))?(?!\d)", text):
            span = _episode_span(_safe_int(match.group(1)), _safe_int(match.group(2)))
            explicit_episode_numbers.update(span)
            matched.update(ep for ep in span if ep in target_set)
        for match in re.finditer(r"第\s*0*(\d{1,4})(?:\s*(?:-|~|至|到)\s*0*(\d{1,4}))?\s*[集期话話]", text):
            span = _episode_span(_safe_int(match.group(1)), _safe_int(match.group(2)))
            explicit_episode_numbers.update(span)
            matched.update(ep for ep in span if ep in target_set)
        for match in re.finditer(r"(?:更新到|更新至|更到|更至|至|到)\s*0*(\d{1,4})\s*[集期话話]", text):
            span = _episode_span(1, _safe_int(match.group(1)))
            explicit_episode_numbers.update(span)
            matched.update(ep for ep in span if ep in target_set)

    # A result that explicitly names other episodes is not an opaque season
    # package. Do not silently turn it into a matching season pack just
    # because the title also contains the target season.
    if targets and explicit_episode_numbers and not matched:
        return 0.0, [], "none", 0

    if not targets:
        broad_episode_pack = bool(
            explicit_episode_numbers
            and min(explicit_episode_numbers) <= 1
            and len(explicit_episode_numbers) >= 6
        )
        if has_target_season and (not has_episode_markers or broad_episode_pack):
            return 1.0, [], "season_pack", file_season
        return 0.0, [], "none", 0

    if matched:
        match_kind = "episode" if explicit_episode_numbers and explicit_episode_numbers.issubset(target_set) else "episode_pack"
        return len(matched) / max(1, len(targets)), sorted(matched), match_kind, file_season
    if has_target_season and not has_episode_markers:
        covered_targets = [ep for ep in targets if explicit_upper_bound <= 0 or ep <= explicit_upper_bound]
        if covered_targets:
            return (
                (len(covered_targets) / max(1, len(targets))) if explicit_upper_bound > 0 else (1.0 if len(targets) > 1 else 0.65),
                covered_targets,
                "season_pack",
                file_season,
            )
    return 0.0, [], "none", 0


def _result_match_text(item: dict) -> str:
    parts: list[str] = []
    for key in (
        "title",
        "name",
        "remark",
        "description",
        "subtitle",
        "resource_name",
        "resource_title",
        "share_name",
    ):
        value = item.get(key)
        if isinstance(value, list):
            parts.extend(str(x) for x in value if x)
        elif value:
            parts.append(str(value))
    return " ".join(parts)


def _annotate_gap_match(
    result: dict,
    season: int,
    episodes: list[int],
    assume_first_season_when_ambiguous: bool = False,
    series_name: str = "",
) -> dict:
    item = dict(result)
    hint_target_season = _safe_int(item.get("ui_target_season_hint"), -1)
    file_season_hint = (
        _safe_int(item.get("ui_file_season_hint"), -1)
        if hint_target_season == _safe_int(season, 0)
        else -1
    )
    ratio, matched, match_kind, file_season = _episode_match_ratio(
        _result_match_text(item),
        season,
        episodes,
        assume_first_season_when_ambiguous=assume_first_season_when_ambiguous,
        series_name=series_name,
        file_season_hint=file_season_hint if file_season_hint >= 0 else None,
    )
    item["ui_episode_match_ratio"] = ratio
    item["ui_episode_match_kind"] = match_kind
    if file_season and file_season != _safe_int(season, 0):
        item["ui_file_season"] = file_season
    if match_kind == "season_pack":
        item["ui_episode_match_text"] = "整季包"
    elif match_kind == "episode_pack":
        item["ui_episode_match_text"] = "多集包"
    elif match_kind == "none":
        item["ui_episode_match_text"] = f"0/{len(episodes)}" if episodes else "0/0"
    else:
        item["ui_episode_match_text"] = f"{len(matched)}/{len(episodes)}" if episodes else "0/0"
    item["ui_matched_episodes"] = matched
    return item


def _annotate_gap_match_for_targets(
    result: dict,
    targets: list[dict],
    assume_first_season_when_ambiguous: bool = False,
    series_name: str = "",
) -> dict:
    if not targets:
        return _annotate_gap_match(
            result,
            0,
            [],
            assume_first_season_when_ambiguous=assume_first_season_when_ambiguous,
            series_name=series_name,
        )
    candidates: list[dict] = []
    for target in targets:
        annotated = _annotate_gap_match(
            result,
            _safe_int(target.get("season"), 0),
            target.get("episodes") or [],
            assume_first_season_when_ambiguous=assume_first_season_when_ambiguous,
            series_name=series_name,
        )
        annotated["ui_target_season"] = _safe_int(target.get("season"), 0)
        annotated["ui_target_episodes"] = sorted({_safe_int(ep, 0) for ep in (target.get("episodes") or []) if _safe_int(ep, 0) > 0})
        annotated["ui_target_season_missing"] = _is_season_only_gap_target(target)
        candidates.append(annotated)

    kind_priority = {"episode": 0, "episode_pack": 1, "season_pack": 2, "none": 3}
    candidates.sort(
        key=lambda item: (
            kind_priority.get(str(item.get("ui_episode_match_kind") or "none"), 9),
            -float(item.get("ui_episode_match_ratio") or 0),
            _safe_int(item.get("ui_target_season"), 999),
        )
    )
    best = candidates[0]
    matched_targets = [
        {
            "season": item.get("ui_target_season"),
            "episodes": item.get("ui_target_episodes") or [],
            "matched_episodes": item.get("ui_matched_episodes") or [],
            "season_missing": bool(item.get("ui_target_season_missing")) and not item.get("ui_target_episodes"),
            "file_season": item.get("ui_file_season") or item.get("ui_target_season"),
            "match_kind": item.get("ui_episode_match_kind"),
            "match_text": item.get("ui_episode_match_text"),
        }
        for item in candidates
        if item.get("ui_episode_match_kind") != "none"
    ]
    best["ui_gap_targets"] = matched_targets
    if matched_targets:
        first = matched_targets[0]
        best["ui_target_season"] = first["season"]
        best["ui_target_episodes"] = first["episodes"]
        if first.get("file_season") and _safe_int(first.get("file_season"), 0) != _safe_int(first.get("season"), 0):
            best["ui_file_season"] = first["file_season"]
    return best


def _gap_file_seasons_for_validation(result: dict, targets: list[dict]) -> list[int]:
    """返回分享文件名中实际应出现的季号。

    分季别名资源保留提供方自己的季号（库内 S02 对应《二号交通站》S01），
    因此校验必须使用文件名侧季号，而不是库内目标季号。
    """
    seasons = {
        _safe_int(item.get("file_season"), 0)
        for item in (result.get("ui_gap_targets") or [])
        if isinstance(item, dict) and _safe_int(item.get("file_season"), 0) > 0
    }
    if not seasons:
        hint = _safe_int(result.get("ui_file_season"), 0)
        if hint > 0:
            seasons = {hint}
    if not seasons:
        seasons = {
            _safe_int(target.get("season"), 0)
            for target in (targets or [])
            if _safe_int(target.get("season"), 0) > 0
        }
    return sorted(seasons)


def _gap_allow_missing_season_marker(result: dict) -> bool:
    """分季别名资源允许文件名不带 Sxx 标记（例如 01.mp4）。"""
    if str(result.get("ui_season_alias_query") or "").strip():
        return True
    file_season = _safe_int(result.get("ui_file_season"), 0)
    target_season = _safe_int(result.get("ui_target_season"), 0)
    return file_season > 0 and target_season > 0 and file_season != target_season


def _is_completed_gap_transfer_mark(mark: dict | None) -> bool:
    if not isinstance(mark, dict):
        return False
    return str(mark.get("status") or "").strip().lower() in GAP_TRANSFER_SUCCESS_STATUSES


async def _gap_has_transfer_record(result: dict, slug: str = "") -> bool:
    candidate = dict(result or {})
    if slug:
        candidate["slug"] = slug
    keys = _gap_resource_key_candidates(candidate)
    if not keys:
        return False
    marks = await list_gap_transfer_marks(keys)
    return any(_is_completed_gap_transfer_mark(marks.get(key)) for key in keys)


async def _apply_gap_transfer_marks(results: list[dict]) -> list[dict]:
    keys: list[str] = []
    candidates_by_index: dict[int, list[str]] = {}
    for idx, item in enumerate(results):
        candidates = _gap_resource_key_candidates(item)
        candidates_by_index[idx] = candidates
        keys.extend(candidates)
    marks = await list_gap_transfer_marks(keys)
    if not marks:
        return results

    for idx, item in enumerate(results):
        mark = next((marks[key] for key in candidates_by_index.get(idx, []) if key in marks), None)
        if not mark:
            continue
        status = str(mark.get("status") or "").strip().lower()
        if not _is_gap_resource_mark_status(status):
            continue
        item["is_unlocked"] = True
        item["ui_unlocked"] = True
        item["ui_transfer_marked"] = True
        item["ui_transfer_status"] = status
        item["ui_transfer_updated_at"] = mark.get("updated_at", "")
        item["status"] = status
    return results


def _dedupe_results(results: list[dict]) -> list[dict]:
    seen: set[str] = set()
    unique: list[dict] = []
    for item in results:
        key = "|".join(
            str(item.get(k) or "")
            for k in ("enclosure", "page_url", "slug", "title", "name")
        ).strip("|")
        if not key:
            key = repr(sorted(item.items()))
        if key in seen:
            continue
        seen.add(key)
        unique.append(item)
    return unique


def _unique_keywords(values: list[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for value in values:
        text = str(value or "").strip()
        key = text.lower()
        if not text or key in seen:
            continue
        seen.add(key)
        result.append(text)
    return result


def _gap_display_labels(value: Any) -> list[str]:
    """Coerce MP's mixed label fields into the resolver's string list contract."""
    if isinstance(value, (list, tuple, set)):
        values = value
    elif value is None or value == "":
        values = []
    else:
        values = [value]
    labels: list[str] = []
    for item in values:
        label = str(item or "").strip()
        # MP sometimes emits a complete media synopsis as a "label"; it is
        # useful data in the raw payload but unusable as a compact UI chip.
        if label and len(label) <= 32 and "\n" not in label:
            labels.append(label)
    return labels


def _gap_moviepilot_match_score(item: dict) -> int:
    """Prefer an upstream score, otherwise score the verified target-episode match."""
    explicit = item.get("match_score")
    if explicit is not None and str(explicit).strip() != "":
        try:
            return max(0, min(100, round(float(explicit))))
        except (TypeError, ValueError):
            pass

    try:
        ratio = float(item.get("ui_episode_match_ratio") or 0)
    except (TypeError, ValueError):
        ratio = 0.0
    base_score = round(max(0.0, min(1.0, ratio)) * 100)
    identity_adjustment = _safe_int(item.get("ui_identity_score"), 0)
    return max(0, min(100, base_score + identity_adjustment))


def _decorate_gap_moviepilot_result(result: dict) -> dict:
    """Supply the UI contract used by the shared MP/HDHive resolver card."""
    item = dict(result)
    title = str(item.get("ui_title") or item.get("title") or item.get("name") or "").strip()
    site = str(item.get("ui_site") or item.get("site_name") or item.get("site") or "").strip()
    size = _safe_int(item.get("ui_size"), 0) or _gap_result_size_bytes(item)
    labels: list[str] = []
    for key in (
        "ui_labels",
        "labels",
        "resolution",
        "source_type",
        "video_encode",
        "audio_encode",
        "subtitle",
        "ui_identity_labels",
    ):
        labels.extend(_gap_display_labels(item.get(key)))

    item["is_hdhive"] = False
    item["ui_title"] = title or "未知资源"
    item["ui_site"] = site or "MoviePilot"
    item["ui_size"] = size
    item["ui_seeders"] = _safe_int(item.get("ui_seeders"), _safe_int(item.get("seeders"), 0))
    item["ui_labels"] = _unique_keywords(labels)
    item["ui_desc"] = str(item.get("ui_desc") or item.get("description") or "").strip()
    item["ui_resource"] = str(item.get("ui_resource") or item.get("source_type") or "").strip()
    item["ui_resolution"] = str(item.get("ui_resolution") or item.get("resolution") or "").strip()
    item["match_score"] = _gap_moviepilot_match_score(item)
    item["is_pack"] = str(item.get("ui_episode_match_kind") or "") in {"season_pack", "episode_pack"}
    if not isinstance(item.get("extracted_tags"), list):
        item["extracted_tags"] = []
    return item


def _decorate_gap_moviepilot_results(results: list[dict]) -> list[dict]:
    return [
        _decorate_gap_moviepilot_result(item)
        for item in results
        if isinstance(item, dict)
    ]


def _gap_moviepilot_search_cache_key(payload: GapSearchPayload) -> str:
    raw = payload.model_dump()
    raw["type"] = _normalise_gap_media_type(raw.get("type"))
    raw["series_name"] = str(raw.get("series_name") or "").strip()
    raw["episodes"] = sorted({
        _safe_int(episode, 0)
        for episode in (raw.get("episodes") or [])
        if _safe_int(episode, 0) > 0
    })
    raw["targets"] = sorted(
        (
            {
                "season": _safe_int(target.get("season"), 0),
                "episodes": sorted({
                    _safe_int(episode, 0)
                    for episode in (target.get("episodes") or [])
                    if _safe_int(episode, 0) > 0
                }),
                "season_missing": bool(target.get("season_missing")),
                "season_title": str(target.get("season_title") or "").strip(),
                "season_year": _safe_int(target.get("season_year"), 0),
            }
            for target in (raw.get("targets") or [])
            if isinstance(target, dict)
        ),
        key=lambda target: (
            target["season"],
            target["episodes"],
            target["season_title"],
        ),
    )
    serialized = json.dumps(raw, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    return f"gap-mp-v2:{digest}"


def _gap_moviepilot_cache_get(key: str) -> tuple[dict, float] | None:
    now = time.monotonic()
    entry = _GAP_MP_SEARCH_CACHE.get(key)
    if not entry:
        return None
    expires_at, cached_at, data = entry
    if expires_at <= now:
        _GAP_MP_SEARCH_CACHE.pop(key, None)
        return None
    _GAP_MP_SEARCH_CACHE.move_to_end(key)
    return copy.deepcopy(data), cached_at


def _gap_moviepilot_cache_put(key: str, data: dict) -> None:
    now = time.monotonic()
    cached = copy.deepcopy(data)
    cached["cache_hit"] = False
    cached["cache_age_seconds"] = 0
    _GAP_MP_SEARCH_CACHE[key] = (
        now + _GAP_MP_SEARCH_CACHE_TTL_SECONDS,
        time.time(),
        cached,
    )
    _GAP_MP_SEARCH_CACHE.move_to_end(key)
    while len(_GAP_MP_SEARCH_CACHE) > _GAP_MP_SEARCH_CACHE_MAX_ENTRIES:
        _GAP_MP_SEARCH_CACHE.popitem(last=False)

    for stale_key, lock in list(_GAP_MP_SEARCH_LOCKS.items()):
        if stale_key != key and not lock.locked():
            _GAP_MP_SEARCH_LOCKS.pop(stale_key, None)
        if len(_GAP_MP_SEARCH_LOCKS) <= _GAP_MP_SEARCH_CACHE_MAX_ENTRIES:
            break


async def _gap_moviepilot_cache_lock(key: str) -> asyncio.Lock:
    async with _GAP_MP_SEARCH_LOCKS_GUARD:
        lock = _GAP_MP_SEARCH_LOCKS.get(key)
        if lock is None:
            lock = asyncio.Lock()
            _GAP_MP_SEARCH_LOCKS[key] = lock
        return lock


def _gap_moviepilot_tv_results_visible(results: list[dict]) -> list[dict]:
    """Return only candidates that cover the target and match the media identity."""
    return [
        item
        for item in results
        if not item.get("ui_download_blocked")
        and not item.get("ui_identity_mismatch")
    ]


def _series_search_names(series_name: str, extra_names: list[str] | None = None) -> list[str]:
    name = series_name.strip()
    aliases = [name]
    aliases.extend(extra_names or [])
    normalized = _normalise_title(name)
    if any(token in normalized for token in ("宝可梦", "寶可夢", "精灵宝可梦", "神奇宝贝", "宠物小精灵", "pokemon", "pokémon", "pocket monsters")):
        aliases.extend(["宝可梦", "精灵宝可梦", "Pokémon", "Pokemon", "Pocket Monsters"])
    return _unique_keywords(aliases)


def _precise_year_search_enabled(library_name: str, year: Any) -> bool:
    if _safe_int(year, 0) <= 0:
        return False
    text = _normalise_title(library_name)
    if any(token in text for token in ("动漫", "动画", "国漫", "少儿")):
        return False
    return any(token in text for token in ("剧", "日韩", "欧美", "国产", "tv", "show"))


def _search_keywords(
    series_name: str,
    season: int,
    episodes: list[int],
    extra_names: list[str] | None = None,
    year: Any = "",
    library_name: str = "",
    prefer_primary_name: bool = False,
) -> list[str]:
    name = series_name.strip()
    if not name:
        return []
    names = _series_search_names(name, extra_names=extra_names)
    broad_names = _unique_keywords((extra_names or []) + [name] + [item for item in names if item != name])
    episodes = sorted({_safe_int(x, 0) for x in episodes if _safe_int(x, 0) > 0})
    keywords: list[str] = (
        [name] + list(extra_names or [])
        if prefer_primary_name
        else list(extra_names or [])
    )
    year_num = _safe_int(year, 0)
    use_precise_year = _precise_year_search_enabled(library_name, year_num)

    def add_precise_year_keywords(item_name: str, *suffixes: str):
        if not use_precise_year:
            return
        for suffix in suffixes:
            suffix_text = str(suffix or "").strip()
            if suffix_text:
                keywords.append(f"{item_name} {year_num} {suffix_text}")
                keywords.append(f"{item_name} {suffix_text} {year_num}")
            else:
                keywords.append(f"{item_name} {year_num}")

    if len(episodes) == 1:
        ep = episodes[0]
        if season == 0:
            for item_name in names:
                add_precise_year_keywords(item_name, f"S00E{ep:02d}", "S00", "特别篇")
                keywords.extend([
                    f"{item_name} S00E{ep:02d}",
                    f"{item_name} S00",
                    f"{item_name} 特别篇",
                    f"{item_name} SP",
                ])
            keywords.extend(broad_names)
            return _unique_keywords(keywords)
        for item_name in names:
            add_precise_year_keywords(item_name, f"S{season:02d}E{ep:02d}", f"S{season:02d}", f"第{season}季 第{ep}集")
            keywords.extend([
                f"{item_name} S{season:02d}E{ep:02d}",
                f"{item_name} S{season:02d}",
                f"{item_name} 第{season}季 第{ep}集",
            ])
        keywords.extend(broad_names)
        return _unique_keywords(keywords)
    if season == 0:
        for item_name in names:
            add_precise_year_keywords(item_name, "S00", "特别篇", "Specials")
            keywords.extend([
                f"{item_name} S00",
                f"{item_name} 特别篇",
                f"{item_name} Specials",
            ])
        keywords.extend(broad_names)
        return _unique_keywords(keywords)
    for item_name in names:
        add_precise_year_keywords(item_name, f"S{season:02d}", f"第{season}季")
        keywords.extend([
            f"{item_name} S{season:02d}",
            f"{item_name} 第{season}季",
        ])
    keywords.extend(broad_names)
    return _unique_keywords(keywords)


def _gap_identity_context(item: dict, payload: GapSearchPayload) -> dict:
    season_alias_query = str(item.get("ui_season_alias_query") or "").strip()
    season_alias_title = _clean_season_search_name(
        str(item.get("ui_season_title") or season_alias_query)
    )
    season_year = _safe_int(item.get("ui_season_year"), 0)
    target_year = season_year or (0 if season_alias_query else _safe_int(payload.year, 0))
    target_imdb = str(payload.imdb_id or "").strip().lower()
    result_imdb = str(item.get("imdbid") or item.get("imdb_id") or item.get("imdb") or "").strip().lower()
    title_text = _normalise_title(_result_match_text(item))
    result_year = _safe_int(item.get("year"), 0)
    alias_matched = bool(
        season_alias_title
        and _normalise_title(season_alias_title) in title_text
    )

    score = 0
    labels: list[str] = []
    mismatch = False
    if target_imdb and result_imdb:
        if target_imdb == result_imdb:
            score += 40
            labels.append("IMDb 匹配")
        else:
            score -= 60
            mismatch = True
            labels.append("IMDb 不符")
    if season_alias_query:
        score += 10
        labels.append("分季别名检索")
        if alias_matched:
            score += 20
            labels.append("分季别名匹配")
    if target_year > 0:
        title_has_year = str(target_year) in title_text
        if result_year == target_year or title_has_year:
            score += 20
            labels.append("年份匹配")
        elif result_year > 0 and result_year != target_year:
            score -= 20
            mismatch = True
            labels.append("年份不符")
    return {
        "score": score,
        "labels": labels,
        "mismatch": mismatch,
    }


def _apply_gap_identity_context(items: list[dict], payload: GapSearchPayload) -> list[dict]:
    for item in items:
        context = _gap_identity_context(item, payload)
        item["ui_identity_score"] = context["score"]
        item["ui_identity_labels"] = context["labels"]
        item["ui_identity_mismatch"] = context["mismatch"]
    return items


def _apply_target_season_year_context(
    result: dict,
    target_season: int,
    context: dict,
) -> dict:
    """Use the target season's premiere year for explicitly seasonal releases.

    MoviePilot commonly reports a season pack's year as the season premiere
    year (for example S02 2013), while the Emby series year is the first-season
    year (2012). Comparing the pack against the series year hides valid packs.
    """
    item = dict(result)
    target_season = _safe_int(target_season, 0)
    season_year = _safe_int(context.get("season_year"), 0)
    explicit_seasons = _explicit_title_seasons(_result_match_text(item))
    if target_season > 0 and target_season in explicit_seasons and season_year > 0:
        item["ui_season_year"] = season_year
        item["ui_target_season_hint"] = target_season
    return item


async def _gap_series_search_aliases(series_id: str, series_name: str) -> list[str]:
    """Return Emby-maintained alternate titles suitable for MoviePilot search."""
    series_id = str(series_id or "").strip()
    if not series_id:
        return []
    emby = EmbyClient()
    try:
        item = await asyncio.wait_for(
            emby.get_item(
                series_id,
                fields="Name,OriginalTitle,SortName,ProviderIds,ProductionYear",
            ),
            timeout=3.0,
        )
    except Exception as exc:
        logger.info("[Gaps] 读取 Emby 剧名别名失败: %s %s", series_id, exc)
        return []
    finally:
        await emby.close()

    aliases: list[str] = []
    base_key = _normalise_title(series_name)
    for field in ("OriginalTitle", "SortName", "Name"):
        value = str((item or {}).get(field) or "").strip()
        if value and _normalise_title(value) != base_key:
            aliases.append(value)
    return _unique_keywords(aliases)


def _clean_season_search_name(season_name: str) -> str:
    raw = str(season_name or "").strip()
    if not raw or raw in {"整季", "整季缺失", "未知季"}:
        return ""
    cleaned = re.sub(r"第\s*[零〇一二两三四五六七八九十\d]+\s*季", " ", raw, flags=re.I)
    cleaned = re.sub(r"\b(?:season|series)\s*\d+\b", " ", cleaned, flags=re.I)
    cleaned = re.sub(r"\b(?:19|20)\d{2}\b", " ", cleaned)
    cleaned = re.sub(r"[（()）\[\]【】]", " ", cleaned)
    cleaned = re.sub(r"^[\s:：·._-]+|[\s:：·._-]+$", "", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if cleaned.isdigit():
        return ""
    if re.fullmatch(r"(?:s\s*0?\d+|season\s*\d+|第?\s*\d+\s*季)", cleaned, re.I):
        return ""
    return cleaned


def _season_aliases_from_name(series_name: str, season_name: str) -> list[str]:
    normalized = _normalise_title(f"{series_name} {season_name}")
    cleaned = _clean_season_search_name(season_name)
    aliases: list[str] = []
    if cleaned and _normalise_title(cleaned) != _normalise_title(series_name):
        aliases.extend([cleaned, f"{series_name} {cleaned}"])
    is_pokemon = any(token in normalized for token in ("宝可梦", "寶可夢", "精灵宝可梦", "神奇宝贝", "宠物小精灵", "pokemon", "pokémon", "pocket monsters"))
    if is_pokemon and any(token in normalized for token in ("钻石", "鑽石", "珍珠", "神奥", "神奧")):
        aliases.extend(["宝可梦 钻石与珍珠", "精灵宝可梦 钻石与珍珠", "Pokemon Diamond and Pearl", "Pokémon Diamond and Pearl", "Pokemon DP"])
    if is_pokemon and "旅途" in normalized:
        aliases.extend(["宝可梦 旅途", "Pokemon Journeys", "Pokémon Journeys", "Pocket Monsters 2019"])
    return _unique_keywords(aliases)


def _season_direct_search_names(series_name: str, season_name: str, season: int, season_year: int = 0) -> list[str]:
    cleaned = _clean_season_search_name(season_name)
    if not cleaned or _normalise_title(cleaned) == _normalise_title(series_name):
        return []
    file_season = 1 if _safe_int(season, 0) > 1 else max(1, _safe_int(season, 1))
    marker = f"S{file_season:02d}"
    names: list[str] = []
    if season_year > 0:
        names.extend([
            f"{cleaned} {season_year} {marker}",
            f"{cleaned} {marker} {season_year}",
            f"{cleaned} {season_year}",
        ])
    names.extend([f"{cleaned} {marker}", cleaned])
    return _unique_keywords(names)


def _gap_hdhive_season_alias_queries(
    series_name: str,
    targets: list[dict],
    limit: int = 4,
) -> list[dict]:
    """返回可独立检索的分季剧名，供影巢按 TMDB 片名解析使用。"""
    aliases: list[dict] = []
    seen: set[tuple[int, str]] = set()
    series_key = _normalise_title(series_name)
    for target in targets or []:
        if not isinstance(target, dict):
            continue
        target_season = _safe_int(target.get("season"), 0)
        if target_season <= 0:
            continue
        season_title = _clean_season_search_name(target.get("season_title"))
        title_key = _normalise_title(season_title)
        if not title_key or title_key == series_key:
            continue
        key = (target_season, title_key)
        if key in seen:
            continue
        seen.add(key)
        aliases.append({
            "season": target_season,
            "title": season_title,
            "season_year": _safe_int(target.get("season_year"), 0),
        })
        if len(aliases) >= max(1, limit):
            break
    return aliases


async def _gap_season_search_context(
    mp: MoviePilotClient,
    series_id: str,
    series_name: str,
    tmdb_id: int | str,
    season: int,
    target: dict | None = None,
) -> dict:
    target_season = _safe_int(season, 0)
    if target_season <= 0:
        return {"search_names": [], "direct_keywords": [], "season_title": "", "season_year": 0}

    season_names: list[str] = []
    target = target or {}
    target_title = str(target.get("season_title") or "").strip()
    if _clean_season_search_name(target_title):
        season_names.append(target_title)
    season_year = _safe_int(target.get("season_year"), 0)

    if not season_names and _safe_int(tmdb_id, 0) > 0 and mp.is_configured:
        try:
            seasons = await asyncio.wait_for(mp.get_tmdb_seasons(tmdb_id), timeout=3.0)
            season_info = next(
                (
                    item for item in seasons
                    if _safe_int(item.get("season_number") or item.get("season"), -1) == target_season
                ),
                {},
            )
            for field in ("name", "title", "original_name", "original_title"):
                value = str(season_info.get(field) or "").strip()
                if _clean_season_search_name(value):
                    season_names.append(value)
            if season_year <= 0:
                season_year = _safe_int(_tmdb_season_air_date(season_info)[:4], 0)
        except Exception as e:
            logger.info("[Gaps] 读取 TMDB 分季标题失败: tmdb=%s S%02d %s", tmdb_id, target_season, e)

    if not season_names and series_id:
        emby = EmbyClient()
        try:
            data = await emby._get(
                f"/Shows/{series_id}/Seasons",
                {"Fields": "IndexNumber,SortName,OriginalTitle,PremiereDate"},
            )
            items = data.get("Items", []) if isinstance(data, dict) else []
            season_info = next(
                (item for item in items if _safe_int(item.get("IndexNumber"), -1) == target_season),
                {},
            )
            for field in ("Name", "OriginalTitle", "SortName"):
                value = str(season_info.get(field) or "").strip()
                if _clean_season_search_name(value):
                    season_names.append(value)
            if season_year <= 0:
                season_year = _safe_int(str(season_info.get("PremiereDate") or "")[:4], 0)
        except Exception as e:
            logger.warning("[Gaps] 读取 Emby 季别名失败: %s", e)
        finally:
            await emby.close()

    search_names: list[str] = []
    direct_keywords: list[str] = []
    season_title = ""
    for season_name in _unique_keywords(season_names):
        cleaned = _clean_season_search_name(season_name)
        if not cleaned or _normalise_title(cleaned) == _normalise_title(series_name):
            continue
        if not season_title:
            season_title = cleaned
        direct_keywords.extend(_season_direct_search_names(series_name, season_name, target_season, season_year))
        search_names.extend(_season_aliases_from_name(series_name, season_name))
    direct_keywords = _unique_keywords(direct_keywords)
    search_names = _unique_keywords(direct_keywords + search_names)
    return {
        "search_names": search_names,
        "direct_keywords": direct_keywords,
        "season_title": season_title,
        "season_year": season_year,
    }


def _apply_season_search_hint(result: dict, target_season: int, context: dict, keyword: str) -> dict:
    """将独立分季标题检索到的 S01 安全映射回 TMDB 目标季。"""
    item = dict(result)
    target_year = _safe_int(context.get("season_year"), 0)
    result_year = _safe_int(item.get("year"), 0)
    if result_year <= 0:
        year_match = re.search(r"(?<!\d)((?:19|20)\d{2})(?!\d)", _result_match_text(item))
        result_year = _safe_int(year_match.group(1), 0) if year_match else 0
    if target_year > 0 and result_year > 0 and target_year != result_year:
        return item
    explicit_seasons = _explicit_title_seasons(_result_match_text(item))
    if explicit_seasons and target_season not in explicit_seasons and 1 not in explicit_seasons:
        return item
    file_season = target_season if target_season in explicit_seasons else 1
    item["ui_target_season_hint"] = target_season
    item["ui_file_season_hint"] = file_season
    item["ui_season_title"] = str(context.get("season_title") or "")
    item["ui_season_year"] = _safe_int(context.get("season_year"), 0)
    item["ui_season_search_keyword"] = keyword
    return item


def _apply_hdhive_season_alias_hint(result: dict, context: dict, keyword: str) -> dict:
    """把分季独立剧名的 S01 资源映射回母剧目标季。"""
    item = dict(result)
    target_season = _safe_int(context.get("season"), 0)
    if target_season <= 0:
        return item
    explicit_seasons = _explicit_title_seasons(_result_match_text(item))
    allowed_seasons = {target_season, 1}
    if explicit_seasons and not explicit_seasons.intersection(allowed_seasons):
        return item
    file_season = target_season if target_season in explicit_seasons else 1
    item["ui_target_season_hint"] = target_season
    item["ui_file_season_hint"] = file_season
    item["ui_season_title"] = str(context.get("title") or "")
    item["ui_season_alias_query"] = keyword
    item["ui_season_year"] = _safe_int(context.get("season_year"), 0)
    return item


def _apply_gap_download_season_alias_context(
    result: dict,
    series_name: str,
    targets: list[dict],
) -> dict:
    """Recover alias season hints at download time from server-side targets.

    Search responses carry these hints for the UI, but download requests may
    come from an older open page or a client that omitted derived fields.
    Reconstructing the independent-season mapping here keeps validation tied
    to the provider's file season (for example library S02 stored as S01).
    """
    item = dict(result or {})
    if str(item.get("ui_season_alias_query") or "").strip():
        return item

    title_text = _normalise_title(_result_match_text(item))
    matching_aliases = []
    for alias in _gap_hdhive_season_alias_queries(series_name, targets):
        alias_title = _normalise_title(alias.get("title"))
        if alias_title and alias_title in title_text:
            matching_aliases.append(alias)
    if len(matching_aliases) != 1:
        return item

    alias = matching_aliases[0]
    return _apply_hdhive_season_alias_hint(
        item,
        alias,
        str(alias.get("title") or ""),
    )



async def _full_series_search_targets(
    mp: MoviePilotClient | None,
    series_id: str,
    series_name: str,
    tmdb_id: int | str,
    fallback_season: int = 1,
) -> list[dict]:
    """全集重下需要覆盖所有已知季，不能只搜 S01。"""
    seasons: set[int] = set()

    # 1) TMDB 权威季列表
    if mp is not None:
        try:
            season_map = await _fetch_expected_season_map(
                mp,
                {"Id": series_id, "Name": series_name, "ProviderIds": {"Tmdb": str(tmdb_id or "")}},
                timeout=3.0,
            )
            seasons.update(num for num in season_map if num > 0)
        except Exception as e:
            logger.info("[Gaps] 全集重下读取 TMDB 季列表失败: %s tmdb=%s %s", series_name, tmdb_id, e)

    # 2) Emby 本地季列表兜底
    if series_id:
        emby = EmbyClient()
        try:
            data = await emby._get(
                f"/Shows/{series_id}/Seasons",
                {"Fields": "IndexNumber,Name,Path"},
            )
            items = data.get("Items", []) if isinstance(data, dict) else []
            for item in items:
                num = _safe_int(item.get("IndexNumber"), -1)
                if num > 0:
                    seasons.add(num)
        except Exception as e:
            logger.info("[Gaps] 全集重下读取 Emby 季列表失败: %s %s", series_id, e)
        finally:
            await emby.close()

    if not seasons:
        seasons.add(max(1, _safe_int(fallback_season, 1)))

    return [
        {"season": season, "episodes": [], "season_missing": True}
        for season in sorted(seasons)
    ]


async def _search_gap_moviepilot_uncached(payload: GapSearchPayload):
    media_type = _normalise_gap_media_type(payload.type)
    if media_type == "movie":
        keyword = str(payload.series_name or "").strip()
        if not keyword:
            return _error("缺少电影名称", {"genes": [], "results": []})
        mp = MoviePilotClient()
        try:
            raw_results = await mp.search(keyword, media_type="movie")
            annotated = [
                _annotate_hdhive_movie_result(item)
                for item in _dedupe_results(raw_results)
                if isinstance(item, dict)
            ]
            _apply_gap_identity_context(annotated, payload)
            annotated.sort(
                key=lambda item: (
                    -_safe_int(item.get("seeders"), 0),
                    -_safe_int(item.get("size"), 0),
                    str(item.get("title") or item.get("name") or ""),
                )
            )
            try:
                annotated = await mp.annotate_downloader_statuses(annotated[:80])
                annotated = await _apply_gap_download_bindings(annotated)
            except Exception:
                logger.exception("[Gaps] 读取电影 MoviePilot 下载器状态失败")
            return _success(
                {
                    "genes": [{"keyword": keyword, "count": len(raw_results)}],
                    "results": _decorate_gap_moviepilot_results(annotated[:80]),
                    "errors": [],
                }
            )
        except RuntimeError as e:
            return _error(str(e), {"genes": [], "results": []})
        finally:
            await mp.close()

    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    full_series = bool(payload.full_series)
    if not targets and not full_series:
        return _error("缺少待补集数", {"genes": [], "results": []})
    if targets and not full_series:
        targets, limit_message = await _limit_gap_targets_by_tmdb(payload.tmdb_id, targets)
        if limit_message and not targets:
            return _success({"genes": [], "results": [], "errors": [], "target_limit": limit_message}, limit_message)

    mp = MoviePilotClient()
    genes: list[dict] = []
    merged: list[dict] = []
    errors: list[str] = []
    searched_keywords: set[str] = set()
    try:
        series_search_aliases = await _gap_series_search_aliases(
            str(payload.series_id or ""),
            payload.series_name,
        )
        if full_series and not targets:
            # 全集重下：按整剧各季分别检索，避免只命中 S01
            search_targets = await _full_series_search_targets(
                mp,
                str(payload.series_id or ""),
                payload.series_name,
                payload.tmdb_id,
                fallback_season=_safe_int(payload.season, 1) or 1,
            )
        else:
            search_targets = targets or [{"season": _safe_int(payload.season, 1) or 1, "episodes": []}]
        for target in search_targets:
            target_season = _safe_int(target.get("season"), 0)
            target_episodes = target.get("episodes") or []
            season_context = await _gap_season_search_context(
                mp,
                str(payload.series_id or ""),
                payload.series_name,
                payload.tmdb_id,
                target_season,
                target,
            )
            season_aliases = season_context.get("search_names") or []
            direct_keyword_keys = {
                str(keyword or "").strip().lower()
                for keyword in (season_context.get("direct_keywords") or [])
                if str(keyword or "").strip()
            }
            primary_name = (
                series_search_aliases[0]
                if series_search_aliases
                else payload.series_name
            )
            extra_names = _unique_keywords(
                [payload.series_name]
                + series_search_aliases[1:]
                + list(season_aliases)
            )
            target_start = len(merged)
            for keyword in _search_keywords(
                primary_name,
                target_season,
                target_episodes,
                extra_names=extra_names,
                year=season_context.get("season_year") or payload.year,
                library_name=payload.library_name,
                prefer_primary_name=True,
            ):
                keyword_key = keyword.lower()
                if keyword_key in searched_keywords:
                    continue
                searched_keywords.add(keyword_key)
                try:
                    results = await mp.search(keyword, media_type="tv")
                    results = [
                        _apply_target_season_year_context(
                            item,
                            target_season,
                            season_context,
                        )
                        for item in results
                    ]
                    if keyword_key in direct_keyword_keys:
                        results = [
                            _apply_season_search_hint(item, target_season, season_context, keyword)
                            for item in results
                        ]
                    genes.append({
                        "season": target_season,
                        "episodes": target_episodes,
                        "keyword": keyword,
                        "count": len(results),
                        "season_title": season_context.get("season_title") or "",
                    })
                    merged.extend(results)
                    if full_series:
                        if len(merged) - target_start >= 120:
                            break
                        continue
                    if any(
                        _annotate_gap_match(item, target_season, target_episodes, series_name=payload.series_name).get("ui_episode_match_kind") != "none"
                        for item in results
                    ):
                        break
                    if len(merged) - target_start >= 120:
                        break
                except RuntimeError as e:
                    errors.append(str(e))
                    break
                except Exception as e:
                    errors.append(f"{keyword}: {e}")
        if full_series:
            # 全集重下同时接受：整剧合集 + 各季完整整季包
            annotate_targets = targets or search_targets
            annotated = [
                _choose_full_series_gap_result(
                    item,
                    annotate_targets,
                    assume_first_season_when_ambiguous=bool(payload.tmdb_id or payload.series_id),
                    series_name=payload.series_name,
                )
                for item in _dedupe_results(merged)
            ]
        else:
            annotated = [
                _annotate_gap_match_for_targets(item, targets, series_name=payload.series_name)
                for item in _dedupe_results(merged)
            ]
        _apply_gap_identity_context(annotated, payload)
        for item in annotated:
            match_kind = item.get("ui_episode_match_kind")
            if full_series:
                if match_kind not in {"full_series", "season_pack", "episode_pack"}:
                    item["ui_download_blocked"] = True
                    item["ui_download_block_reason"] = item.get("ui_download_block_reason") or "非整季/全集资源，全集重下不会提交"
                else:
                    item["ui_download_mode"] = "normal"
                    item.pop("ui_download_blocked", None)
                    item.pop("ui_download_block_reason", None)
            elif _is_season_only_gap_match(item, targets):
                item["ui_download_mode"] = "normal"
                item["ui_download_hint"] = "整季缺失将直接提交 MoviePilot 下载"
            elif match_kind in {"season_pack", "episode_pack"}:
                item["ui_download_mode"] = "split"
                item["ui_download_hint"] = "将提交 MoviePilot 后按文件列表只选择缺失集数"
            elif match_kind == "episode":
                item["ui_download_mode"] = "normal"
            else:
                item["ui_download_blocked"] = True
                item["ui_download_block_reason"] = "该资源没有命中当前缺失集数，缺集管理不会自动下载"
        kind_rank = {"full_series": 0, "season_pack": 1, "episode_pack": 2, "episode": 3, "none": 9}
        annotated.sort(
            key=lambda x: (
                1 if x.get("ui_download_blocked") else 0,
                kind_rank.get(str(x.get("ui_episode_match_kind") or "none"), 8),
                -_safe_int(x.get("seeders"), 0),
                -float(x.get("ui_episode_match_ratio") or 0),
                -_safe_int(x.get("ui_identity_score"), 0),
                1 if x.get("ui_identity_mismatch") else 0,
                -_safe_int(x.get("size"), 0),
            )
        )
        if errors and not annotated:
            return _error("; ".join(errors), {"genes": genes, "results": []})
        # This is an automatic gap-fill workflow, not a broad MP browse view.
        # Hide candidates that miss the requested episodes and TV releases tied
        # to a different year/identity (for example the 2024 live-action show
        # that shares the Chinese alias 武庚纪 with the 2016 anime).
        top_results = _gap_moviepilot_tv_results_visible(annotated)[:80]
        try:
            top_results = await mp.annotate_downloader_statuses(top_results)
            top_results = await _apply_gap_download_bindings(top_results)
        except Exception:
            logger.exception("[Gaps] 读取 MoviePilot 下载器状态失败")
        return _success(
            {
                "genes": genes,
                "results": _decorate_gap_moviepilot_results(top_results),
                "errors": errors,
            }
        )
    finally:
        await mp.close()


@router.post("/search_mp")
async def search_gap_moviepilot(payload: GapSearchPayload):
    cache_key = _gap_moviepilot_search_cache_key(payload)
    cached = _gap_moviepilot_cache_get(cache_key)
    if cached is not None:
        data, cached_at = cached
        data["cache_hit"] = True
        data["cached_at"] = datetime.fromtimestamp(cached_at).isoformat(timespec="seconds")
        data["cache_age_seconds"] = max(0, round(time.time() - cached_at, 3))
        return _success(data)

    lock = await _gap_moviepilot_cache_lock(cache_key)
    async with lock:
        cached = _gap_moviepilot_cache_get(cache_key)
        if cached is not None:
            data, cached_at = cached
            data["cache_hit"] = True
            data["cached_at"] = datetime.fromtimestamp(cached_at).isoformat(timespec="seconds")
            data["cache_age_seconds"] = max(0, round(time.time() - cached_at, 3))
            return _success(data)

        response = await _search_gap_moviepilot_uncached(payload)
        data = response.get("data") if isinstance(response, dict) else None
        if isinstance(response, dict) and response.get("status") == "success" and isinstance(data, dict):
            _gap_moviepilot_cache_put(cache_key, data)
            data["cache_hit"] = False
            data["cache_age_seconds"] = 0
        return response


@router.post("/download_status")
async def gap_moviepilot_download_status(payload: GapDownloadStatusPayload):
    mp = MoviePilotClient()
    try:
        results = await mp.annotate_downloader_statuses(payload.results[:80])
        results = await _apply_gap_download_bindings(results)
        return _success({"results": _decorate_gap_moviepilot_results(results)})
    except Exception as e:
        logger.exception("[Gaps] MoviePilot 下载状态读取异常")
        return _error(f"下载状态读取异常: {e}", {"results": payload.results})
    finally:
        await mp.close()


def _normalise_gap_hdhive_pan_type(value: Any) -> str:
    text = str(value or "").strip().lower()
    if text in {"115", "channel_115", "115网盘"}:
        return "115"
    if text in {"quark", "channel_quark", "夸克", "夸克网盘", "pan.quark.cn"}:
        return "quark"
    if text in {"ed2k", "magnet"}:
        return "ed2k"
    if "pan.quark.cn" in text:
        return "quark"
    if "115.com" in text or "115cdn.com" in text:
        return "115"
    if text.startswith("ed2k://") or text.startswith("magnet:?"):
        return "ed2k"
    return text


def _gap_hdhive_result_pan_type(result: dict | None) -> str:
    item = result if isinstance(result, dict) else {}
    raw = item.get("_raw")
    hdhive_info = item.get("hdhive_info")
    for candidate in (item, raw, hdhive_info):
        if not isinstance(candidate, dict):
            continue
        for key in ("pan_type", "drive_type", "resource_kind"):
            pan_type = _normalise_gap_hdhive_pan_type(candidate.get(key))
            if pan_type in {"115", "quark", "ed2k"}:
                return pan_type
        for key in ("resource_url", "page_url", "url"):
            pan_type = _normalise_gap_hdhive_pan_type(candidate.get(key))
            if pan_type in {"115", "quark", "ed2k"}:
                return pan_type
    return ""


def _is_gap_hdhive_quark_result(result: dict | None) -> bool:
    return _gap_hdhive_result_pan_type(result) == "quark"


def _extract_gap_quark_share_link(unlock_result: dict | None) -> tuple[str, str]:
    """Return a validated Quark share URL with its access code embedded."""
    unlock = unlock_result if isinstance(unlock_result, dict) else {}
    data = unlock.get("data")
    if not isinstance(data, dict):
        data = unlock
    full_url = str(data.get("full_url") or data.get("url") or "").strip()
    if not full_url:
        raise ValueError("影巢解锁结果没有夸克分享链接")
    parsed = urlparse(full_url)
    host = str(parsed.hostname or "").lower()
    if parsed.scheme != "https" or host not in {"pan.quark.cn", "www.pan.quark.cn"}:
        raise ValueError("影巢返回的分享链接不是有效的夸克链接")
    if not re.fullmatch(r"/s/[A-Za-z0-9_-]+/?", parsed.path):
        raise ValueError("夸克分享链接格式无法识别")
    code = str(
        data.get("access_code")
        or data.get("receive_code")
        or data.get("password")
        or (parse_qs(parsed.query).get("pwd") or [""])[0]
        or (parse_qs(parsed.query).get("password") or [""])[0]
    ).strip()
    if code and not re.fullmatch(r"[A-Za-z0-9]{1,32}", code):
        raise ValueError("夸克分享提取码格式异常")
    query = [
        (key, value)
        for key, value in parse_qsl(parsed.query, keep_blank_values=True)
        if key.lower() not in {"pwd", "password"}
    ]
    if code:
        query.append(("pwd", code))
    normalized = urlunparse((
        parsed.scheme,
        parsed.netloc,
        parsed.path,
        parsed.params,
        urlencode(query),
        "",
    ))
    return normalized, code


async def _refresh_gap_hdhive_quark_resource(
    hd,
    payload: GapDownloadPayload,
    result: dict,
) -> dict | None:
    slug = str(payload.slug or result.get("slug") or result.get("hdhive_slug") or "").strip()
    if not slug:
        return None
    alias = str(result.get("ui_season_alias_query") or "").strip()
    queries: list[dict] = []
    for keyword, tmdb_id in (
        (payload.series_name, payload.tmdb_id),
        (alias, 0),
    ):
        query = {
            "keyword": str(keyword or "").strip(),
            "tmdb_id": _safe_int(tmdb_id, 0),
            "emby_item_id": "",
            "media_type": _normalise_gap_media_type(payload.type),
            "year": payload.result.get("year") or 0,
        }
        if query not in queries and (query["keyword"] or query["tmdb_id"]):
            queries.append(query)
    for query in queries:
        try:
            rows = await hd.search(**query)
        except Exception:
            continue
        for row in rows if isinstance(rows, list) else []:
            if not isinstance(row, dict):
                continue
            row_slugs = {
                str(row.get("slug") or "").strip(),
                str(row.get("hdhive_slug") or "").strip(),
            }
            if slug in row_slugs:
                return row
    return None


async def _unlock_gap_hdhive_quark_link(
    hd,
    payload: GapDownloadPayload,
    result: dict,
) -> dict:
    """Quote, unlock, and return a Quark share without attempting 115 transfer."""
    if result.get("ui_identity_mismatch") is True and not payload.force_mismatch:
        return _error("该夸克资源与当前剧集身份不一致，已拦截解锁")
    fresh = await _refresh_gap_hdhive_quark_resource(hd, payload, result)
    if not isinstance(fresh, dict):
        return {
            "status": "error",
            "message": "未能重新读取该夸克资源，请刷新资源列表后重试",
            "retry_safe": True,
            "data": {"pan_type": "quark"},
        }
    if _gap_hdhive_result_pan_type(fresh) != "quark":
        return _error("该资源的网盘类型已变化，请刷新资源列表后重试")

    slug = str(fresh.get("slug") or fresh.get("hdhive_slug") or result.get("slug") or "").strip()
    title = str(fresh.get("title") or fresh.get("name") or result.get("title") or result.get("ui_title") or "").strip()
    unlocked = fresh.get("is_unlocked") is True
    points_value = fresh.get("unlock_points")
    points = 0
    if not unlocked:
        if points_value is None or isinstance(points_value, bool):
            return _error("影巢未返回明确的夸克资源解锁积分，已停止解锁")
        try:
            points = int(points_value)
        except (TypeError, ValueError):
            return _error("影巢夸克资源解锁积分格式异常，已停止解锁")
        if points < 0:
            return _error("影巢夸克资源解锁积分格式异常，已停止解锁")
        if not payload.allow_unlock_for_preview or payload.max_unlock_points is None or points > payload.max_unlock_points:
            return {
                "status": "unlock_confirmation_required",
                "message": "该夸克资源尚未解锁，需要确认积分后自动复制分享链接",
                "retry_safe": True,
                "data": {
                    "slug": slug,
                    "title": title,
                    "unlock_points": points,
                    "pan_type": "quark",
                    "identity_warning": "该资源没有 115 分享，将改为解锁并复制夸克分享链接",
                },
            }

    unlock_result = await hd.unlock(slug)
    if not isinstance(unlock_result, dict):
        return _error("影巢解锁夸克资源无响应")
    if unlock_result.get("success") is False:
        return _error(str(unlock_result.get("message") or "影巢夸克资源解锁失败"))
    try:
        share_url, access_code = _extract_gap_quark_share_link(unlock_result)
    except ValueError as exc:
        return _error(str(exc))
    return _success(
        {
            "slug": slug,
            "title": title,
            "pan_type": "quark",
            "share_provider": "夸克",
            "share_url": share_url,
            "access_code": access_code,
            "link_ready": True,
            "auto_copy": True,
            "unlock_points": points,
        },
        "影巢已取得夸克分享链接，正在自动复制",
    )


async def _search_gap_hdhive_data(payload: GapSearchPayload) -> tuple[dict, str]:
    hd = HDHiveClient()
    try:
        media_type = _normalise_gap_media_type(payload.type)
        tmdb_id = _safe_int(payload.tmdb_id, 0)
        expected_episode_count = _safe_int(payload.expected_episode_count, 0)
        targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
        full_series = bool(payload.full_series)
        if media_type == "tv" and not targets and not full_series:
            raise ValueError("缺少待补集数")
        if media_type == "tv" and targets and not full_series:
            targets, limit_message = await _limit_gap_targets_by_tmdb(tmdb_id, targets)
            if limit_message and not targets:
                return {"results": [], "target_limit": limit_message}, limit_message
        results = await hd.search(
            keyword=payload.series_name,
            tmdb_id=tmdb_id,
            emby_item_id=payload.series_id,
            media_type=media_type,
            year=payload.year,
        )
        # Emby/TMDB 的条目编号有时与影巢的规范剧目编号不同。
        # 带编号检索为空时，回退到标题解析；不要继续传入 Emby ID，
        # 否则官方客户端会再次解析回同一个无结果的编号。
        if not results and tmdb_id and str(payload.series_name or '').strip() and (media_type != "movie" or _safe_int(payload.year, 0) > 0):
            logger.info(
                "[Gaps] 影巢 TMDB %s 无结果，按标题回退检索：%s",
                tmdb_id,
                payload.series_name,
            )
            results = await hd.search(
                keyword=payload.series_name,
                tmdb_id=0,
                emby_item_id="",
                media_type=media_type,
                year=payload.year,
            )
        if media_type == "tv" and not full_series:
            # 有些“季”在 TMDB 中是独立剧集（例如《地下交通站》S02
            # 为《二号交通站》），母剧 TMDB ID 只能搜到 S01。此时按
            # 分季剧名让影巢通过 TMDB 重新解析，再映射回母剧目标季。
            for query in _gap_hdhive_season_alias_queries(payload.series_name, targets):
                try:
                    alias_results = await hd.search(
                        keyword=query["title"],
                        tmdb_id=0,
                        emby_item_id="",
                        media_type=media_type,
                        year=query.get("season_year") or 0,
                    )
                except Exception as e:
                    logger.warning(
                        "[Gaps] 影巢分季别名检索失败: %s S%02d %s %s",
                        payload.series_name,
                        query["season"],
                        query["title"],
                        e,
                    )
                    continue
                hinted = [
                    _apply_hdhive_season_alias_hint(item, query, query["title"])
                    for item in alias_results
                    if isinstance(item, dict)
                ]
                results = _dedupe_results(hinted + results)
        if media_type == "movie":
            # 电影资源不带季集标记，也不应经过“完整整季”过滤器。
            annotated = [_annotate_hdhive_movie_result(item) for item in _dedupe_results(results)]
            filtered_out = 0
        else:
            if full_series:
                annotate_targets = targets or await _full_series_search_targets(
                    None,
                    str(payload.series_id or ""),
                    payload.series_name,
                    payload.tmdb_id,
                    fallback_season=_safe_int(payload.season, 1) or 1,
                )
                annotated = [
                    _choose_full_series_gap_result(
                        item,
                        annotate_targets,
                        assume_first_season_when_ambiguous=bool(tmdb_id or payload.series_id),
                        series_name=payload.series_name,
                    )
                    for item in _dedupe_results(results)
                ]
            else:
                annotated = [
                    _annotate_gap_match_for_targets(
                        item,
                        targets,
                        assume_first_season_when_ambiguous=bool(tmdb_id or payload.series_id),
                        series_name=payload.series_name,
                    )
                    for item in _dedupe_results(results)
                ]
            # 缺集影巢搜索优先保留完整整季/全集资源。若没有 115/ED2K，
            # 仅存在与缺口有交集的夸克多集包时，保留该包并明确标记为
            # 部分覆盖；115 的残缺包仍过滤，避免误当作完整补齐。
            complete_results = [
                item
                for item in annotated
                if _is_complete_season_gap_hdhive_result(item, full_series=full_series)
            ]
            selected_results = complete_results
            raw_pan_types = {
                pan_type
                for item in annotated
                if (pan_type := _gap_hdhive_result_pan_type(item))
            }
            if (
                not complete_results
                and "quark" in raw_pan_types
                and not raw_pan_types.intersection({"115", "ed2k"})
            ):
                selected_results = []
                for item in annotated:
                    if _gap_hdhive_result_pan_type(item) != "quark":
                        continue
                    try:
                        match_ratio = float(item.get("ui_episode_match_ratio") or 0)
                    except (TypeError, ValueError):
                        continue
                    match_ratio = max(0.0, min(1.0, match_ratio))
                    if match_ratio <= 0:
                        continue
                    partial = dict(item)
                    partial["ui_partial_quark_fallback"] = True
                    partial["ui_partial_quark_warning"] = (
                        f"仅有部分夸克资源，覆盖当前缺口的 {round(match_ratio * 100)}%"
                    )
                    selected_results.append(partial)
            filtered_out = max(0, len(annotated) - len(selected_results))
            annotated = selected_results
        pan_types = {
            pan_type
            for item in annotated
            if (pan_type := _gap_hdhive_result_pan_type(item))
        }
        has_transferable_cloud = bool(pan_types.intersection({"115", "ed2k"}))
        quark_fallback = "quark" in pan_types and not has_transferable_cloud
        if has_transferable_cloud:
            annotated = [
                item
                for item in annotated
                if not _is_gap_hdhive_quark_result(item)
            ]
            pan_types.discard("quark")
        _apply_gap_identity_context(annotated, payload)
        annotated = await _apply_gap_transfer_marks(annotated)
        for item in annotated:
            item["ui_size_bytes"] = _gap_result_size_bytes(item)
            item["ui_is_official"] = _is_official_gap_resource(item)
        annotated.sort(
            key=lambda x: (
                -float(x.get("ui_episode_match_ratio") or 0),
                -_safe_int(x.get("ui_identity_score"), 0),
                1 if x.get("ui_identity_mismatch") else 0,
                _gap_auto_fill_candidate_key(x, expected_episode_count),
            )
        )
        message = ""
        if not annotated:
            message = "影巢暂无电影资源" if media_type == "movie" else "影巢暂无完整整季资源"
            if media_type == "movie" and _safe_int(payload.year, 0) > 0:
                message = f"未找到《{payload.series_name}》（{payload.year}）的影巢资源，未采用其他年份的同名资源"
        elif quark_fallback:
            partial_quark = any(item.get("ui_partial_quark_fallback") is True for item in annotated)
            message = (
                "未发现 115 资源，仅有部分匹配的夸克分享；预览确认覆盖范围后可解锁并复制链接"
                if partial_quark
                else "未发现 115 资源，已切换到夸克分享；预览后解锁会自动复制分享链接"
            )
        elif filtered_out:
            message = f"已过滤 {filtered_out} 条非完整整季资源"
        return {
            "results": annotated[:80],
            "filtered_out": filtered_out,
            "quark_fallback": quark_fallback,
            "pan_types": sorted(pan_types),
        }, message
    finally:
        await hd.close()


@router.post("/search_hdhive")
async def search_gap_hdhive(payload: GapSearchPayload):
    try:
        data, message = await _search_gap_hdhive_data(payload)
        return _success(data, message)
    except (RuntimeError, ValueError) as e:
        return _error(str(e), {"results": []})
    except Exception as e:
        return _error(f"影巢搜索异常: {e}", {"results": []})


@router.post("/hdhive_file_preview")
async def preview_gap_hdhive_files(payload: GapHDHiveFilePreviewPayload):
    """读取官方影巢资源文件清单；该接口不会触发解锁、扣积分或转存。"""
    slug = str(payload.slug or "").strip()
    is_quark = _normalise_gap_hdhive_pan_type(payload.pan_type) == "quark"
    if not re.fullmatch(r"[A-Za-z0-9_-]{8,128}", slug):
        return _error("资源标识无效")
    if payload.is_ed2k or str(payload.pan_type or "").strip().lower() == "ed2k":
        return _success({
            "files": [],
            "file_count": 0,
            "returned_count": 0,
            "truncated": False,
            "preview_available": False,
            "preview_reason": "ed2k_offline_resource",
            "preview_source": "ed2k_offline",
            "preview_source_label": "ED2K 离线资源",
            "identity_warning": "ED2K/磁力链接资源，115 无法免解锁预览文件；转存时将提交 115 离线下载",
        })

    from overlay import hdhive_cms_gateway
    if hdhive_cms_gateway.owner_enabled():
        from overlay.hdhive_readonly_preview import preview_files
        from overlay.hdhive_verified_transfer import (
            PreviewFailure, prepare_share, public_preview,
        )
        from overlay.refiner_engine.services.cloud115 import Cloud115Client
        client = HDHiveClient()
        cloud = Cloud115Client()

        async def request_files():
            return await asyncio.to_thread(
                hdhive_cms_gateway.proxy_call,
                "request",
                {"method": "GET", "path": f"/resources/file-list/{slug}"},
            )

        async def previously_unlocked_preview():
            if is_quark:
                return {
                    "files": [],
                    "file_count": 0,
                    "returned_count": 0,
                    "truncated": False,
                    "preview_available": False,
                    "preview_reason": "preview_gateway_unavailable",
                    "preview_source": "none",
                    "preview_source_label": "夸克文件清单暂不可用",
                    "identity_warning": "文件清单读取失败，未解锁或扣积分；可打开 Re0 页面核对后直接解锁复制链接",
                }
            prepared = await prepare_share(client, cloud, slug, payload.tmdb_id, payload.type, keyword=payload.series_name)
            return public_preview(prepared)

        try:
            return _success(await preview_files(request_files, previously_unlocked_preview, _normalise_hdhive_preview_files))
        except (PreviewFailure, asyncio.TimeoutError) as exc:
            return _error(str(exc) or "115 文件清单读取超时，尚未执行转存")
        finally:
            await client.close()
            await cloud.close()

    try:
        from app.plugins import get_plugin

        plugin = get_plugin("hdhive")
        if plugin is None or getattr(plugin, "enabled", None) is False:
            return _error("官方影巢插件未启用")
        is_available = getattr(plugin, "is_available", None)
        if not callable(is_available) or not bool(is_available()):
            return _error("官方影巢插件当前不可用")

        store = getattr(plugin, "store", None)
        get_account = getattr(store, "get_account", None) if store is not None else None
        if not callable(get_account):
            return _error("官方影巢账号接口不可用")
        account = await asyncio.to_thread(get_account, account_id=None, public=False)
        if not isinstance(account, dict) or not account.get("id"):
            return _error("未绑定官方影巢主账号")

        request = getattr(plugin, "_request_with_refresh", None)
        if not callable(request):
            return _error("官方影巢文件预览接口不可用")
        try:
            response = await asyncio.to_thread(
                request,
                "GET",
                f"/resources/file-list/{slug}",
                account_id=account["id"],
            )
        except Exception:
            # The file-list route is read-only. If the provider has removed
            # it or the CMS relay rejects it, read the persisted 115 share
            # tree before falling back to the local transfer record.
            files, preview_source, preview_source_label = await _hdhive_preview_fallback(slug)
            if preview_source:
                return _success({
                    "files": files,
                    "file_count": len(files),
                    "returned_count": len(files),
                    "truncated": False,
                    "preview_available": True,
                    "preview_reason": preview_source,
                    "preview_source": preview_source,
                    "preview_source_label": preview_source_label,
                })
            if not files:
                return _success({
                    "files": [],
                    "file_count": 0,
                    "returned_count": 0,
                    "truncated": False,
                    "preview_available": False,
                    "preview_reason": "no_successful_local_transfer",
                    "preview_source": "none",
                })
            has_video = _has_hdhive_video_preview(files)
            return _success({
                "files": files,
                "file_count": len(files),
                "returned_count": len(files),
                "truncated": False,
                "preview_available": has_video,
                "preview_reason": "historical_successful_transfer" if has_video else "no_mkv_mp4",
                "preview_source": "local_transfer_history",
                "preview_source_label": "历史转存记录",
            })
        if not isinstance(response, dict):
            return _error("影巢文件预览返回格式异常")
        if response.get("success") is False:
            return _error(str(response.get("message") or "影巢文件预览失败"))

        data = response.get("data")
        if not isinstance(data, dict):
            data = {}
        raw_files = data.get("files")
        if not isinstance(raw_files, list):
            raw_files = []

        files = _normalise_hdhive_preview_files(raw_files)

        if not files:
            fallback_files, preview_source, preview_source_label = await _hdhive_preview_fallback(slug)
            if preview_source:
                return _success({
                    "files": fallback_files,
                    "file_count": len(fallback_files),
                    "returned_count": len(fallback_files),
                    "truncated": False,
                    "preview_available": True,
                    "preview_reason": preview_source,
                    "preview_source": preview_source,
                    "preview_source_label": preview_source_label,
                })

        total = _safe_int(data.get("file_count"), len(files))
        if total < len(files):
            total = len(files)
        has_video = _has_hdhive_video_preview(files)
        result = {
            "share_title": str(data.get("share_title") or "").strip()[:1000],
            "file_count": total,
            "returned_count": len(files),
            "truncated": total > len(files),
            "share_state": data.get("share_state"),
            "share_state_label": str(data.get("share_state_label") or "").strip()[:120],
            "resource_validate_status": str(data.get("resource_validate_status") or "").strip()[:120],
            "resource_validate_message": str(data.get("resource_validate_message") or "").strip()[:500],
            "files": files,
            "preview_available": has_video,
            "preview_reason": "official_file_list" if has_video else ("no_mkv_mp4" if files else "official_empty_unverified"),
            "preview_source": "official",
            "preview_source_label": "免解锁读取",
        }
        return _success(result)
    except Exception as e:
        logger.warning("[Gaps] 影巢免解锁文件预览失败 slug=%s error=%s", slug, type(e).__name__)
        return _error(f"影巢文件预览失败: {type(e).__name__}")


@router.post("/subscribe_mp")
async def subscribe_gap_moviepilot(payload: GapMoviePilotSubscribePayload):
    series_name = str(payload.series_name or "").strip()
    tmdb_id = _safe_int(payload.tmdb_id, 0)
    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    if not series_name:
        return _error("缺少剧集名称")
    if tmdb_id <= 0:
        return _error("缺少 TMDB ID，MoviePilot 无法准确订阅")
    if not targets:
        return _error("缺少待订阅集数")
    targets, limit_message = await _limit_gap_targets_by_tmdb(tmdb_id, targets)
    if limit_message and not targets:
        return _error(limit_message)

    mediaid = f"tmdb:{tmdb_id}"
    year = str(payload.year or "").strip()
    item_id = _gap_subscribe_history_item_id(payload, targets)
    item_name = _gap_subscribe_history_item_name(payload, targets)
    target_text = _gap_targets_summary(targets)
    results: list[dict] = []
    failures: list[str] = []
    added = 0
    existing = 0

    mp = MoviePilotClient()
    try:
        for target in targets:
            season = _safe_int(target.get("season"), 0) or 1
            episodes = sorted({
                _safe_int(ep, 0)
                for ep in target.get("episodes", [])
                if _safe_int(ep, 0) > 0
            })
            season_only = bool(target.get("season_missing")) and not episodes
            if not episodes and not season_only:
                continue
            label = f"S{season:02d} 整季" if season_only else _gap_episode_summary(season, episodes)

            current = await mp.get_subscription(mediaid, season=season, title=series_name)
            if _mp_gap_service_unavailable(mp, getattr(mp, "last_error", "")):
                reason = getattr(mp, "last_error", "") or "MoviePilot 服务暂不可用"
                failures.append(f"{label}: {reason}")
                results.append({
                    "season": season,
                    "episodes": episodes,
                    "season_missing": season_only,
                    "status": "error",
                    "message": reason,
                })
                break
            if current:
                disabled_best_version, disable_error = await _disable_mp_gap_best_version(mp, current)
                if disable_error:
                    failures.append(f"{label}: 订阅已存在，但关闭洗版失败: {disable_error}")
                existing += 1
                results.append({
                    "season": season,
                    "episodes": episodes,
                    "season_missing": season_only,
                    "status": "exists",
                    "id": current.get("id"),
                    "best_version_disabled": disabled_best_version,
                    "message": "订阅已存在，已关闭洗版" if disabled_best_version else "订阅已存在",
                })
                continue

            subscribe_payload: dict[str, Any] = {
                "name": series_name,
                "type": "电视剧",
                "tmdbid": tmdb_id,
                "mediaid": mediaid,
                "season": season,
                "lack_episode": 0 if season_only else len(episodes),
                "best_version": 0,
                "best_version_full": 0,
                "episode_priority": {},
                "note": f"Media Refiner 缺集订阅: {label}；洗版已关闭",
            }
            if year:
                subscribe_payload["year"] = year

            resp = await mp.add_subscription(subscribe_payload)
            resp_data = resp.get("data") if isinstance(resp, dict) else None
            subscribe_id = resp_data.get("id") if isinstance(resp_data, dict) else None
            subscribe_id = subscribe_id or (resp.get("id") if isinstance(resp, dict) else None)
            message = resp.get("message", "") if isinstance(resp, dict) else ""
            if resp and resp.get("success"):
                status = "exists" if "已存在" in message else "added"
                disabled_best_version = False
                disable_error = ""
                current = await mp.get_subscription(mediaid, season=season, title=series_name)
                if current:
                    disabled_best_version, disable_error = await _disable_mp_gap_best_version(mp, current)
                    if disabled_best_version:
                        message = f"{message or '订阅已添加'}，已关闭洗版"
                    elif disable_error:
                        failures.append(f"{label}: 订阅已添加，但关闭洗版失败: {disable_error}")
                if status == "exists":
                    existing += 1
                else:
                    added += 1
                results.append({
                    "season": season,
                    "episodes": episodes,
                    "season_missing": season_only,
                    "status": status,
                    "id": subscribe_id,
                    "best_version_disabled": disabled_best_version,
                    "message": message or ("订阅已存在" if status == "exists" else "订阅已添加"),
                })
                continue

            reason = message or getattr(mp, "last_error", "") or "MoviePilot API 无响应"
            failures.append(f"{label}: {reason}")
            results.append({
                "season": season,
                "episodes": episodes,
                "season_missing": season_only,
                "status": "error",
                "message": reason,
            })
            if _mp_gap_service_unavailable(mp, reason):
                break

        if not results:
            return _error("缺少待订阅目标")

        summary_parts = []
        if added:
            summary_parts.append(f"已添加 {added} 个订阅")
        if existing:
            summary_parts.append(f"已存在 {existing} 个订阅")
        if failures:
            summary_parts.append(f"失败 {len(failures)} 个")
        message = "，".join(summary_parts) or "没有需要新增的订阅"
        data = {
            "results": results,
            "added": added,
            "existing": existing,
            "failed": len(failures),
            "failures": failures,
        }

        if added or existing:
            await add_subscribe_log(
                "",
                "缺集管理",
                "subscribe",
                item_name,
                item_id,
                f"缺集 MP 订阅: {target_text} · {message}",
            )
            return _success(data, message)

        error_message = "MoviePilot 订阅失败: " + "; ".join(failures)
        await add_subscribe_log("", "缺集管理", "error", item_name, item_id, error_message)
        return _error(error_message, data)
    except RuntimeError as e:
        message = str(e)
        await add_subscribe_log("", "缺集管理", "error", item_name, item_id, f"缺集 MP 订阅失败: {message}")
        return _error(message)
    except Exception as e:
        logger.exception("[Gaps] MoviePilot 订阅异常")
        await add_subscribe_log("", "缺集管理", "error", item_name, item_id, f"缺集 MP 订阅异常: {e}")
        return _error(f"MoviePilot 订阅异常: {e}")
    finally:
        await mp.close()


def _mp_subscription_tmdb_id(subscription: dict) -> int:
    tmdb_id = _safe_int(subscription.get("tmdbid") or subscription.get("tmdb_id"), 0)
    if tmdb_id > 0:
        return tmdb_id
    media_source = str(subscription.get("media_source") or "").strip().lower()
    if media_source in {"themoviedb", "tmdb"}:
        tmdb_id = _safe_int(subscription.get("media_id"), 0)
        if tmdb_id > 0:
            return tmdb_id
    media_id = str(subscription.get("mediaid") or "").strip().lower()
    match = re.fullmatch(r"tmdb:(\d+)", media_id)
    return _safe_int(match.group(1), 0) if match else 0


def _gap_subscription_status_rows(
    items: list[GapSubscriptionStatusItem],
    subscriptions: list[dict],
) -> list[dict]:
    subscribed_seasons: dict[int, set[int]] = defaultdict(set)
    for subscription in subscriptions:
        tmdb_id = _mp_subscription_tmdb_id(subscription)
        season = _safe_int(subscription.get("season"), -1)
        if tmdb_id > 0 and season >= 0:
            subscribed_seasons[tmdb_id].add(season)

    rows: list[dict] = []
    for item in items:
        tmdb_id = _safe_int(item.tmdb_id, 0)
        target_seasons = sorted({_safe_int(season, -1) for season in item.seasons if _safe_int(season, -1) >= 0})
        matched_seasons = sorted(set(target_seasons).intersection(subscribed_seasons.get(tmdb_id, set())))
        if target_seasons and len(matched_seasons) == len(target_seasons):
            status = "subscribed"
        elif matched_seasons:
            status = "partial"
        else:
            status = "none"
        rows.append({
            "series_id": item.series_id,
            "series_name": item.series_name,
            "tmdb_id": tmdb_id,
            "status": status,
            "target_seasons": target_seasons,
            "subscribed_seasons": matched_seasons,
        })
    return rows


@router.post("/subscription_status")
async def gap_moviepilot_subscription_status(payload: GapSubscriptionStatusPayload):
    """批量返回缺集卡片对应的 MoviePilot 分季订阅状态。"""
    if not payload.items:
        return _success({"items": []})
    mp = MoviePilotClient()
    try:
        subscriptions = await mp.list_subscriptions()
        if getattr(mp, "last_error", "") and not subscriptions:
            return _error(getattr(mp, "last_error", "") or "MoviePilot 订阅读取失败", {"items": []})
        return _success({"items": _gap_subscription_status_rows(payload.items, subscriptions)})
    except RuntimeError as e:
        return _error(str(e), {"items": []})
    except Exception as e:
        logger.exception("[Gaps] 读取 MoviePilot 订阅状态异常")
        return _error(f"MoviePilot 订阅状态读取异常: {e}", {"items": []})
    finally:
        await mp.close()


@router.post("/download")
async def download_gap_moviepilot(payload: GapDownloadPayload):
    result = dict(payload.result or {})
    torrent_url = payload.torrent_url or result.get("enclosure") or result.get("download_url") or ""
    if not torrent_url:
        return _error("缺少下载链接")
    media_type = _normalise_gap_media_type(payload.type)
    full_series = bool(payload.full_series)
    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    match_kind = "movie" if media_type == "movie" else str(result.get("ui_episode_match_kind") or "")
    if full_series:
        allow_full = match_kind == "full_series" and result.get("ui_full_series") is True
        allow_season = match_kind == "season_pack"
        if result.get("ui_download_blocked") is True or not (allow_full or allow_season):
            return _error(result.get("ui_download_block_reason") or "该资源不是全集/整季包，已拦截全集重下")
    if targets and not full_series:
        targets, limit_message = await _limit_gap_targets_by_tmdb(payload.tmdb_id, targets)
        if limit_message and not targets:
            return _error(limit_message)
    target_season = _safe_int(payload.season, 0)
    target_episodes = sorted({_safe_int(ep, 0) for ep in payload.episodes if _safe_int(ep, 0) > 0})
    display_targets = targets
    file_targets = targets
    season_only_targets = [target for target in targets if bool(target.get("season_missing")) and not target.get("episodes")]
    if targets and not full_series:
        match_kind, display_targets, file_targets = _download_gap_targets_from_result(result, targets, payload.series_name)
        if match_kind == "none":
            if bool(payload.force_mismatch):
                display_targets = targets
                file_targets = targets
                match_kind = "force"
            else:
                return _error("该资源没有命中当前缺失集数，缺集管理不会自动下载")
        if season_only_targets and (not display_targets or not file_targets):
            display_targets = season_only_targets
            file_targets = season_only_targets
    if display_targets:
        target_season = _safe_int(display_targets[0].get("season"), target_season)
        target_episodes = sorted({_safe_int(ep, 0) for ep in display_targets[0].get("episodes", []) if _safe_int(ep, 0) > 0})
    if media_type != "movie" and not full_series and (not display_targets or not file_targets):
        return _error("缺少待下载集数")
    payload.season = target_season
    payload.episodes = target_episodes
    payload.targets = [GapTargetPayload(**target) for target in display_targets]

    mp = MoviePilotClient()
    item_id = _gap_history_item_id(payload)
    item_name = _gap_history_item_name(payload)
    try:
        should_split_pack = (
            not full_series
            and match_kind in {"episode_pack", "season_pack"}
            and any(target.get("episodes") for target in file_targets)
        )
        if should_split_pack:
            resp = await mp.download_selected_episodes(
                torrent_url,
                torrent_info=result,
                tmdbid=_safe_int(payload.tmdb_id, 0),
                season=_safe_int(file_targets[0].get("season"), target_season),
                episodes=target_episodes,
                file_targets=file_targets,
                save_path=GAP_MOVIEPILOT_DOWNLOAD_PATH,
            )
            history_prefix = "缺集 MP 拆包下载"
            success_message = "MoviePilot 拆包下载已提交"
        else:
            resp = await mp.download(
                torrent_url,
                torrent_info=result,
                tmdbid=_safe_int(payload.tmdb_id, 0),
                save_path=GAP_MOVIEPILOT_DOWNLOAD_PATH,
            )
            history_prefix = "全集重下 MP 下载" if full_series else "缺集 MP 下载"
            if full_series:
                success_message = "MoviePilot 全集下载已提交"
            elif display_targets and all(_is_season_only_gap_target(target) for target in display_targets):
                target_text = _gap_targets_summary(display_targets)
                success_message = f"MoviePilot 整季下载已提交: {target_text}"
            else:
                success_message = "MoviePilot 下载已提交"
            if resp and resp.get("success") and not str(resp.get("message") or "").strip():
                resp["message"] = success_message
        if resp and resp.get("success"):
            try:
                binding = await _save_gap_download_binding_for_result(mp, result, resp)
                if binding:
                    resp["gap_download_binding"] = binding
            except Exception:
                logger.exception("[Gaps] 保存 MoviePilot 资源任务绑定失败")
            await add_subscribe_log(
                "",
                "缺集管理",
                "download",
                item_name,
                item_id,
                _gap_history_message(history_prefix, payload, result=result, extra=resp.get("message", "")),
            )
            return _success(resp, resp.get("message") or success_message)
        message = resp.get("message", "MoviePilot 下载提交失败") if resp else "MoviePilot API 无响应"
        await add_subscribe_log(
            "",
            "缺集管理",
            "error",
            item_name,
            item_id,
            _gap_history_message("缺集 MP 下载失败", payload, result=result, extra=message),
        )
        return _error(message, resp)
    except Exception as e:
        await add_subscribe_log("", "缺集管理", "error", item_name, item_id, f"缺集 MP 下载异常: {e}")
        return _error(f"MoviePilot 下载异常: {e}")
    finally:
        await mp.close()


async def _unlock_gap_hdhive_resource(
    client,
    slug: str,
    folder_id: str,
    force_transfer: bool,
    resource_quote: dict,
) -> dict | None:
    if str(getattr(client, "mode", "") or "").strip().lower() == "official":
        return await client.unlock_and_transfer(
            slug,
            folder_id,
            resource_quote=resource_quote,
        )
    return await client.unlock_and_transfer(
        slug,
        folder_id,
        force_transfer=force_transfer,
    )


def _gap_result_is_ed2k(result: dict | None) -> bool:
    """ED2K/magnet resources cannot be previewed or unlocked as a 115 share."""
    if not isinstance(result, dict):
        return False
    raw = result.get("_raw")
    sources = [result]
    if isinstance(raw, dict):
        sources.append(raw)
    for item in sources:
        if item.get("is_ed2k") is True:
            return True
        for key in ("resource_kind", "pan_type", "drive_type"):
            if str(item.get(key) or "").strip().lower() == "ed2k":
                return True
        for key in ("resource_url", "page_url", "url", "full_url"):
            value = str(item.get(key) or "").strip().lower()
            if value.startswith("ed2k://") or value.startswith("magnet:?") or "/resource/ed2k/" in value:
                return True
    return False


@router.post("/download_hdhive")
async def download_gap_hdhive(payload: GapDownloadPayload):
    result = payload.result or {}
    slug = payload.slug or result.get("slug") or result.get("id") or ""
    if not slug:
        return _error("缺少影巢资源标识")
    full_series = bool(payload.full_series)
    match_kind = str(result.get("ui_episode_match_kind") or "")
    if full_series:
        allow_full = match_kind == "full_series" and result.get("ui_full_series") is True
        allow_season = match_kind == "season_pack"
        if result.get("ui_download_blocked") is True or not (allow_full or allow_season):
            return _error(result.get("ui_download_block_reason") or "该资源不是全集/整季包，已拦截全集重下")
    targets = _normalise_gap_targets(payload.season, payload.episodes, payload.targets)
    annotated_result: dict = result
    if targets and not full_series:
        targets, limit_message = await _limit_gap_targets_by_tmdb(payload.tmdb_id, targets)
        if limit_message and not targets:
            return _error(limit_message)
        payload.targets = [GapTargetPayload(**target) for target in targets]
    if targets:
        result = _apply_gap_download_season_alias_context(
            result,
            payload.series_name,
            targets,
        )
        annotated_result = _annotate_gap_match_for_targets(result, targets, series_name=payload.series_name)
        target_season = _safe_int(annotated_result.get("ui_target_season"), _safe_int(payload.season, 0))
        target_episodes = sorted({
            _safe_int(ep, 0)
            for ep in (annotated_result.get("ui_target_episodes") or payload.episodes)
            if _safe_int(ep, 0) > 0
        })
        if target_episodes:
            payload.season = target_season
            payload.episodes = target_episodes

    if _is_gap_hdhive_quark_result(result):
        hd_quark = HDHiveClient()
        try:
            quark_result = await _unlock_gap_hdhive_quark_link(
                hd_quark,
                payload,
                result,
            )
            if not payload.cross_transfer or quark_result.get("status") != "success":
                return quark_result
            from overlay import gap_quark_import

            unlock_data = quark_result.get("data") if isinstance(quark_result.get("data"), dict) else {}
            try:
                info = await asyncio.to_thread(gap_quark_import.enqueue_gap, payload, unlock_data)
            except gap_quark_import.QuarkUnavailable as exc:
                return {
                    "status": "quark_unavailable",
                    "message": str(exc),
                    "retry_safe": True,
                    "data": {**unlock_data, "degrade": "copy_link"},
                }
            except gap_quark_import.QuarkSkip as exc:
                return {
                    "status": "quark_skipped",
                    "message": str(exc),
                    "retry_safe": True,
                    "data": {**unlock_data, "skip_reason": str(exc)},
                }
            except gap_quark_import.QuarkGapError as exc:
                return {
                    "status": "error",
                    "message": f"夸克跨盘转存提交失败：{exc}",
                    "retry_safe": True,
                    "data": unlock_data,
                }
            message = f"已提交夸克跨盘转存：{info.get('reason') or ''}"
            return _success(
                {
                    **unlock_data,
                    "job_id": info.get("job_id"),
                    "job_ref": f"quark115:{info.get('job_id')}",
                    "mode": info.get("mode"),
                    "reason": info.get("reason"),
                    "file_count": info.get("file_count"),
                    "target_folder_path": info.get("target"),
                    "cross_transfer": True,
                },
                message,
            )
        finally:
            await hd_quark.close()

    from overlay.gap_import_coverage import attach_coverage
    hd = HDHiveClient()
    validation_seasons = _gap_file_seasons_for_validation(annotated_result, targets)
    allow_missing_season_marker = _gap_allow_missing_season_marker(annotated_result)
    item_id = _gap_history_item_id(payload)
    item_name = _gap_history_item_name(payload)
    try:
        prepared_share = None
        if str(getattr(hd, "mode", "")) == "cms" and not _gap_result_is_ed2k(result):
            from overlay.hdhive_verified_transfer import (
                PreviewFailure, UnlockConfirmationRequired, prepare_share, validate_files,
            )
            from overlay.refiner_engine.services.cloud115 import Cloud115Client
            cloud = Cloud115Client()
            try:
                prepared_share = await prepare_share(
                    hd, cloud, slug, _safe_int(payload.tmdb_id, 0), payload.type,
                    keyword=(
                        str(result.get("ui_season_alias_query") or "").strip()
                        or payload.series_name
                    ),
                    allow_unlock=payload.allow_unlock_for_preview,
                    max_points=payload.max_unlock_points,
                )
                if prepared_share.get("ed2k_offline"):
                    prepared_share = None
                else:
                    validate_files(
                        prepared_share["files"], _safe_int(payload.tmdb_id, 0),
                        validation_seasons if payload.type == "tv" else None,
                        allow_missing_season_marker=allow_missing_season_marker and payload.type == "tv",
                    )
            except UnlockConfirmationRequired as exc:
                return {"status": "unlock_confirmation_required", "message": str(exc), "data": exc.resource, "retry_safe": True}
            except (PreviewFailure, asyncio.TimeoutError) as exc:
                return {"status": "error", "message": str(exc) or "115 文件清单读取超时，尚未转存", "retry_safe": True}
            finally:
                await cloud.close()
        folder_info = await resolve_hdhive_category_folder(
            payload.type,
            explicit_folder_id=payload.folder_id,
        )
        folder_id = str(folder_info.get("folder_id") or "").strip()
        if not folder_id:
            raise RuntimeError("未解析到影巢转存目录")
        # 官方异步队列会序列化整个 payload；回写解析后的 ID，避免任务
        # 完成时重新退回旧的统一默认目录。
        payload.folder_id = folder_id
        coverage_payload = payload.model_dump(mode="json")
        has_transfer_record = await _gap_has_transfer_record(result, slug)
        force_transfer = bool(payload.force_transfer) and has_transfer_record
        if prepared_share is not None:
            from overlay.hdhive_verified_transfer import transfer_prepared
            cloud = Cloud115Client()
            try:
                resp = await transfer_prepared(
                    cloud, prepared_share, folder_id, _safe_int(payload.tmdb_id, 0),
                    validation_seasons if payload.type == "tv" else None,
                    allow_missing_season_marker=allow_missing_season_marker and payload.type == "tv",
                )
            finally:
                await cloud.close()
        else:
            resp = await _unlock_gap_hdhive_resource(
                hd,
                slug,
                folder_id,
                force_transfer,
                result,
            )
        if not resp:
            await _notify_gap_hdhive_transfer(payload, {}, False, "影巢 API 无响应")
            await add_subscribe_log("", "缺集管理", "error", item_name, item_id, "缺集影巢转存失败: 影巢 API 无响应")
            return _error("影巢 API 无响应")
        if isinstance(resp, dict):
            resp.setdefault("target_folder_id", folder_id)
            if folder_info.get("path"):
                resp.setdefault("target_folder_path", folder_info["path"])
        attach_coverage(resp, coverage_payload)
        status = _gap_transfer_status(resp)
        if status == "error":
            message = resp.get("message", "影巢转存失败")
            await _notify_gap_hdhive_transfer(payload, resp, False, message)
            await add_subscribe_log("", "缺集管理", "error", item_name, item_id, f"缺集影巢转存失败: {message}")
            return _error(message, resp)
        if status in OFFICIAL_PENDING_STATUSES:
            job_id = official_job_id(resp)
            if job_id <= 0:
                message = "官方影巢已受理任务，但未返回任务编号"
                await add_subscribe_log(
                    "",
                    "缺集管理",
                    "error",
                    item_name,
                    item_id,
                    message,
                )
                return _error(message, resp)
            result_for_key = dict(result)
            result_for_key["slug"] = slug
            resource_key = (_gap_resource_key_candidates(result_for_key) or [""])[0]
            if not resource_key:
                return _error("官方影巢任务缺少可追踪的资源标识", resp)
            queued_response = dict(resp)
            queued_response["_official_hdhive_job_id"] = job_id
            queued_response["_official_hdhive_job_status"] = status
            queued_response["_official_context"] = {
                "payload": payload.model_dump(mode="json"),
            }
            await save_gap_transfer_mark(
                resource_key=resource_key,
                resource_title=_gap_result_title(result),
                series_name=payload.series_name,
                season_number=_safe_int(payload.season, 0),
                episodes=payload.episodes,
                status=status,
                response=queued_response,
            )
            schedule_gap_unlock_job(resource_key, job_id)
            message = (
                str(resp.get("message") or "").strip()
                or f"已加入官方影巢队列 #{job_id}"
            )
            await add_subscribe_log(
                "",
                "缺集管理",
                "processing",
                item_name,
                item_id,
                _gap_history_message(
                    "缺集官方影巢排队",
                    payload,
                    result=result,
                    status=status,
                    extra=f"任务 #{job_id}",
                ),
            )
            return _success(queued_response, message)
        ok = _is_gap_resource_mark_status(status)
        if not ok:
            message = resp.get("message") or f"影巢转存未完成: {status or '未知状态'}"
            await _notify_gap_hdhive_transfer(payload, resp, False, message)
            await add_subscribe_log("", "缺集管理", "error", item_name, item_id, f"缺集影巢转存失败: {message}")
            return _error(message, resp)
        recover_result: dict = {}
        if status == "already_owned" and force_transfer:
            recover_result = await _recover_already_owned_gap_transfer(payload, result, folder_id, resp)
            if isinstance(resp, dict):
                resp["cloud115_recover"] = recover_result
            if not recover_result.get("ok"):
                message = recover_result.get("message") or "115 已转存记录存在，但目标目录未找到实体文件"
                await _notify_gap_hdhive_transfer(payload, resp, False, message)
                await add_subscribe_log("", "缺集管理", "error", item_name, item_id, f"缺集影巢转存失败: {message}")
                return _error(message, resp)
            if isinstance(resp, dict):
                resp["status"] = "transferred"
                resp["message"] = recover_result.get("message") or resp.get("message", "")
            status = "transferred"
            ok = True
        elif status == "already_owned":
            if isinstance(resp, dict):
                resp["message"] = "资源已在 115 中，已记录本次整包转存结果"
        elif status == "transferred":
            if isinstance(resp, dict):
                resp["transfer_mode"] = "full_resource"
                resp["message"] = resp.get("message") or "影巢整包转存已提交，等待 115 落地"
        clouddrive_result = await _refresh_clouddrive_after_gap_transfer(status)
        if isinstance(resp, dict):
            resp["clouddrive"] = clouddrive_result
        if ok:
            result_for_key = dict(result)
            if slug:
                result_for_key["slug"] = slug
            resource_key = (_gap_resource_key_candidates(result_for_key) or [""])[0]
            await save_gap_transfer_mark(
                resource_key=resource_key,
                resource_title=_gap_result_title(result),
                series_name=payload.series_name,
                season_number=_safe_int(payload.season, 0),
                episodes=payload.episodes,
                status=status,
                response=resp,
            )
            await add_subscribe_log(
                "",
                "缺集管理",
                "unlock" if status == "unlocked" else "transfer",
                item_name,
                item_id,
                _gap_history_message(
                    "全集重下影巢处理" if full_series else "缺集影巢处理",
                    payload,
                    result=result,
                    status=status,
                    extra=" · ".join(
                        part
                        for part in (
                            recover_result.get("message", ""),
                            clouddrive_result.get("message", "") if not clouddrive_result.get("skipped") else "",
                        )
                        if part
                    ),
                ),
            )
        await _notify_gap_hdhive_transfer(payload, resp, ok, resp.get("message", ""))
        default_message = "影巢资源已解锁" if status == "unlocked" else "影巢转存已提交"
        response_message = resp.get("message") or default_message
        if recover_result.get("message"):
            response_message = recover_result["message"]
        if clouddrive_result.get("ok"):
            response_message = f"{response_message}，CD2 已刷新目录缓存"
        elif not clouddrive_result.get("skipped"):
            response_message = f"{response_message}，{clouddrive_result.get('message', 'CD2 刷新失败')}"
        return _success(resp, response_message)
    except Exception as e:
        await _notify_gap_hdhive_transfer(payload, {"status": "error"}, False, f"影巢转存异常: {e}")
        await add_subscribe_log("", "缺集管理", "error", item_name, item_id, f"缺集影巢转存异常: {e}")
        return _error(f"影巢转存异常: {e}")
    finally:
        await hd.close()


_GAP_POSTER_CACHE_DIR = "/workspace/data/gap_poster_cache"
_GAP_POSTER_CACHE_TTL = 7 * 86400
_GAP_POSTER_MEM_MAX = 512
_GAP_POSTER_MEM: OrderedDict[str, tuple[float, bytes, str, str]] = OrderedDict()
_GAP_POSTER_LOCKS: dict[str, asyncio.Lock] = {}
_GAP_POSTER_SEM = asyncio.Semaphore(12)
_GAP_POSTER_CLIENT: GatewayAsyncClient | None = None
_GAP_POSTER_LOCKS_GUARD = threading.Lock()
_GAP_POSTER_CLEANUP_INTERVAL = 3600
_GAP_POSTER_CLEANUP_LAST = 0.0
_GAP_POSTER_CLEANUP_GUARD = threading.Lock()
_GAP_POSTER_TLS_VERIFY = str(os.environ.get("EP_GAP_POSTER_TLS_VERIFY", "1")).strip().lower() not in {
    "0",
    "false",
    "no",
    "off",
}


def _gap_poster_client() -> GatewayAsyncClient:
    global _GAP_POSTER_CLIENT
    if _GAP_POSTER_CLIENT is None or getattr(_GAP_POSTER_CLIENT, "is_closed", False):
        _GAP_POSTER_CLIENT = GatewayAsyncClient(
            timeout=httpx.Timeout(connect=5.0, read=12.0, write=5.0, pool=5.0),
            limits=httpx.Limits(max_keepalive_connections=16, max_connections=24),
            verify=_GAP_POSTER_TLS_VERIFY,
        )
    return _GAP_POSTER_CLIENT


def _gap_poster_lock(key: str) -> asyncio.Lock:
    """Return the per-item lock and bound the lock dictionary under a mutex."""

    with _GAP_POSTER_LOCKS_GUARD:
        lock = _GAP_POSTER_LOCKS.get(key)
        if lock is None:
            lock = asyncio.Lock()
            _GAP_POSTER_LOCKS[key] = lock
        if len(_GAP_POSTER_LOCKS) > 1024:
            for candidate, value in list(_GAP_POSTER_LOCKS.items()):
                if candidate != key and not value.locked():
                    _GAP_POSTER_LOCKS.pop(candidate, None)
                if len(_GAP_POSTER_LOCKS) <= 512:
                    break
        return lock


def _gap_poster_cleanup(now: float | None = None) -> dict[str, int]:
    """Delete expired poster cache files and orphaned sidecars.

    Only regular files directly inside the cache directory with the known
    suffixes are touched; symlinks are skipped and nothing outside the cache
    directory can be reached.
    """

    current = time.time() if now is None else now
    removed = {"expired": 0, "orphan": 0, "tmp": 0, "locks": 0}
    try:
        directory = os.path.realpath(_GAP_POSTER_CACHE_DIR)
        entries = list(os.scandir(directory))
    except FileNotFoundError:
        return removed
    except OSError:
        logger.warning("[GAP-POSTER] cache_cleanup_scan_failed", exc_info=True)
        return removed
    names = {entry.name for entry in entries}
    for entry in entries:
        try:
            if entry.is_symlink() or not entry.is_file(follow_symlinks=False):
                continue
            path = os.path.join(directory, entry.name)
            if os.path.dirname(os.path.realpath(path)) != directory:
                continue
            age = current - entry.stat(follow_symlinks=False).st_mtime
            if entry.name.endswith(".tmp") or ".tmp." in entry.name:
                if age > 3600:
                    os.unlink(path)
                    removed["tmp"] += 1
                continue
            if entry.name.endswith(".bin"):
                if age > _GAP_POSTER_CACHE_TTL:
                    os.unlink(path)
                    removed["expired"] += 1
                    ct_name = entry.name[:-4] + ".ct"
                    if ct_name in names:
                        os.unlink(os.path.join(directory, ct_name))
                        names.discard(ct_name)
                continue
            if entry.name.endswith(".ct"):
                base = entry.name[:-3] + ".bin"
                if base not in names or age > _GAP_POSTER_CACHE_TTL:
                    os.unlink(path)
                    removed["orphan"] += 1
        except OSError:
            continue
    with _GAP_POSTER_LOCKS_GUARD:
        for key, lock in list(_GAP_POSTER_LOCKS.items()):
            if not lock.locked():
                _GAP_POSTER_LOCKS.pop(key, None)
                removed["locks"] += 1
    if any(removed.values()):
        logger.info("[GAP-POSTER] cache_cleanup %s", removed)
    return removed


def _maybe_gap_poster_cleanup(now: float) -> None:
    global _GAP_POSTER_CLEANUP_LAST
    if now - _GAP_POSTER_CLEANUP_LAST < _GAP_POSTER_CLEANUP_INTERVAL:
        return
    if not _GAP_POSTER_CLEANUP_GUARD.acquire(blocking=False):
        return
    try:
        if now - _GAP_POSTER_CLEANUP_LAST < _GAP_POSTER_CLEANUP_INTERVAL:
            return
        _GAP_POSTER_CLEANUP_LAST = now
        threading.Thread(
            target=_gap_poster_cleanup,
            kwargs={"now": now},
            name="gap-poster-cleanup",
            daemon=True,
        ).start()
    finally:
        _GAP_POSTER_CLEANUP_GUARD.release()


def _gap_poster_disk_paths(safe_id: str) -> tuple[str, str]:
    import os
    os.makedirs(_GAP_POSTER_CACHE_DIR, exist_ok=True)
    return (
        os.path.join(_GAP_POSTER_CACHE_DIR, f"{safe_id}.bin"),
        os.path.join(_GAP_POSTER_CACHE_DIR, f"{safe_id}.ct"),
    )


def _gap_poster_mem_put(key: str, content: bytes, content_type: str, etag: str) -> None:
    _GAP_POSTER_MEM[key] = (time.time(), content, content_type, etag)
    _GAP_POSTER_MEM.move_to_end(key)
    while len(_GAP_POSTER_MEM) > _GAP_POSTER_MEM_MAX:
        _GAP_POSTER_MEM.popitem(last=False)


def _gap_poster_response(
    request: Request,
    content: bytes,
    content_type: str,
    etag: str,
    cache_state: str,
) -> Response:
    headers = {
        "Cache-Control": "public, max-age=604800, stale-while-revalidate=86400",
        "ETag": etag,
        "X-Poster-Cache": cache_state,
    }
    inm = str(request.headers.get("if-none-match") or "").strip()
    if inm and (inm == etag or inm == f"W/{etag}"):
        return Response(status_code=304, headers=headers)
    return Response(content=content, media_type=content_type, headers=headers)


@router.get("/poster/{item_id}")
async def gap_poster(item_id: str, request: Request):
    """代理 Emby 海报（WebP 缩略图 + 内存/磁盘二级缓存 + 长连接池 + ETag）。"""
    if not settings.emby_host or not settings.emby_api_key:
        return Response(status_code=404)
    import os
    safe_id = re.sub(r"[^A-Za-z0-9_-]", "", str(item_id or "").strip())
    if not safe_id:
        return Response(status_code=404)

    now = time.time()
    _maybe_gap_poster_cleanup(now)
    cached = _GAP_POSTER_MEM.get(safe_id)
    if cached and (now - cached[0]) < _GAP_POSTER_CACHE_TTL:
        _GAP_POSTER_MEM.move_to_end(safe_id)
        return _gap_poster_response(request, cached[1], cached[2], cached[3], "mem")

    lock = _gap_poster_lock(safe_id)
    try:
        async with lock:
            now = time.time()
            cached = _GAP_POSTER_MEM.get(safe_id)
            if cached and (now - cached[0]) < _GAP_POSTER_CACHE_TTL:
                _GAP_POSTER_MEM.move_to_end(safe_id)
                return _gap_poster_response(request, cached[1], cached[2], cached[3], "mem")

            # L2 disk cache
            try:
                bin_path, ct_path = _gap_poster_disk_paths(safe_id)
                if os.path.isfile(bin_path) and (now - os.path.getmtime(bin_path)) < _GAP_POSTER_CACHE_TTL:
                    with open(bin_path, "rb") as fp:
                        disk_bytes = fp.read()
                    if disk_bytes:
                        disk_ct = "image/webp"
                        if os.path.isfile(ct_path):
                            with open(ct_path, "r", encoding="utf-8") as fp:
                                disk_ct = fp.read().strip() or "image/webp"
                        etag = '"' + hashlib.md5(disk_bytes).hexdigest()[:16] + '"'
                        _gap_poster_mem_put(safe_id, disk_bytes, disk_ct, etag)
                        return _gap_poster_response(request, disk_bytes, disk_ct, etag, "disk")
            except Exception:
                pass

            # Fetch compact 300px WebP thumbnail from Emby via shared keep-alive client
            url = f"{settings.emby_host.rstrip('/')}/Items/{safe_id}/Images/Primary"
            client = _gap_poster_client()
            async with _GAP_POSTER_SEM:
                resp = await client.get(
                    url,
                    params={
                        "api_key": settings.emby_api_key,
                        "maxWidth": 300,
                        "quality": 78,
                        "format": "webp",
                    },
                    follow_redirects=True,
                )
                if resp.status_code >= 400 or not resp.content:
                    resp = await client.get(
                        url,
                        params={
                            "api_key": settings.emby_api_key,
                            "maxWidth": 300,
                            "quality": 78,
                        },
                        follow_redirects=True,
                    )
            if resp.status_code >= 400 or not resp.content:
                return Response(status_code=404)

            content = resp.content
            content_type = resp.headers.get("content-type", "image/webp")
            etag = '"' + hashlib.md5(content).hexdigest()[:16] + '"'
            _gap_poster_mem_put(safe_id, content, content_type, etag)

            try:
                bin_path, ct_path = _gap_poster_disk_paths(safe_id)
                tmp_bin = f"{bin_path}.tmp.{os.getpid()}"
                with open(tmp_bin, "wb") as fp:
                    fp.write(content)
                os.replace(tmp_bin, bin_path)
                with open(ct_path, "w", encoding="utf-8") as fp:
                    fp.write(content_type)
            except Exception:
                pass

            return _gap_poster_response(request, content, content_type, etag, "miss")
    except Exception:
        return Response(status_code=404)


@router.get("/quark_job/{job_id}")
async def gap_quark_job_status(job_id: str):
    """Read-only progress for the /gaps Quark cross-disk job card."""
    from overlay import gap_quark_import

    job = gap_quark_import.job_status(job_id)
    if not job:
        return _error("夸克跨盘任务不存在")
    return _success(job)
