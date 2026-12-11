"""Expose only genuinely pending 115 imports to the gaps page.

A successful transfer plus a currently verified movie video in the 115
destination can wait for import before MoviePilot organizes it. Organized
destinations retain the existing MP/CD2 verification. Emby inventory takes
precedence over both sources; file paths never leave this endpoint.
"""

from __future__ import annotations

import asyncio
import logging
import re
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from overlay.gap_import_coverage import infer_media_kind
from overlay.refiner_engine.inventory_evidence import present_episodes, real_media, provider_id
from typing import Any

from fastapi import Depends
from fastapi.responses import JSONResponse

_LOG = logging.getLogger(__name__)

_SUCCESS_STATUSES = {"transferred", "already_owned", "success", "ok"}
_HISTORY_TTL_SECONDS = 30.0
_TIME_SKEW = timedelta(minutes=2)
_HISTORY_CACHE_AT = 0.0
_HISTORY_CACHE_ROWS: list[dict[str, Any]] = []
_HISTORY_LOCK = asyncio.Lock()
_PRESENCE_CACHE_AT = 0.0
_PRESENCE_CACHE: dict[str, bool | None] = {}
_PRESENCE_CACHE_TIMES: dict[str, float] = {}
_PRESENCE_LOCK = asyncio.Lock()
_PRESENCE_TTL_SECONDS = 30.0
_VIDEO_SUFFIXES = {
    ".avi", ".flv", ".m2ts", ".m4v", ".mkv", ".mov", ".mp4",
    ".mpeg", ".mpg", ".ts", ".webm", ".wmv", ".iso",
}


def _as_success(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"true", "1", "yes", "ok", "success"}


def _parse_datetime(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    text = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        parsed = None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
            try:
                parsed = datetime.strptime(text, fmt)
                break
            except ValueError:
                continue
    if parsed is None:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(ZoneInfo("Asia/Shanghai")).replace(tzinfo=None)
    return parsed


def _number_set(value: Any) -> set[int]:
    text = str(value if value is not None else "").strip()
    if not text:
        return set()
    numbers: set[int] = set()
    for start, end in re.findall(r"(?:^|[^0-9])(\d+)\s*[-~至]\s*(\d+)", text):
        left, right = int(start), int(end)
        if right >= left and right - left <= 1000:
            numbers.update(range(left, right + 1))
    for raw in re.findall(r"\d+", text):
        number = int(raw)
        if 0 <= number <= 10000:
            numbers.add(number)
    return numbers


def _first_number(value: Any) -> int | None:
    values = sorted(_number_set(value))
    return values[0] if values else None


def _normalise_path(value: Any) -> str:
    return str(value or "").replace("\\", "/").strip().lower()


def _is_cloud_move(row: dict[str, Any]) -> bool:
    """Return true only for a successful MP move through the CD2 115 paths."""

    if not _as_success(row.get("status")):
        return False
    if str(row.get("mode") or "").strip().lower() != "move":
        return False
    source = _normalise_path(row.get("src"))
    destination = _normalise_path(row.get("dest"))
    if not destination:
        return False
    path_gate = "/115open/115转存/" in source and "/115open/115/" in destination
    source_storage = str(row.get("src_storage") or "").strip().lower()
    destination_storage = str(row.get("dest_storage") or "").strip().lower()
    storage_gate = "cloud" in source_storage and "cloud" in destination_storage
    return path_gate and storage_gate


def _history_matches(mark: dict[str, Any], row: dict[str, Any]) -> bool:
    mark_tmdb = str(mark.get("tmdb_id") or "").strip()
    row_tmdb = str(row.get("tmdbid") or row.get("media_id") or "").strip()
    if not mark_tmdb or mark_tmdb in {"0", "None"} or row_tmdb != mark_tmdb or not _is_cloud_move(row):
        return False
    kind = infer_media_kind(mark)
    row_kind = infer_media_kind(row)
    row_seasons = _number_set(row.get("seasons") if row.get("seasons") is not None else row.get("season"))
    row_episodes = _number_set(row.get("episodes") if row.get("episodes") is not None else row.get("episode"))
    if not row_kind and row_seasons and row_episodes:
        row_kind = "tv"
    if not kind or kind != row_kind:
        return False
    mark_date = _parse_datetime(mark.get("updated_at"))
    row_date = _parse_datetime(row.get("date") or row.get("updated_at"))
    if mark_date is None or row_date is None or row_date < mark_date - _TIME_SKEW:
        return False
    if kind == "tv":
        try:
            season = int(mark.get("season_number"))
        except (TypeError, ValueError):
            return False
        # For multi-season MP records, a row does not establish which episode
        # belongs to which season. Require one exact season, including S00.
        if row_seasons != {season} or not row_episodes:
            return False
        selected = _number_set(mark.get("episodes") or mark.get("episode_numbers"))
        if selected and not selected.intersection(row_episodes):
            return False
    return True


def _is_quick_import(mark: dict[str, Any]) -> bool:
    key = str(mark.get("resource_key") or "").strip().lower()
    source = str(mark.get("coverage_source") or "").strip().lower()
    return key.startswith("gaps-quick:") or source.startswith("quick_import")


def _verified_quick_import_marks(raw_marks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    from overlay.gap_import_coverage import expand_transfer_mark

    result: list[dict[str, Any]] = []
    for raw in raw_marks:
        if not str(raw.get("resource_key") or "").strip().lower().startswith("gaps-quick:"):
            continue
        for mark in expand_transfer_mark(raw):
            result.append({
                **mark,
                "waiting_import": True,
                "cloud115_present": True,
                "presence_verified": True,
                "mp_organized": False,
                "presence_source": "quick_import_destination_verified",
            })
    return result


def _history_rows_from_response(result: Any) -> list[dict[str, Any]]:
    if not isinstance(result, dict):
        return []
    payload = result.get("data")
    if isinstance(payload, dict):
        payload = payload.get("list") or payload.get("items") or payload.get("data")
    if not isinstance(payload, list):
        return []
    return [row for row in payload if isinstance(row, dict)]


async def _load_mp_transfer_history() -> list[dict[str, Any]]:
    """Load the bounded 115 history query with a short process-local cache."""

    global _HISTORY_CACHE_AT, _HISTORY_CACHE_ROWS
    now = time.monotonic()
    if now - _HISTORY_CACHE_AT < _HISTORY_TTL_SECONDS:
        return _HISTORY_CACHE_ROWS

    async with _HISTORY_LOCK:
        now = time.monotonic()
        if now - _HISTORY_CACHE_AT < _HISTORY_TTL_SECONDS:
            return _HISTORY_CACHE_ROWS

        from overlay.refiner_engine.services.moviepilot import MoviePilotClient

        client = MoviePilotClient()
        try:
            result = await client._get(
                "/api/v1/history/transfer",
                {
                    "status": "true",
                    "title": "*115open*",
                    "page": 1,
                    "count": 1000,
                },
            )
            rows = _history_rows_from_response(result)
        except Exception:
            _LOG.debug("MoviePilot transfer history unavailable", exc_info=True)
            rows = []
        finally:
            try:
                await client.close()
            except Exception:
                pass

        _HISTORY_CACHE_ROWS = rows
        _HISTORY_CACHE_AT = time.monotonic()
        return _HISTORY_CACHE_ROWS


def _is_video_destination(value: Any) -> bool:
    path = _normalise_path(value)
    if not path or "." not in path.rsplit("/", 1)[-1]:
        return False
    return "." + path.rsplit(".", 1)[-1] in _VIDEO_SUFFIXES


def _presence_key(value: Any) -> str:
    return str(value or "").replace("\\", "/").strip()


async def _load_cd2_presence(paths: list[str]) -> dict[str, bool | None]:
    """Cache each probed path separately; transport failures remain unknown."""
    global _PRESENCE_CACHE_AT
    requested = list(dict.fromkeys(_presence_key(path) for path in paths if _presence_key(path)))
    if not requested:
        return {}
    async with _PRESENCE_LOCK:
        now = time.monotonic()
        missing = [path for path in requested
                   if path not in _PRESENCE_CACHE_TIMES
                   or path not in _PRESENCE_CACHE
                   or now - _PRESENCE_CACHE_TIMES[path] >=
                   (3.0 if _PRESENCE_CACHE.get(path) is None else _PRESENCE_TTL_SECONDS)]
        if missing:
            from overlay.refiner_engine.services.clouddrive_presence import CloudDrivePresenceClient
            client = CloudDrivePresenceClient()
            try:
                refreshed = await client.force_expire_dir_cache()
                semaphore = asyncio.Semaphore(3)
                async def probe(path):
                    async with semaphore:
                        try:
                            value = await client.find_file_by_path(path) if refreshed else None
                        except Exception:
                            value = None
                        _PRESENCE_CACHE[path] = value if value in (True, False) else None
                        _PRESENCE_CACHE_TIMES[path] = time.monotonic()
                await asyncio.gather(*(probe(path) for path in missing))
            finally:
                await client.close()
            _PRESENCE_CACHE_AT = time.monotonic()
        output = {path: _PRESENCE_CACHE.get(path) for path in requested}
        if len(_PRESENCE_CACHE) > 4096:
            keep = set(requested)
            for path in sorted(_PRESENCE_CACHE_TIMES, key=_PRESENCE_CACHE_TIMES.get):
                if len(_PRESENCE_CACHE) <= 4096:
                    break
                if path not in keep:
                    _PRESENCE_CACHE.pop(path, None)
                    _PRESENCE_CACHE_TIMES.pop(path, None)
        return output


async def _organised_marks(expanded_marks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    rows = await _load_mp_transfer_history()
    if not rows:
        return []
    candidates, paths = [], []
    for raw_mark in expanded_marks:
        mark = dict(raw_mark)
        if _is_quick_import(mark):
            continue
        matches = [row for row in rows if _history_matches(mark, row)
                   and _is_video_destination(row.get("dest"))]
        if matches:
            candidates.append((mark, matches))
            paths.extend(str(row.get("dest") or "") for row in matches)
    if not candidates:
        return []
    presence = await _load_cd2_presence(paths)
    organised = []
    for mark, matches in candidates:
        present = [row for row in matches if presence.get(_presence_key(row.get("dest"))) is True]
        if not present:
            continue
        kind = infer_media_kind(mark)
        if kind == "tv":
            covered = set()
            for row in present:
                covered.update(_number_set(row.get("episodes") or row.get("episode")))
            selected = _number_set(mark.get("episodes") or mark.get("episode_numbers"))
            if selected:
                covered.intersection_update(selected)
            mark["episodes"] = sorted(ep for ep in covered if ep > 0)
            if not mark["episodes"]:
                continue
        mark["media_kind"] = kind
        mark["mp_organized"] = True
        mark["presence_verified"] = True
        mark["waiting_import"] = True
        dates = [_parse_datetime(row.get("date") or row.get("updated_at")) for row in present]
        dates = [value for value in dates if value is not None]
        if dates:
            mark["mp_organize_at"] = max(dates).isoformat(sep=" ")
        organised.append(mark)
    return organised


_EMBY_MARK_CACHE: dict[tuple, tuple[float, Any]] = {}
_EMBY_MARK_LOCK = asyncio.Lock()
_EMBY_MARK_DIAGNOSTICS: dict[str, Any] = {}


async def _filter_already_imported_marks(marks):
    """Emby inventory takes precedence over historical MP/CD2 evidence."""
    if not marks:
        return []
    from overlay.refiner_engine.routers.gaps import EmbyClient, _fetch_all_items, get_gap_config, _get_gap_libraries
    emby = EmbyClient()
    started = time.monotonic()
    diagnostics = {"candidates": len(marks), "unknown": 0, "already_imported": 0, "pending": 0}
    try:
        cfg = await get_gap_config()
        excluded = {str(value) for value in cfg.get("excluded_libraries", [])}
        libraries = await _get_gap_libraries(emby)
        if not libraries:
            return []
        from overlay.refiner_engine.movie_collection_gaps import _movie_library_for_item
        allowed = [lib for lib in libraries if str(lib.get("ItemId") or "") not in excluded]
        scope = tuple(sorted(str(lib.get("ItemId") or "") for lib in allowed))
        from app.routers import gaps as official
        settings = await asyncio.to_thread(official._load_gap_series_settings)
        async def lookup(kind, tmdb):
            key = (kind, tmdb, scope)
            cached = _EMBY_MARK_CACHE.get(key)
            if cached and time.monotonic() - cached[0] < 30.0:
                return cached[1]
            class FilteredClient:
                async def _get(self, path, params):
                    return await emby._get(path, {**params, "AnyProviderIdEquals": "tmdb." + tmdb})
            try:
                items = await _fetch_all_items(FilteredClient(), "", "Movie" if kind == "movie" else "Series",
                    "ProviderIds,Path,MediaSources,IsVirtualItem,IsMissing,LocationType", limit=300)
                items = [item for item in items if provider_id(item) == tmdb
                         and _movie_library_for_item(item, allowed) is not None]
                if kind == "movie":
                    found = any(real_media(item) for item in items)
                else:
                    found = {}
                    for item in items:
                        setting = settings.get(str(item.get("Id") or "")) or {}
                        if setting.get("episode_source") == "episode_group":
                            # Raw S/E is not interchangeable with group numbering.
                            continue
                        episodes = await _fetch_all_items(emby, str(item["Id"]), "Episode",
                            "ParentIndexNumber,IndexNumber,IndexNumberEnd,Path,MediaSources,IsVirtualItem,IsMissing,LocationType", limit=300)
                        for season, values in present_episodes(episodes).items():
                            found.setdefault(season, set()).update(values)
                _EMBY_MARK_CACHE[key] = (time.monotonic(), found)
                return found
            except Exception as exc:
                _LOG.warning("Emby import verification unavailable kind=%s tmdb=%s error=%s", kind, tmdb, type(exc).__name__)
                return None
        async with _EMBY_MARK_LOCK:
            semaphore = asyncio.Semaphore(3)
            async def bounded_lookup(key):
                async with semaphore:
                    try:
                        return key, await asyncio.wait_for(lookup(*key), 12.0)
                    except asyncio.TimeoutError:
                        _LOG.warning("Emby import verification timed out kind=%s tmdb=%s", *key)
                        return key, None
            keys = list(dict.fromkeys((infer_media_kind(mark), str(mark.get("tmdb_id") or "")) for mark in marks))
            current_by_key = dict(await asyncio.gather(*(bounded_lookup(key) for key in keys)))
            result = []
            for mark in marks:
                kind, tmdb = infer_media_kind(mark), str(mark.get("tmdb_id") or "")
                current = current_by_key[(kind, tmdb)]
                if current is None:
                    diagnostics["unknown"] += 1
                    continue
                if kind == "movie":
                    if not current:
                        result.append(mark)
                else:
                    remaining = set(mark.get("episodes") or []) - current.get(str(mark.get("season_number")), set())
                    if remaining:
                        result.append({**mark, "episodes": sorted(remaining)})
            if len(_EMBY_MARK_CACHE) > 1024:
                now = time.monotonic()
                for key in list(_EMBY_MARK_CACHE):
                    if now - _EMBY_MARK_CACHE[key][0] >= 30:
                        _EMBY_MARK_CACHE.pop(key, None)
            diagnostics["pending"] = len(result)
            diagnostics["already_imported"] = len(marks) - len(result) - diagnostics["unknown"]
            return result
    finally:
        diagnostics["seconds"] = round(time.monotonic() - started, 3)
        _EMBY_MARK_DIAGNOSTICS.clear()
        _EMBY_MARK_DIAGNOSTICS.update(diagnostics)
        await emby.close()


def install_gap_transfer_marks_route(app):
    path = "/api/gaps/transfer-marks"
    if any(getattr(route, "path", "") == path for route in app.routes):
        return

    from .subaccount_read_permissions import require_gaps_read
    from overlay.refiner_engine.database import list_recent_gap_transfer_marks

    async def list_transfer_marks():
        marks = await list_recent_gap_transfer_marks(limit=2000)
        from .gaps_quick_import import list_quick_import_marks

        marks.extend(list_quick_import_marks())
        from .gap_import_coverage import expand_transfer_mark

        expanded: list[dict[str, Any]] = []
        for mark in marks:
            expanded.extend(expand_transfer_mark(mark))
        quick_pending = _verified_quick_import_marks(marks)
        from .gap_cloud115_pending import (
            cloud115_pending_movie_marks,
            cloud115_pending_tv_marks,
        )
        organised, transferred_movies, transferred_tv = await asyncio.gather(
            _organised_marks(expanded),
            cloud115_pending_movie_marks(marks),
            cloud115_pending_tv_marks(marks),
        )
        organised_movies = {str(mark.get("tmdb_id")) for mark in organised
                            if mark.get("media_kind") == "movie"}
        organised_tv = {
            (
                str(mark.get("tmdb_id") or ""),
                str(mark.get("season_number") or ""),
            )
            for mark in organised
            if mark.get("media_kind") == "tv"
        }
        pending = organised + quick_pending + [
            mark for mark in transferred_movies
            if str(mark.get("tmdb_id")) not in organised_movies
        ] + [
            mark for mark in transferred_tv
            if (
                str(mark.get("tmdb_id") or ""),
                str(mark.get("season_number") or ""),
            ) not in organised_tv
        ]
        data = await _filter_already_imported_marks(pending)
        return JSONResponse(
            {"status": "success", "data": data, "verification": dict(_EMBY_MARK_DIAGNOSTICS)},
            headers={"Cache-Control": "no-store"},
        )

    app.add_api_route(
        path,
        list_transfer_marks,
        methods=["GET"],
        dependencies=[Depends(require_gaps_read)],
        include_in_schema=False,
    )
