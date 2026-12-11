# ep-gap-series-boxset-id-v262
"""Movie collection gap detection used by the native gaps scanner.

The module is deliberately independent from the large vendor-derived router.
The router supplies its existing Emby pagination helper, while this module
owns only TMDb collection metadata and movie-series result shaping.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Awaitable, Callable

import httpx
from overlay.gap_read_coordination import GatewayAsyncClient, background_reads

from overlay.refiner_engine.config import settings
from overlay.refiner_engine.inventory_evidence import real_media, provider_id

logger = logging.getLogger(__name__)

TMDB_API_BASE = "https://api.themoviedb.org/3"
TMDB_COLLECTION_CACHE_TTL_SECONDS = 24 * 60 * 60
TMDB_COLLECTION_REQUEST_TIMEOUT_SECONDS = 12.0
TMDB_COLLECTION_REQUEST_CONCURRENCY = 6
TMDB_COLLECTION_MAX_PARTS = 100
TMDB_COLLECTION_FAILURE_LIMIT = 3
TMDB_COLLECTION_CIRCUIT_OPEN_SECONDS = 180
EMBY_BOXSET_MEMBER_CONCURRENCY = 8

_collection_parts_cache: dict[int, tuple[list[dict], float]] = {}
_cache_loaded = False
_cache_dirty = False
_cache_lock = asyncio.Lock()
_failure_count = 0
_circuit_open_until = 0.0

FetchAllItems = Callable[..., Awaitable[list[dict]]]


def is_movie_collection_gap_item(item: dict | None) -> bool:
    return isinstance(item, dict) and str(item.get("media_kind") or "").strip().lower() == "movie"


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(value)
    except (TypeError, ValueError):
        return default


def _runtime_api_key() -> str:
    api_key = str(getattr(settings, "tmdb_api_key", "") or "").strip()
    if api_key:
        return api_key
    try:
        from app.core.config import cfg

        getter = getattr(cfg, "get", None)
        value = getter("tmdb_api_key", "") if callable(getter) else getattr(cfg, "tmdb_api_key", "")
        return str(value or "").strip()
    except Exception:
        return ""


def _runtime_proxy_url() -> str:
    proxy = str(getattr(settings, "proxy", "") or "").strip()
    if proxy:
        return proxy
    try:
        from app.core.config import cfg

        getter = getattr(cfg, "get", None)
        value = getter("proxy_url", "") if callable(getter) else getattr(cfg, "proxy_url", "")
        return str(value or "").strip()
    except Exception:
        return ""


def _cache_path() -> Path:
    return Path(str(settings.db_path or "/workspace/data/refiner/refiner.db")).parent / "tmdb_movie_collections.json"


def _movie_tmdb_id(movie: dict) -> int:
    return _safe_int(provider_id(movie), 0)


def _collection_id_from_item(item: dict, *, is_box_set: bool = False) -> int:
    provider_ids = item.get("ProviderIds") or {}
    if isinstance(provider_ids, dict):
        for key, value in provider_ids.items():
            normalized = re.sub(r"[^a-z0-9]+", "", str(key or "").lower())
            if normalized in {"tmdbcollection", "tmdbcollectionid", "themoviedbcollection"}:
                collection_id = _safe_int(value, 0)
                if collection_id > 0:
                    return collection_id
            if is_box_set and normalized in {"tmdb", "tmdbid", "themoviedb"}:
                collection_id = _safe_int(value, 0)
                if collection_id > 0:
                    return collection_id

    for key in ("TmdbCollection", "TmdbCollectionId", "TmdbCollectionID"):
        collection_id = _safe_int(item.get(key), 0)
        if collection_id > 0:
            return collection_id
    return 0


def _normalise_media_path(value: Any) -> str:
    path = str(value or "").strip().replace("\\", "/").rstrip("/")
    return path.casefold()


def _movie_library_for_item(movie: dict, libraries: list[dict]) -> dict | None:
    movie_path = _normalise_media_path(movie.get("Path"))
    best: tuple[int, dict] | None = None
    has_locations = False
    for library in libraries:
        for location in library.get("Locations") or []:
            normalized = _normalise_media_path(location)
            if not normalized:
                continue
            has_locations = True
            if movie_path == normalized or movie_path.startswith(f"{normalized}/"):
                candidate = (len(normalized), library)
                if best is None or candidate[0] > best[0]:
                    best = candidate
    if best is not None:
        return best[1]
    # Tests and older Emby builds may omit Locations. Never use this fallback
    # when real library roots exist, otherwise excluded libraries could leak in.
    if not has_locations and len(libraries) == 1:
        return libraries[0]
    return None


def _part_title(part: dict) -> str:
    return str(
        part.get("title")
        or part.get("name")
        or part.get("original_title")
        or part.get("original_name")
        or ""
    ).strip()


def _normalise_parts(parts: Any) -> list[dict]:
    normalized: list[dict] = []
    for raw in parts if isinstance(parts, list) else []:
        if not isinstance(raw, dict):
            continue
        tmdb_id = _safe_int(raw.get("id") or raw.get("tmdb_id"), 0)
        if tmdb_id <= 0:
            continue
        normalized.append(
            {
                "tmdb_id": tmdb_id,
                "title": _part_title(raw),
                "release_date": str(raw.get("release_date") or raw.get("PremiereDate") or "").strip(),
                "poster_path": str(raw.get("poster_path") or raw.get("PosterPath") or "").strip(),
            }
        )
        if len(normalized) >= TMDB_COLLECTION_MAX_PARTS:
            break
    normalized.sort(
        key=lambda item: (
            str(item.get("release_date") or "9999-12-31"),
            _safe_int(item.get("tmdb_id"), 0),
        )
    )
    for index, item in enumerate(normalized, start=1):
        item["collection_order"] = index
    return normalized


def _part_released(part: dict) -> bool:
    release_date = str(part.get("release_date") or part.get("PremiereDate") or "").strip()
    if not release_date:
        return False
    try:
        return datetime.fromisoformat(release_date[:10]).date() <= datetime.now().date()
    except ValueError:
        return False


async def _ensure_cache_loaded() -> None:
    global _cache_loaded
    if _cache_loaded:
        return
    async with _cache_lock:
        if _cache_loaded:
            return

        def read() -> dict:
            try:
                return json.loads(_cache_path().read_text(encoding="utf-8"))
            except (FileNotFoundError, OSError, json.JSONDecodeError):
                return {}

        payload = await asyncio.to_thread(read)
        now = time.time()
        # Version 1 contains 14-day expiry times; rebuild under the 1-day policy.
        if isinstance(payload, dict) and payload.get("version") == 2:
            for raw_id, entry in (payload.get("collection_parts") or {}).items():
                if not isinstance(entry, dict):
                    continue
                collection_id = _safe_int(raw_id, 0)
                expires_at = _safe_int(entry.get("expires_at"), 0)
                if collection_id > 0 and expires_at > now and isinstance(entry.get("parts"), list):
                    _collection_parts_cache[collection_id] = (
                        _normalise_parts(entry["parts"]),
                        float(expires_at),
                    )
        _cache_loaded = True


async def _flush_cache() -> None:
    global _cache_dirty
    if not _cache_dirty:
        return
    async with _cache_lock:
        if not _cache_dirty:
            return
        now = time.time()
        payload = {
            "version": 2,
            "collection_parts": {
                str(collection_id): {"expires_at": expires_at, "parts": parts}
                for collection_id, (parts, expires_at) in _collection_parts_cache.items()
                if expires_at > now
            },
        }

        def write() -> None:
            path = _cache_path()
            path.parent.mkdir(parents=True, exist_ok=True)
            temporary = path.with_name(f"{path.name}.tmp")
            temporary.write_text(
                json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                encoding="utf-8",
            )
            os.replace(temporary, path)

        try:
            await asyncio.to_thread(write)
            _cache_dirty = False
        except OSError as exc:
            logger.warning("[Gaps] TMDb 电影系列缓存写入失败: %s", type(exc).__name__)


def _cached_collection_parts(collection_id: int) -> tuple[bool, list[dict]]:
    global _cache_dirty
    cached = _collection_parts_cache.get(collection_id)
    if not cached:
        return False, []
    parts, expires_at = cached
    if expires_at <= time.time():
        _collection_parts_cache.pop(collection_id, None)
        _cache_dirty = True
        return False, []
    return True, [dict(item) for item in parts]


def _cache_collection_parts(collection_id: int, parts: list[dict]) -> None:
    global _cache_dirty
    _collection_parts_cache[collection_id] = (
        [dict(item) for item in parts],
        time.time() + TMDB_COLLECTION_CACHE_TTL_SECONDS,
    )
    _cache_dirty = True


def _requests_allowed() -> bool:
    return time.time() >= _circuit_open_until


def _record_failure(status_code: int = 0) -> None:
    global _failure_count, _circuit_open_until
    _failure_count += 1
    if status_code == 429 or _failure_count >= TMDB_COLLECTION_FAILURE_LIMIT:
        _circuit_open_until = time.time() + TMDB_COLLECTION_CIRCUIT_OPEN_SECONDS
        _failure_count = 0
        logger.warning("[Gaps] TMDb 电影系列查询暂时熔断，继续使用已缓存结果")


def _record_success() -> None:
    global _failure_count
    _failure_count = 0


async def _fetch_collection_parts(
    collection_id: int,
    client: httpx.AsyncClient,
    api_key: str,
    *, force_refresh: bool = False,
) -> tuple[list[dict], bool]:
    cache_hit, cached = _cached_collection_parts(collection_id)
    if cache_hit and not force_refresh:
        return cached, True
    if not _requests_allowed():
        return [], False
    try:
        response = await client.get(
            f"{TMDB_API_BASE}/collection/{collection_id}",
            params={"api_key": api_key, "language": "zh-CN"},
        )
        if response.status_code == 404:
            # Some Emby BoxSets carry a stale or non-collection TMDb id. A
            # confirmed 404 is authoritative and must not poison the whole scan.
            _record_success()
            _cache_collection_parts(collection_id, [])
            return [], True
        if response.status_code >= 400:
            _record_failure(response.status_code)
            logger.info("[Gaps] TMDb 电影系列片单读取失败: collection=%s http=%s", collection_id, response.status_code)
            return [], False
        response.raise_for_status()
        payload = response.json()
    except Exception as exc:
        _record_failure()
        logger.info("[Gaps] TMDb 电影系列片单读取失败: collection=%s %s", collection_id, type(exc).__name__)
        return [], False
    _record_success()
    parts = _normalise_parts(payload.get("parts") if isinstance(payload, dict) else [])
    _cache_collection_parts(collection_id, parts)
    return parts, True


async def resolve_emby_boxset_movie_collections(
    emby: Any,
    movie_libraries: list[tuple[dict, list[dict]]],
    fetch_all_items: FetchAllItems,
    *,
    include_library_movies: bool = False,
) -> tuple[dict[int, list[dict]], dict[int, dict], bool]:
    """Build the movie inventory only from Emby BoxSet members."""
    libraries = [
        dict(library)
        for library, _movies in movie_libraries
        if isinstance(library, dict)
    ]
    if not libraries:
        return {}, {}, True

    try:
        boxsets = await fetch_all_items(
            emby,
            parent_id="",
            include_types="BoxSet",
            fields="ProviderIds,Name,CollectionName,ChildCount",
            limit=200,
        )
    except Exception as exc:
        logger.info("[Gaps] Emby BoxSet 读取失败，将保留旧电影系列结果: %s", type(exc).__name__)
        return {}, {}, False

    candidates: list[tuple[str, dict]] = []
    for boxset in boxsets or []:
        if not isinstance(boxset, dict):
            continue
        boxset_id = str(boxset.get("Id") or "").strip()
        collection_id = _collection_id_from_item(boxset, is_box_set=True)
        if not boxset_id or collection_id <= 0:
            continue
        candidates.append((boxset_id, boxset))

    async def read_members(boxset_id: str, boxset: dict) -> tuple[str, dict, list[dict], bool]:
        collection_id = _collection_id_from_item(boxset, is_box_set=True)
        collection = {
            "id": collection_id,
            "emby_id": boxset_id,
            "name": str(boxset.get("Name") or boxset.get("CollectionName") or "").strip(),
        }
        try:
            members = await fetch_all_items(
                emby,
                parent_id=boxset_id,
                include_types="Movie",
                fields=(
                    "ProviderIds,Name,Path,ParentId,ProductionYear,PremiereDate,"
                    "DateCreated,Overview,MediaSources,LocationType,IsMissing,IsVirtualItem"
                ),
                limit=300,
            )
        except Exception as exc:
            logger.info("[Gaps] Emby BoxSet 成员读取失败: boxset=%s %s", boxset_id, type(exc).__name__)
            return boxset_id, collection, [], False
        return (
            boxset_id,
            collection,
            [item for item in (members or []) if isinstance(item, dict)],
            True,
        )

    records_by_tmdb: dict[int, list[dict]] = defaultdict(list)
    collection_by_movie: dict[int, dict] = {}
    healthy = True
    semaphore = asyncio.Semaphore(EMBY_BOXSET_MEMBER_CONCURRENCY)

    async def read_limited(boxset_id: str, boxset: dict) -> tuple[str, dict, list[dict], bool]:
        async with semaphore:
            return await read_members(boxset_id, boxset)

    member_batches = await asyncio.gather(
        *(read_limited(boxset_id, boxset) for boxset_id, boxset in candidates),
        return_exceptions=True,
    )
    for batch in member_batches:
        if isinstance(batch, Exception):
            healthy = False
            logger.info("[Gaps] Emby BoxSet 并发读取失败: %s", type(batch).__name__)
            continue
        boxset_id, collection, members, members_healthy = batch
        healthy = healthy and members_healthy
        for member in members:
            movie_tmdb_id = _movie_tmdb_id(member)
            library = _movie_library_for_item(member, libraries)
            if movie_tmdb_id <= 0 or library is None or not real_media(member):
                continue
            records_by_tmdb[movie_tmdb_id].append(
                {"library": library, "movie": dict(member)}
            )
            collection_by_movie.setdefault(movie_tmdb_id, collection)

    # A movie can belong to a different Emby BoxSet than the collection's
    # anchor (or to no BoxSet at all) while still being present in the enabled
    # movie library.  The old inventory only retained BoxSet members, so a
    # collection such as 人狼游戏 was reported with false gaps when its other
    # four films were filed under separate BoxSets.  Keep the BoxSet-derived
    # collection groups above, but merge a complete library movie index into
    # the TMDB record map so the scanner can match every released collection
    # part against the actual Emby inventory.
    if include_library_movies and collection_by_movie:
        all_records_by_tmdb: dict[int, list[dict]] = defaultdict(list)

        async def read_library_movies(library: dict) -> tuple[dict, list[dict], bool]:
            library_id = str(library.get("ItemId") or "").strip()
            if not library_id:
                return library, [], False
            try:
                items = await fetch_all_items(
                    emby,
                    parent_id=library_id,
                    include_types="Movie",
                    fields=(
                        "ProviderIds,Name,Path,ParentId,ProductionYear,PremiereDate,"
                        "DateCreated,Overview,MediaSources,LocationType,IsMissing,IsVirtualItem"
                    ),
                    limit=300,
                )
            except Exception as exc:
                logger.info(
                    "[Gaps] Emby 电影库读取失败: library=%s %s",
                    library_id,
                    type(exc).__name__,
                )
                return library, [], False
            records: list[dict] = []
            for movie in items or []:
                if not isinstance(movie, dict):
                    continue
                tmdb_id = _movie_tmdb_id(movie)
                if tmdb_id <= 0 or not real_media(movie):
                    continue
                resolved_library = _movie_library_for_item(movie, libraries)
                if resolved_library is None:
                    continue
                records.append({"library": resolved_library, "movie": dict(movie)})
            return library, records, True

        library_batches = await asyncio.gather(
            *(read_library_movies(library) for library, _movies in movie_libraries),
            return_exceptions=True,
        )
        for batch in library_batches:
            if isinstance(batch, Exception):
                healthy = False
                logger.info("[Gaps] Emby 电影库并发读取失败: %s", type(batch).__name__)
                continue
            _library, records, records_healthy = batch
            healthy = healthy and records_healthy
            for record in records:
                tmdb_id = _movie_tmdb_id(record.get("movie") or {})
                if tmdb_id > 0:
                    all_records_by_tmdb[tmdb_id].append(record)

        for tmdb_id, records in all_records_by_tmdb.items():
            known = {
                str((record.get("movie") or {}).get("Id") or "")
                for record in records_by_tmdb.get(tmdb_id, [])
            }
            for record in records:
                movie_id = str((record.get("movie") or {}).get("Id") or "")
                if movie_id and movie_id in known:
                    continue
                records_by_tmdb[tmdb_id].append(record)
                if movie_id:
                    known.add(movie_id)
    return dict(records_by_tmdb), collection_by_movie, healthy


def _movie_target_id(collection_id: int, movie_tmdb_id: int) -> str:
    return f"movie-collection:{collection_id}:movie:{movie_tmdb_id}"


async def _read_collection_movie_inventory(
    emby: Any,
    movie_libraries: list[tuple[dict, list[dict]]],
    parts: list[dict],
    fetch_all_items: FetchAllItems,
) -> tuple[dict[int, list[dict]], bool]:
    """Read every enabled library, but only for this collection's TMDb IDs.

    The supplied pagination helper must validate the complete filtered result.
    A failed or unsupported filter is not evidence that a movie is absent.
    """
    ids = sorted({_safe_int(part.get("tmdb_id"), 0) for part in parts} - {0})
    libraries = [library for library, _ in movie_libraries]
    if not ids:
        return {}, True

    async def read_library(library: dict) -> list[dict]:
        library_id = str(library.get("ItemId") or "").strip()
        if not library_id:
            raise RuntimeError("Movie library has no ID")
        rows = await fetch_all_items(
            emby, parent_id=library_id, include_types="Movie",
            fields=("ProviderIds,Name,Path,ParentId,ProductionYear,PremiereDate,"
                    "DateCreated,Overview,MediaSources,LocationType,IsMissing,IsVirtualItem"),
            limit=300, provider_ids=ids,
        )
        if any(_movie_tmdb_id(row) not in ids for row in rows):
            raise RuntimeError("Emby did not honor the movie provider filter")
        return rows

    batches = await asyncio.gather(
        *(read_library(library) for library in libraries), return_exceptions=True,
    )
    records: dict[int, list[dict]] = defaultdict(list)
    healthy = True
    for batch in batches:
        if isinstance(batch, Exception):
            healthy = False
            logger.info("[Gaps] 单系列电影库存读取失败，保留旧结果: %s", type(batch).__name__)
            continue
        for movie in batch:
            library = _movie_library_for_item(movie, libraries)
            if library is not None and real_media(movie):
                records[_movie_tmdb_id(movie)].append({"library": library, "movie": movie})
    return dict(records), healthy


def _reset_cache_for_tests() -> None:
    """Reset process-local state for package tests."""
    global _cache_loaded, _cache_dirty, _failure_count, _circuit_open_until
    _collection_parts_cache.clear()
    _cache_loaded = False
    _cache_dirty = False
    _failure_count = 0
    _circuit_open_until = 0.0


async def scan_movie_collection_gaps(
    emby: Any,
    movie_libraries: list[tuple[dict, list[dict]]],
    ignored: set[str],
    fetch_all_items: FetchAllItems,
    *,
    api_key: str = "",
    proxy_url: str = "",
    force_refresh: bool = False,
    target_collection_id: int = 0,
) -> tuple[list[dict], bool]:
    """Return missing released predecessors and whether the scan was complete."""
    # Only Emby BoxSet collections are eligible. Avoid probing every ordinary
    # movie through TMDb, which is slower and produces collections the user
    # did not curate in Emby.
    records_by_tmdb, collection_by_movie, healthy = await resolve_emby_boxset_movie_collections(
        emby,
        movie_libraries,
        fetch_all_items,
        include_library_movies=not target_collection_id,
    )
    if not records_by_tmdb:
        return [], healthy

    await _ensure_cache_loaded()
    runtime_key = str(api_key or "").strip() or _runtime_api_key()
    runtime_proxy = str(proxy_url or "").strip() or _runtime_proxy_url()

    parts_by_collection: dict[int, list[dict]] = {}
    try:
        semaphore = asyncio.Semaphore(TMDB_COLLECTION_REQUEST_CONCURRENCY)
        client_kwargs: dict[str, Any] = {
            "timeout": TMDB_COLLECTION_REQUEST_TIMEOUT_SECONDS,
            "follow_redirects": False,
        }
        if runtime_proxy:
            client_kwargs["proxy"] = runtime_proxy

        collection_ids = sorted(
            {
                _safe_int(collection.get("id"), 0)
                for collection in collection_by_movie.values()
                if _safe_int(collection.get("id"), 0) > 0
            }
        )
        missing_part_ids: list[int] = []
        for collection_id in collection_ids:
            cache_hit, cached_parts = _cached_collection_parts(collection_id)
            if cache_hit and not force_refresh:
                parts_by_collection[collection_id] = cached_parts
            else:
                missing_part_ids.append(collection_id)

        if missing_part_ids and not runtime_key:
            healthy = False
        elif missing_part_ids and runtime_key:
            async with GatewayAsyncClient(**client_kwargs) as client:

                async def resolve_parts(collection_id: int) -> tuple[int, list[dict], bool]:
                    async with semaphore:
                        parts, ok = await _fetch_collection_parts(collection_id, client, runtime_key, force_refresh=force_refresh)
                        return collection_id, parts, ok

                for collection_id, parts, ok in await asyncio.gather(
                    *(resolve_parts(collection_id) for collection_id in missing_part_ids)
                ):
                    healthy = healthy and ok
                    if ok:
                        parts_by_collection[collection_id] = parts
    finally:
        await _flush_cache()

    if target_collection_id:
        parts = parts_by_collection.get(target_collection_id) or []
        target_collection = next(
            (value for value in collection_by_movie.values()
             if _safe_int(value.get("id"), 0) == target_collection_id), None,
        )
        current_records, inventory_healthy = await _read_collection_movie_inventory(
            emby, movie_libraries, parts, fetch_all_items,
        )
        healthy = healthy and inventory_healthy
        # Fresh library membership is authoritative over stale BoxSet members.
        # Keep the BoxSet-derived groups, but revalidate their real inventory.
        records_by_tmdb = current_records
        collection_by_movie = {
            movie_id: target_collection for movie_id in current_records
        } if target_collection else {}

    groups: dict[int, dict] = {}
    for movie_tmdb_id, collection in collection_by_movie.items():
        collection_id = _safe_int(collection.get("id"), 0)
        if collection_id <= 0 or collection_id not in parts_by_collection:
            continue
        group = groups.setdefault(
            collection_id,
            {
                "name": str(collection.get("name") or "").strip(),
                "emby_id": str(collection.get("emby_id") or "").strip(),
                "present_tmdb_ids": set(),
                "records_by_tmdb": {},
            },
        )
        if not group["name"] and collection.get("name"):
            group["name"] = str(collection.get("name") or "").strip()
        if not group["emby_id"] and collection.get("emby_id"):
            group["emby_id"] = str(collection.get("emby_id") or "").strip()
        group["present_tmdb_ids"].add(movie_tmdb_id)
        group["records_by_tmdb"][movie_tmdb_id] = records_by_tmdb[movie_tmdb_id]

    # Once TMDB gives us the complete collection parts, use the full movie
    # inventory above to recognise parts stored under another BoxSet.  The
    # group itself still comes only from an Emby BoxSet, so ordinary movies do
    # not create unsolicited collections.
    for collection_id, group in groups.items():
        parts = parts_by_collection.get(collection_id) or []
        for part in parts:
            movie_tmdb_id = _safe_int(part.get("tmdb_id"), 0)
            if movie_tmdb_id <= 0 or movie_tmdb_id not in records_by_tmdb:
                continue
            group["present_tmdb_ids"].add(movie_tmdb_id)
            group["records_by_tmdb"][movie_tmdb_id] = records_by_tmdb[movie_tmdb_id]

    results: list[dict] = []
    ignored_ids = {str(value or "").strip() for value in ignored if str(value or "").strip()}
    for collection_id, group in groups.items():
        parts = parts_by_collection.get(collection_id) or []
        released_parts = [part for part in parts if _part_released(part)]
        present_ids = set(group.get("present_tmdb_ids") or set())
        present_parts = [part for part in released_parts if _safe_int(part.get("tmdb_id"), 0) in present_ids]
        if not present_parts:
            continue
        latest_present = max(present_parts, key=lambda part: _safe_int(part.get("collection_order"), 0))
        missing_parts = [
            part
            for part in released_parts
            if _safe_int(part.get("tmdb_id"), 0) not in present_ids
        ]
        if not missing_parts:
            continue

        series_id = f"movie-collection:{collection_id}"
        if series_id in ignored_ids:
            continue
        latest_tmdb_id = _safe_int(latest_present.get("tmdb_id"), 0)
        anchor_records = (group.get("records_by_tmdb") or {}).get(latest_tmdb_id) or []
        anchor_record = anchor_records[0] if anchor_records else {}
        anchor = anchor_record.get("movie") or {}
        anchor_library = anchor_record.get("library") or {}
        collection_name = str(group.get("name") or "").strip() or f"{anchor.get('Name') or '电影'} 系列"

        gaps: list[dict] = []
        for part in missing_parts:
            missing_tmdb_id = _safe_int(part.get("tmdb_id"), 0)
            target_id = _movie_target_id(collection_id, missing_tmdb_id)
            if target_id in ignored_ids:
                continue
            release_date = str(part.get("release_date") or "")
            gaps.append(
                {
                    "id": target_id,
                    "season": 0,
                    "episode": 0,
                    "title": _part_title(part) or f"系列第 {_safe_int(part.get('collection_order'), 0)} 部",
                    "date": release_date,
                    "year": release_date[:4] if release_date else "",
                    "status": 0,
                    "source": "tmdb_collection",
                    "media_kind": "movie",
                    "missing_kind": "movie",
                    "season_missing": False,
                    "tmdb_id": str(missing_tmdb_id),
                    "movie_tmdb_id": str(missing_tmdb_id),
                    "collection_id": str(collection_id),
                    "collection_name": collection_name,
                    "collection_order": _safe_int(part.get("collection_order"), 0),
                    "poster_path": str(part.get("poster_path") or ""),
                }
            )
        if not gaps:
            continue

        library_ids: list[str] = []
        library_names: list[str] = []
        for records in (group.get("records_by_tmdb") or {}).values():
            for record in records:
                library = record.get("library") or {}
                library_id = str(library.get("ItemId") or "").strip()
                library_name = str(library.get("Name") or "").strip()
                if library_id and library_id not in library_ids:
                    library_ids.append(library_id)
                if library_name and library_name not in library_names:
                    library_names.append(library_name)

        anchor_id = str(anchor.get("Id") or "").strip()
        results.append(
            {
                "series_id": series_id,
                "series_name": collection_name,
                "media_kind": "movie",
                "missing_kind": "movie_collection",
                "collection_id": str(collection_id),
                "collection_tmdb_id": str(collection_id),
                "collection_emby_id": str(group.get("emby_id") or ""),
                "anchor_tmdb_id": str(latest_tmdb_id),
                "tmdb_id": str(latest_tmdb_id),
                "imdb_id": "",
                "year": anchor.get("ProductionYear") or "",
                "overview": anchor.get("Overview") or "",
                "poster": f"/api/gaps/poster/{anchor_id}" if anchor_id else "",
                "anchor_item_id": anchor_id,
                "library_id": str(anchor_library.get("ItemId") or ""),
                "library_name": str(anchor_library.get("Name") or ""),
                "library_ids": library_ids,
                "library_names": library_names,
                "present_movie_count": len(present_ids),
                "released_movie_count": len(released_parts),
                "gap_count": len(gaps),
                "gaps": gaps,
                # Keep the explicit movie contract alongside the historical
                # generic `gaps` field so old and new clients can coexist.
                "missing_movies": [dict(gap) for gap in gaps],
            }
        )
    return results, healthy
