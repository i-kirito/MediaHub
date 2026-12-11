"""Verify transferred movies still present in the configured 115 destination.

Only names from a successful saved transfer are followed. A folder alone is
not proof: a matching, non-empty video must still be listed by 115. MoviePilot
organized destinations remain handled by gap_transfer_marks_patch.
"""
from __future__ import annotations

import asyncio
import re
import time
import unicodedata
from typing import Any

from overlay.gap_import_coverage import expand_transfer_mark

_CACHE: dict[tuple[str, str], tuple[float, list[dict] | None]] = {}
_LOCK = asyncio.Lock()
_TV_LOCK = asyncio.Lock()
_MAX_ITEMS = 500
_MAX_DIRS = 20
_VIDEO = {'.mkv', '.mp4', '.avi', '.m2ts', '.mov', '.m4v', '.ts', '.wmv', '.webm', '.mpg', '.mpeg', '.iso'}
_ALIAS_CACHE: dict[tuple[str, str], tuple[float, tuple[str, ...]]] = {}


def _name(row: dict) -> str:
    return str(row.get('n') or row.get('fn') or row.get('name') or '').strip()


def _folder(row: dict) -> bool:
    return str(row.get('fc')) == '0' or bool(row.get('cid') and not row.get('fid'))


def _normalise(value: Any) -> str:
    return re.sub(r'[\W_]', '', unicodedata.normalize('NFKC', str(value or '')).casefold())


def _without_year(value: Any) -> str:
    text = unicodedata.normalize('NFKC', str(value or ''))
    return _normalise(re.sub(r'(?<!\d)(?:19|20)\d{2}(?!\d)', '', text))


def _destination_folder(mark: dict) -> str:
    response = mark.get('response') if isinstance(mark.get('response'), dict) else {}
    data = response.get('data') if isinstance(response.get('data'), dict) else {}
    for source in (data, response):
        for key in ('_target_folder', 'target_folder_id', 'folder_id'):
            value = str(source.get(key) or '').strip()
            if re.fullmatch(r'[A-Za-z0-9_-]{1,128}', value):
                return value
    return ''


def _receive_title(mark: dict) -> str:
    """Return the folder name 115 created for the transferred share."""
    direct = str(mark.get('receive_title') or '').strip()
    if direct:
        return direct
    response = mark.get('response') if isinstance(mark.get('response'), dict) else {}
    data = response.get('data') if isinstance(response.get('data'), dict) else {}
    inner = data.get('data') if isinstance(data.get('data'), dict) else {}
    for source in (inner, data, response):
        value = str(source.get('receive_title') or '').strip()
        if value:
            return value
    return ''


def _transferred_names(mark: dict) -> set[str]:
    response = mark.get('response') or {}
    data = response.get('data') or {}
    transfer = data.get('transfer') or {}
    if not isinstance(transfer, dict) or str(transfer.get('status') or '').lower() not in {'success', 'transferred', 'ok'}:
        return set()
    names = set()
    for value in transfer.get('files') or []:
        name = str(value if isinstance(value, str) else _name(value) if isinstance(value, dict) else '').strip()
        if name and '/' not in name and '\\' not in name and name not in {'.', '..'}:
            names.add(name)
    return names


def _is_media_file(row: dict) -> bool:
    name = _name(row)
    if _folder(row) or '.' not in name or '.' + name.rsplit('.', 1)[-1].lower() not in _VIDEO:
        return False
    try:
        if int(row.get('s') or row.get('size') or 0) <= 0:
            return False
    except (ValueError, TypeError):
        return False
    if re.search(r'\b(?:sample|trailer|extras)\b|预告|花絮|样片|特典', name, re.I):
        return False
    return True


def _root_folder_matches(entry: dict, mark: dict) -> bool:
    if not _folder(entry):
        return False
    name = _name(entry)
    if not name:
        return False
    path_tmdb = set(re.findall(r'tmdb(?:id)?\s*[=:_-]\s*(\d+)', name, re.I))
    mark_tmdb = str(mark.get('tmdb_id') or '')
    if path_tmdb and mark_tmdb and path_tmdb != {mark_tmdb}:
        return False

    entry_norm = _normalise(name)
    received_norm = _normalise(_receive_title(mark))
    if received_norm and entry_norm == received_norm:
        # Season packs are often received as a bare "Season 4" folder.
        return True
    resource_title = str(mark.get('resource_title') or '').strip()
    series_name = str(mark.get('series_name') or '').strip()
    title_norm = _normalise(resource_title)
    if title_norm and entry_norm == title_norm:
        return True

    target_years = set(re.findall(r'(?<!\d)((?:19|20)\d{2})(?!\d)', resource_title))
    entry_years = set(re.findall(r'(?<!\d)((?:19|20)\d{2})(?!\d)', name))
    if target_years:
        return entry_years == target_years and _without_year(name) == _without_year(resource_title)
    if entry_years:
        return False
    series_norm = _normalise(series_name)
    return bool(series_norm and entry_norm == series_norm)


def _episode_keys(name: str, ancestors: list[str]) -> set[tuple[int, int]]:
    found = {
        (int(season), int(episode))
        for season, episode in re.findall(
            r'(?i)(?:^|[^a-z0-9])s(\d{1,3})[ ._-]*e(\d{1,4})(?:[^0-9]|$)',
            name,
        )
    }
    if found:
        return found
    season = None
    for value in reversed(ancestors):
        match = re.search(r'(?i)(?:^|[^a-z0-9])s(?:eason)?[ ._-]*(\d{1,3})(?:[^0-9]|$)', value)
        if match:
            season = int(match.group(1))
            break
    episode = re.search(r'(?i)(?:^|[^a-z0-9])e(?:p)?[ ._-]*(\d{1,4})(?:[^0-9]|$)', name)
    if season is None or episode is None:
        return set()
    return {(season, int(episode.group(1)))}


async def _tv_video_episodes(client: Any, folder_id: str, scope: str, entry: dict) -> dict[int, set[int]]:
    episodes: dict[int, set[int]] = {}
    budget = _MAX_DIRS
    visited: set[str] = set()

    async def walk(current: dict, ancestors: list[str], depth: int = 0) -> None:
        nonlocal budget
        if not _folder(current):
            if _is_media_file(current):
                for season, episode in _episode_keys(_name(current), ancestors):
                    episodes.setdefault(season, set()).add(episode)
            return
        cid = str(current.get('cid') or '')
        if not cid or depth >= 4 or cid in visited or budget <= 0:
            return
        visited.add(cid)
        budget -= 1
        rows = await _list_folder(client, cid, scope)
        for row in rows or []:
            await walk(row, [*ancestors, _name(current)], depth + 1)

    await walk(entry, [])
    return episodes


async def _verify_tv_candidates(client, folder_id: str, marks: list[dict]) -> list[dict]:
    root = await _list_folder(client, folder_id, folder_id)
    if root is None:
        return []
    result: list[dict] = []
    checked: set[tuple[str, int, tuple[int, ...]]] = set()
    for mark in marks:
        if mark.get('media_kind') != 'tv':
            continue
        try:
            season = int(mark.get('season_number'))
        except (TypeError, ValueError):
            continue
        selected = sorted({
            int(value) for value in mark.get('episodes') or []
            if str(value).isdigit() and int(value) > 0
        })
        key = (str(mark.get('tmdb_id') or ''), season, tuple(selected))
        if key in checked:
            continue
        checked.add(key)
        for entry in root:
            if not _root_folder_matches(entry, mark):
                continue
            found = await _tv_video_episodes(client, folder_id, folder_id, entry)
            season_episodes = found.get(season, set())
            if selected:
                if not set(selected).issubset(season_episodes):
                    continue
                covered = selected
            else:
                covered = sorted(episode for episode in season_episodes if episode > 0)
                if not covered:
                    continue
            result.append({
                **mark,
                'episodes': covered,
                'waiting_import': True,
                'cloud115_present': True,
                'presence_verified': True,
                'mp_organized': False,
                'presence_source': 'cloud115_transfer_destination',
            })
            break
    return result


def _matches_video(row: dict, ancestors: list[str], mark: dict, target: dict,
                   aliases: tuple[str, ...] = ()) -> bool:
    if not _is_media_file(row):
        return False
    name = _name(row)
    path = '/'.join([*ancestors, name])
    explicit = re.findall(r'tmdb(?:id)?\s*[=:_-]\s*(\d+)', path, re.I)
    tmdb = str(mark.get('tmdb_id') or '')
    if explicit:
        return set(explicit) == {tmdb}
    title = _normalise(target.get('title') or mark.get('series_name'))
    year = str(target.get('year') or str(target.get('date') or '')[:4])
    filename_years = set(re.findall(r'(?<!\d)((?:19|20)\d{2})(?!\d)', name))
    if filename_years and year not in filename_years:
        return False
    # Avoid same-name remakes and generic video files inside collection packs.
    if not (re.fullmatch(r'(?:19|20)\d{2}', year)
            and re.search(r'(?<!\d)' + year + r'(?!\d)', path)):
        return False
    if title and len(title) >= 2 and title in _normalise(path):
        return True
    # Aliases come only from this TMDB movie, not from the submitted resource.
    # Match a complete title before its year; "Prey" must not match
    # "Birds of Prey" or "Prey 2" merely because the substring occurs.
    accepted = {_normalise(alias) for alias in aliases if len(_normalise(alias)) >= 2}
    for component in [*ancestors, name]:
        prefix = re.split(r'(?<!\d)(?:19|20)\d{2}(?!\d)', component, maxsplit=1)[0]
        if _normalise(prefix) in accepted:
            return True
    return False


def _validated_aliases(payload: Any, tmdb: str, year: str) -> tuple[str, ...]:
    if (not isinstance(payload, dict) or str(payload.get('id')) != tmdb
            or str(payload.get('release_date') or '')[:4] != year):
        return ()
    values = [payload.get('title'), payload.get('original_title')]
    alternatives = payload.get('alternative_titles')
    if isinstance(alternatives, dict) and isinstance(alternatives.get('titles'), list):
        values.extend(row.get('title') for row in alternatives['titles'][:100] if isinstance(row, dict))
    return tuple(dict.fromkeys(value.strip() for value in values
                               if isinstance(value, str) and 2 <= len(value.strip()) <= 300))


async def _movie_aliases(tmdb: str, target: dict) -> tuple[str, ...]:
    year = str(target.get('year') or str(target.get('date') or '')[:4])
    if not tmdb.isdigit() or int(tmdb) <= 0 or not re.fullmatch(r'(?:19|20)\d{2}', year):
        return ()
    key = (tmdb, year)
    cached = _ALIAS_CACHE.get(key)
    if cached and time.monotonic() < cached[0]:
        return cached[1]
    aliases = ()
    try:
        import httpx
        from overlay.refiner_engine.movie_collection_gaps import (
            _runtime_api_key, _runtime_proxy_url, TMDB_API_BASE,
        )
        api_key = _runtime_api_key()
        if not api_key:
            return ()
        async with httpx.AsyncClient(proxy=_runtime_proxy_url() or None, timeout=2.5) as client:
            response = await client.get(f'{TMDB_API_BASE}/movie/{tmdb}', params={
                'api_key': api_key, 'language': 'en-US', 'append_to_response': 'alternative_titles',
            })
            response.raise_for_status()
            aliases = _validated_aliases(response.json(), tmdb, year)
    except Exception:
        pass  # Metadata failure does not turn an unrelated filename into evidence.
    _ALIAS_CACHE[key] = (time.monotonic() + (86400 if aliases else 30), aliases)
    if len(_ALIAS_CACHE) > 256:
        _ALIAS_CACHE.pop(min(_ALIAS_CACHE, key=lambda item: _ALIAS_CACHE[item][0]), None)
    return aliases


async def _list_folder(client, folder_id: str, scope: str) -> list[dict] | None:
    key = (scope, folder_id)
    cached = _CACHE.get(key)
    if cached and time.monotonic() - cached[0] < (3.0 if cached[1] is None else 30.0):
        return cached[1]
    result = None
    try:
        rows, seen, expected, offset = [], set(), None, 0
        while expected is None or offset < expected:
            page = await client.list_files(folder_id, limit=115, offset=offset)
            if not isinstance(page, dict) or page.get('state') is not True or not isinstance(page.get('data'), list):
                break
            total = int(page.get('count', -1))
            if total < 0 or total > _MAX_ITEMS or (expected is not None and total != expected):
                break
            expected, batch = total, page['data']
            if not batch and offset < total:
                break
            identities = [('d:' if _folder(row) else 'f:') + str(row.get('cid') if _folder(row) else row.get('fid') or '') for row in batch]
            if any(value.endswith(':') or value in seen for value in identities) or len(set(identities)) != len(identities):
                break
            seen.update(identities)
            rows.extend(batch)
            offset += len(batch)
            if offset == total:
                result = rows
                break
            if offset > total:
                break
    except Exception:
        result = None
    _CACHE[key] = (time.monotonic(), result)
    if len(_CACHE) > 256:
        oldest = min(_CACHE, key=lambda item: _CACHE[item][0])
        _CACHE.pop(oldest, None)
    return result


async def _verify_candidates(client, destination: str, raw_marks: list[dict], targets: dict[str, dict]) -> list[dict]:
    candidates = []
    for raw in raw_marks:
        names = _transferred_names(raw)
        if not names:
            continue
        for mark in expand_transfer_mark(raw):
            if mark.get('media_kind') == 'movie' and str(mark.get('tmdb_id')) in targets:
                candidates.append((mark, names))
    if not candidates:
        return []
    root = await _list_folder(client, destination, destination)
    if root is None:
        return []
    budget = _MAX_DIRS
    visited = set()

    async def videos(entry: dict, ancestors: list[str], depth: int = 0) -> list[tuple[dict, list[str]]]:
        nonlocal budget
        if not _folder(entry):
            return [(entry, ancestors)]
        cid = str(entry.get('cid') or '')
        if not cid or depth >= 4:
            return []
        if cid not in visited:
            if budget <= 0:
                return []
            visited.add(cid)
            budget -= 1
        rows = await _list_folder(client, cid, destination)
        found = []
        for row in rows or []:
            found.extend(await videos(row, [*ancestors, _name(entry)], depth + 1))
        return found

    result, seen = [], set()
    aliases_by_movie = {}
    alias_budget = 4.0  # Bound extra metadata work without losing other verified marks.
    for mark, names in candidates:
        tmdb = str(mark['tmdb_id'])
        if tmdb in seen:
            continue
        for entry in root:
            if _name(entry) not in names:
                continue
            files = await videos(entry, [])
            matched = any(_matches_video(row, parents, mark, targets[tmdb]) for row, parents in files)
            if not matched and any(_is_media_file(row) for row, _parents in files):
                if tmdb not in aliases_by_movie:
                    aliases_by_movie[tmdb] = ()
                    if alias_budget > 0:
                        started = time.monotonic()
                        try:
                            aliases_by_movie[tmdb] = await asyncio.wait_for(
                                _movie_aliases(tmdb, targets[tmdb]), alias_budget,
                            )
                        except (TimeoutError, asyncio.TimeoutError):
                            pass
                        finally:
                            alias_budget -= time.monotonic() - started
                matched = any(_matches_video(row, parents, mark, targets[tmdb], aliases_by_movie[tmdb])
                              for row, parents in files)
            if matched:
                result.append({**mark, 'waiting_import': True, 'cloud115_present': True,
                               'presence_verified': True, 'mp_organized': False,
                               'presence_source': 'cloud115_transfer_destination'})
                seen.add(tmdb)
                break
    return result


async def cloud115_pending_movie_marks(raw_marks: list[dict]) -> list[dict]:
    from overlay.refiner_engine.database import load_gap_cache
    from overlay.refiner_engine.services.cloud115 import Cloud115Client
    from overlay.refiner_engine.config import settings

    items, _summary, _created = await load_gap_cache()
    targets = {}
    for item in items:
        if item.get('media_kind') == 'movie':
            for gap in item.get('gaps') or []:
                tmdb = str(gap.get('movie_tmdb_id') or gap.get('tmdb_id') or '')
                if tmdb.isdigit() and int(tmdb) > 0:
                    targets[tmdb] = gap
    if not targets:
        return []
    async with _LOCK:
        client = Cloud115Client()  # Sync the existing active account/destination settings.
        try:
            destination = str(settings.cloud115_folder_id or '')
            if not destination or destination == '0':
                return []  # Never search the entire drive as a fallback.
            return await asyncio.wait_for(_verify_candidates(client, destination, raw_marks, targets), 15.0)
        except Exception:
            return []  # Unknown presence is not a verified waiting state.
        finally:
            await client.close()


async def cloud115_pending_tv_marks(raw_marks: list[dict]) -> list[dict]:
    """Verify direct TV transfers in their recorded 115 destination."""

    grouped: dict[str, list[dict]] = {}
    for raw in raw_marks:
        folder_id = _destination_folder(raw)
        if not folder_id:
            continue
        for mark in expand_transfer_mark(raw):
            if mark.get('media_kind') == 'tv':
                grouped.setdefault(folder_id, []).append(mark)
    if not grouped:
        return []

    from overlay.refiner_engine.services.cloud115 import Cloud115Client

    async with _TV_LOCK:
        client = Cloud115Client()
        try:
            async def verify(folder_id: str, marks: list[dict]):
                return await _verify_tv_candidates(client, folder_id, marks)

            batches = await asyncio.wait_for(
                asyncio.gather(*(verify(folder_id, marks) for folder_id, marks in grouped.items())),
                timeout=15.0,
            )
            return [mark for batch in batches for mark in batch]
        except Exception:
            return []
        finally:
            await client.close()
