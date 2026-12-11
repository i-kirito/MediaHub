"""Scoped 115 quick-import for Gaps; reuse the user-center transfer primitives.

Jobs are durable and idempotent. A sent transfer is never automatically sent
again. Pending-library marks are emitted ONLY after destination verification.
Neither cookies nor share codes are returned by the job/status/marks APIs.
"""
from __future__ import annotations

import asyncio
import contextlib
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import logging
import os
import re
import sqlite3
import time
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, StrictInt

LOG = logging.getLogger(__name__)
DB_PATH = '/workspace/data/gaps-quick-import.sqlite3'
COVERAGE_KEY = '_gap_import_coverage'
VIDEO_SUFFIXES = {'.mp4', '.mkv', '.avi', '.ts', '.m2ts', '.mov', '.webm', '.flv'}


def _safe_failure_message(transfer_may_have_started: bool) -> str:
    # Upstream exception text may contain share codes or credentials.
    # Use fixed messages for new failures and previously persisted failures.
    if transfer_may_have_started:
        return '115 转存结果未确认，请核验目标目录；不会重复转存'
    return '分享读取或季集核验失败，未执行转存；请核对分享与所选季集后重试'


def _job_created_timestamp(job: dict) -> float:
    raw = str(job.get('created_at') or '').strip()
    try:
        value = datetime.fromisoformat(raw)
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.timestamp()
    except (TypeError, ValueError):
        return 0.0


class Payload(BaseModel):
    model_config = ConfigDict(extra='forbid')
    share_url: str = Field(min_length=1, max_length=2048)
    receive_code: str = Field(default='', max_length=16)
    media_type: Literal['movie', 'tv']
    tmdb_id: int = Field(gt=0)
    series_id: str = Field(default='', max_length=256)
    title: str = Field(min_length=1, max_length=500)
    library_name: str = Field(default='', max_length=200)
    season: int = Field(default=0, ge=0, le=99)
    seasons: list[StrictInt] = Field(default_factory=list, max_length=99)
    quick_scope: Literal['movie', 'season', 'episode']
    episodes: list[int] = Field(default_factory=list, max_length=1)


def submission(payload: Payload, parse_share) -> dict:
    data = payload.model_dump()
    data.update(parse_share(data.pop('share_url'), data.pop('receive_code')))
    kind, scope, season = data['media_type'], data['quick_scope'], data['season']
    eps = data['episodes']
    selected = sorted(set(data['seasons']))
    data['seasons'] = selected
    if kind == 'movie':
        if scope != 'movie' or season != 0 or eps or selected:
            raise ValueError('电影转存不能包含季集参数')
    elif not selected or any(n < 1 or n > 99 for n in selected) or season not in selected or scope not in {'season', 'episode'}:
        raise ValueError('请从当前剧集的 TMDB 季列表手动选择；旧页面请刷新后重试')
    elif scope == 'episode':
        if len(selected) != 1 or len(eps) != 1 or not 1 <= eps[0] <= 1000:
            raise ValueError('请选择有效的单集集数')
    elif eps:
        raise ValueError('整季转存不能包含单集参数')
    data['scope'] = scope
    return data



async def fetch_tmdb_details(tmdb_id: int) -> dict:
    # Use the same configured TMDB reader as the user center, not a fabricated
    # 1..N list and not the local Emby season inventory. Never expose credentials.
    from app.routers.media_request import get_tv_details
    return await asyncio.to_thread(get_tv_details, tmdb_id)


def normalize_tmdb_seasons(raw: dict, tmdb_id: int) -> dict:
    if not isinstance(raw, dict) or raw.get('status') != 'success' or not isinstance(raw.get('seasons'), list):
        raise ValueError('TMDB 季列表读取失败，暂不允许转存；请刷新列表重试')
    rows, seen = [], set()
    for row in raw['seasons']:
        if not isinstance(row, dict):
            raise ValueError('TMDB 季信息不完整，请重新读取')
        n = row.get('season_number')
        if isinstance(n, bool) or not isinstance(n, int):
            raise ValueError('TMDB 季号格式无效，请重新读取')
        if n == 0:
            continue  # The existing quick-import parser supports regular seasons only.
        if not 1 <= n <= 99 or n in seen:
            raise ValueError('TMDB 季信息重复或超出支持范围，请人工核对')
        seen.add(n)
        count = row.get('episode_count')
        known = isinstance(count, int) and not isinstance(count, bool) and 1 <= count <= 1000
        rows.append({'season_number': n, 'name': str(row.get('name') or f'第 {n} 季')[:200],
                     'episode_count': count if known else 0, 'selectable': known,
                     'exists_locally': bool(row.get('exists_locally'))})
    if not rows:
        raise ValueError('该剧在 TMDB 中没有可用的常规季，请核对 TMDB 编号')
    return {'tmdb_id': tmdb_id, 'seasons': sorted(rows, key=lambda s: s['season_number'])}


async def tmdb_catalog(tmdb_id: int, deps) -> dict:
    try:
        raw = await asyncio.wait_for(deps.tmdb(tmdb_id), timeout=32)
    except asyncio.CancelledError:
        raise
    except Exception:
        raise ValueError('TMDB 季列表暂时无法读取，未执行转存；请稍后重试') from None
    return normalize_tmdb_seasons(raw, tmdb_id)


async def validate_tmdb_selection(sub: dict, deps) -> dict:
    if sub['media_type'] == 'movie':
        return sub
    selected = sub.get('seasons')
    if not isinstance(selected, list) or not selected or any(type(n) is not int or not 1 <= n <= 99 for n in selected):
        raise ValueError('缺少手动选择的 TMDB 季，请刷新页面重新选择后提交')
    catalog = await tmdb_catalog(sub['tmdb_id'], deps)
    available = {r['season_number']: r for r in catalog['seasons']}
    if any(n not in available for n in selected):
        raise ValueError('所选季不在该剧当前的 TMDB 季列表中，请刷新后重新选择')
    if any(not available[n]['selectable'] for n in selected):
        raise ValueError('所选季的 TMDB 集数尚未确定，无法安全核对分享范围')
    if sub['scope'] == 'episode' and (len(selected) != 1 or len(sub['episodes']) != 1 or not 1 <= sub['episodes'][0] <= available[selected[0]]['episode_count']):
        raise ValueError('所选单集超出该 TMDB 季的有效集数范围')
    sub['_tmdb_seasons'] = {str(n): available[n] for n in selected}
    return sub


def inventory_coverage(paths: list[str], sub: dict, deps) -> dict:
    """Track actual episodes, not a guessed full season from the clicked label."""
    videos = [p for p in paths if PurePosixPath(p).suffix.lower() in deps.VIDEO]
    by_season: dict[int, set[int]] = {}
    selected = sub.get('seasons') or []
    audit = dict(sub, seasons=selected)
    numbering_mode = 'seasoned'
    if sub['media_type'] == 'movie':
        deps.verify_files(paths, audit)
        targets = [{'season_number': 0, 'episodes': []}]
    else:
        if not selected or set(map(str, selected)) != set(sub.get('_tmdb_seasons') or {}):
            raise ValueError('缺少已核验的 TMDB 季选择，未执行转存')
        parsed_videos = []
        for path in paths:
            suffix = PurePosixPath(path).suffix.lower()
            if suffix not in deps.VIDEO:
                continue
            ids = re.findall(r'tmdb(?:id)?[-= ](\d+)', path, re.I)
            if ids and any(int(n) != sub['tmdb_id'] for n in ids):
                raise ValueError('分享的影视编号与当前剧集不一致')
            name = PurePosixPath(path).name
            # No ambiguous merged-episode file may imply complete coverage.
            ep_tags = re.findall(r'(?i)(?:e|ep)(\d+)', name)
            if len(set(ep_tags)) > 1 or re.search(r'(?i)(?:e|ep)\d+\s*[-~至到]\s*(?:e|ep)?\d+|第\s*\d+\s*[-~至到]\s*\d+\s*集', name):
                raise ValueError('合并集文件的范围无法精确确认，请使用单集文件分享')
            hint = -1
            # A multi-season parent label is not a file hint. Conflicting
            # single-season folder/file labels must not be silently remapped.
            explicit_hints = set()
            for part in reversed(PurePosixPath(path).parts):
                seasons = deps.explicit_seasons(part)
                if len(seasons) == 1:
                    explicit_hints.update(seasons)
            if len(explicit_hints) > 1:
                raise ValueError('文件名与目录的季号不一致，请先修正分享中的季集命名')
            if explicit_hints:
                hint = next(iter(explicit_hints))
            season, episode = deps.parse_episode(name, hint)
            if not 1 <= season <= 99 or not 1 <= episode <= 1000:
                raise ValueError('视频季集编号无法确认，请使用包含 SxxExx 季集信息的分享')
            parsed_videos.append({
                'path': path,
                'source_season': season,
                'source_episode': episode,
            })

        ordered_seasons = sorted(selected)
        season_counts = {
            season: sub['_tmdb_seasons'][str(season)]['episode_count']
            for season in ordered_seasons
        }
        source_pairs = [(row['source_season'], row['source_episode']) for row in parsed_videos]
        continuous_total = sum(season_counts.values())
        continuous_candidate = (
            sub.get('scope') == 'season'
            and len(ordered_seasons) > 1
            and bool(parsed_videos)
            and {row['source_season'] for row in parsed_videos} == {ordered_seasons[0]}
            and len(parsed_videos) == continuous_total
            and set(source_pairs) == {(ordered_seasons[0], episode) for episode in range(1, continuous_total + 1)}
        )
        if continuous_candidate:
            numbering_mode = 'continuous_tmdb_seasons'
            cursor = 1
            bounds = {}
            for season in ordered_seasons:
                count = season_counts[season]
                bounds[season] = (cursor, cursor + count - 1)
                cursor += count
            for row in parsed_videos:
                source_episode = row['source_episode']
                target_season = next(
                    season for season in ordered_seasons
                    if bounds[season][0] <= source_episode <= bounds[season][1]
                )
                target_episode = source_episode - bounds[target_season][0] + 1
                if target_episode in by_season.get(target_season, set()):
                    raise ValueError(
                        f'拆分连续季号后出现重复的 S{target_season:02d}E{target_episode:02d}'
                    )
                by_season.setdefault(target_season, set()).add(target_episode)
        else:
            extra_seasons: set[int] = set()
            for row in parsed_videos:
                season = row['source_season']
                episode = row['source_episode']
                if season not in selected:
                    # A whole-show share can contain seasons that are already
                    # present locally. Transfer the original share, but keep
                    # the durable job coverage limited to the manually chosen
                    # target seasons.
                    extra_seasons.add(season)
                    continue
                if episode > season_counts[season]:
                    raise ValueError(f'分享中的 S{season:02d}E{episode:02d} 超出 TMDB 集数，请先核对季集编号')
                if episode in by_season.get(season, set()):
                    raise ValueError(f'分享存在重复的 S{season:02d}E{episode:02d}，请先移除重复版本')
                by_season.setdefault(season, set()).add(episode)
            if extra_seasons:
                sub['_allow_extra_share_seasons'] = True
        for season in selected:
            expected_episodes = set(range(1, season_counts[season] + 1))
            if by_season.get(season) != expected_episodes:
                raise ValueError(f'分享中的 S{season:02d} 未完整覆盖 TMDB 的 1–{season_counts[season]} 集')
        if not videos or set(selected) != set(by_season):
            missing = '、'.join(f'S{n:02d}' for n in selected if n not in by_season)
            raise ValueError('分享没有完整对应所选 TMDB 季：' + (missing or '没有可核验的视频'))
        if sub['scope'] == 'episode':
            if len(videos) != 1 or by_season != {sub['season']: set(sub['episodes'])}:
                raise ValueError('单集转存只接受当前所选一集的分享，请改选整季或调整分享')
        audit['seasons'] = sorted(by_season)
        if sub.get('_allow_extra_share_seasons'):
            deps.verify_files(paths, audit, allow_extra_seasons=True)
        else:
            deps.verify_files(paths, audit)
        targets = [{'season_number': s, 'episodes': sorted(eps)} for s, eps in sorted(by_season.items())]
    coverage = {'version': 1, 'series_id': sub['series_id'], 'tmdb_id': str(sub['tmdb_id']),
                'series_name': sub['title'], 'resource_title': sub['title'],
                'source': 'quick_import_tmdb_selection', 'selected_seasons': selected,
                'seasons': targets}
    if numbering_mode == 'continuous_tmdb_seasons':
        coverage['source_numbering'] = numbering_mode
    return coverage


def coverage_from_submission(sub: dict, folder_info: dict | None = None) -> dict:
    """Rebuild coverage for a transfer that was already sent but interrupted.

    ``inventory_coverage`` has completed successfully before
    ``transfer_started`` can be set, so the validated TMDB season metadata is
    sufficient to restore the durable mark without reading or sending the
    share a second time.
    """
    selected = sorted(set(sub.get('seasons') or []))
    seasons: list[dict] = []
    if sub.get('media_type') == 'movie':
        seasons.append({'season_number': 0, 'episodes': []})
    else:
        tmdb_seasons = sub.get('_tmdb_seasons') or {}
        for season in selected:
            meta = tmdb_seasons.get(str(season)) or {}
            if sub.get('scope') == 'episode':
                episodes = sorted(set(sub.get('episodes') or []))
            else:
                count = meta.get('episode_count')
                if isinstance(count, bool) or not isinstance(count, int) or count < 1:
                    raise ValueError('无法恢复已转存任务的季集范围，请人工核验 115 目录')
                episodes = list(range(1, count + 1))
            seasons.append({'season_number': season, 'episodes': episodes})
    coverage = {
        'version': 1,
        'series_id': sub.get('series_id') or '',
        'tmdb_id': str(sub['tmdb_id']),
        'series_name': sub['title'],
        'resource_title': sub['title'],
        'source': 'quick_import_tmdb_selection_recovered',
        'selected_seasons': selected,
        'seasons': seasons,
    }
    if isinstance(folder_info, dict):
        coverage['transfer_target_folder'] = str(folder_info.get('folder_id') or '')
        coverage['transfer_target_folder_path'] = str(folder_info.get('path') or '')
    return coverage


def _cloud_item_name(item: dict) -> str:
    return str(item.get('n') or item.get('file_name') or item.get('name') or '').strip()


def _cloud_item_id(item: dict, *, folder: bool = False) -> str:
    keys = ('cid', 'file_id', 'id') if folder else ('fid', 'file_id', 'id')
    for key in keys:
        value = str(item.get(key) or '').strip()
        if value:
            return value
    return ''


def _is_cloud_folder(item: dict) -> bool:
    fc = item.get('fc')
    return fc == 0 or str(fc).strip() == '0' or bool(item.get('cid') and not item.get('fid'))


class Cloud115DirectoryError(ValueError):
    """Directory-level 115 failure with machine-readable, secret-free details."""

    def __init__(self, message: str, *, details: dict | None = None, retryable: bool = True):
        super().__init__(message)
        self.code = str((details or {}).get('code') or 'CLOUD115_DIRECTORY_READ_FAILED')
        self.details = dict(details or {})
        self.details.setdefault('code', self.code)
        self.retryable = bool(retryable)


def _cloud115_list_url(folder_id: str, offset: int = 0) -> str:
    return (
        'https://webapi.115.com/files?aid=1'
        f'&cid={folder_id}&o=file_name&asc=1&offset={max(0, int(offset))}'
        '&limit=115&show_dir=1&format=json'
    )


def _cloud115_response_details(
    client,
    response,
    *,
    folder_id: str,
    offset: int = 0,
    code: str = 'CLOUD115_DIRECTORY_READ_FAILED',
) -> dict:
    meta = getattr(client, 'last_response_meta', None)
    meta = dict(meta) if isinstance(meta, dict) else {}
    payload = response if isinstance(response, dict) else {}
    try:
        body = json.dumps(payload, ensure_ascii=False)[:1200]
    except Exception:
        body = str(payload)[:1200]
    return {
        'code': code,
        'method': 'GET',
        'url': _cloud115_list_url(folder_id, offset),
        'folder_id': str(folder_id),
        'offset': int(offset),
        'state': payload.get('state'),
        'err_no': payload.get('errNo') or payload.get('errno'),
        'error': str(payload.get('error') or payload.get('message') or payload.get('msg') or '')[:500],
        'response_cid': payload.get('cid'),
        'body': body,
        **meta,
    }


async def _list_cloud_children(client, folder_id: str) -> list[dict]:
    items = []
    offset = 0
    requested_cid = str(folder_id or '0').strip() or '0'
    while True:
        response = await client.list_files(requested_cid, limit=115, offset=offset)
        if not isinstance(response, dict) or not response.get('state'):
            details = _cloud115_response_details(client, response, folder_id=requested_cid, offset=offset)
            reason = details.get('error') or (
                f"HTTP {details.get('http_status')}" if details.get('http_status') else '无响应详情'
            )
            raise Cloud115DirectoryError(
                f'115 目录读取失败（cid={requested_cid}，{reason}）',
                details=details,
                retryable=True,
            )
        response_cid = response.get('cid')
        if (
            requested_cid != '0'
            and response_cid is not None
            and str(response_cid).strip() != requested_cid
        ):
            details = _cloud115_response_details(
                client,
                response,
                folder_id=requested_cid,
                offset=offset,
                code='CLOUD115_CID_MISMATCH',
            )
            details['expected_cid'] = requested_cid
            details['response_cid'] = str(response_cid)
            raise Cloud115DirectoryError(
                f'115 目录不存在或已被移动（请求 cid={requested_cid}，返回 cid={response_cid}）',
                details=details,
                retryable=False,
            )
        page = [item for item in (response.get('data') or []) if isinstance(item, dict)]
        items.extend(page)
        if len(page) < 115:
            break
        offset += len(page)
        if offset > 10000:
            break
    return items


async def _ensure_cloud_child_folder(client, parent_id: str, name: str) -> str:
    parent_cid = str(parent_id or '0').strip() or '0'

    def _find(items: list[dict]) -> str:
        for item in items:
            if _is_cloud_folder(item) and _cloud_item_name(item) == name:
                folder_id = _cloud_item_id(item, folder=True)
                if folder_id:
                    return folder_id
        return ''

    folder_id = _find(await _list_cloud_children(client, parent_cid))
    if folder_id:
        return folder_id

    response = await client.create_folder(name, parent_cid)
    data = response.get('data') if isinstance(response, dict) and isinstance(response.get('data'), dict) else {}
    created_cid = ''
    for item in (response or {}, data):
        created_cid = _cloud_item_id(item, folder=True)
        if created_cid:
            break

    # 115 has returned state=true together with a cid that does not belong to
    # the new child (or with a stale/duplicate response). Never transfer to a
    # cid that has not been observed in the parent listing.
    for attempt in range(3):
        if attempt:
            await asyncio.sleep(0.5)
        folder_id = _find(await _list_cloud_children(client, parent_cid))
        if folder_id:
            return folder_id

    details = {
        'code': 'CLOUD115_CREATE_NOT_VISIBLE',
        'method': 'POST',
        'url': 'https://webapi.115.com/files/add',
        'parent_cid': parent_cid,
        'folder_name': name,
        'response_cid': created_cid,
        'state': response.get('state') if isinstance(response, dict) else None,
        'error': str(
            (response or {}).get('error')
            or (response or {}).get('message')
            or (response or {}).get('msg')
            or ''
        )[:500] if isinstance(response, dict) else '',
        'body': json.dumps(response, ensure_ascii=False)[:1200] if isinstance(response, dict) else str(response)[:1200],
    }
    raise Cloud115DirectoryError(
        f'115 创建目录后未在父目录中确认到该目录（name={name}，响应 cid={created_cid or "无"}）',
        details=details,
        retryable=False,
    )


def _episode_from_name(name: str) -> tuple[int, int] | None:
    matches = re.findall(r'(?i)S(\d+)E(\d+)', name)
    if len(set(matches)) != 1:
        return None
    return int(matches[0][0]), int(matches[0][1])


def _replace_episode_in_name(name: str, season: int, episode: int) -> str:
    return re.sub(
        r'(?i)S\d+E\d+',
        f'S{int(season):02d}E{int(episode):02d}',
        str(name or ''),
        count=1,
    )


def _matches_transferred_title(name: str, title: str) -> bool:
    return bool(
        re.match(
            rf'^{re.escape(str(title or ""))}(?:\s*\(\d{{4}}\)|[\s._-]+\d{{4}})?'
            rf'(?=$|[\s{{[(._-])',
            str(name or ''),
        )
    )


def _is_season_folder_name(name: str, season: int) -> bool:
    normalized = re.sub(r'\s+', ' ', str(name or '').strip()).casefold()
    return normalized in {
        f'season {int(season)}',
        f'season {int(season):02d}',
    }


def _new_series_path(base_path: Path, title: str, transferred_folder: str, tmdb_id: int) -> Path:
    safe_title = re.sub(r'[\\/:*?"<>|\x00-\x1f]', '_', str(title or '')).strip(' .')
    if not safe_title:
        raise ValueError('剧集标题无法用于媒体库目录')
    year_match = re.search(
        r'(?:^|[\s._-])((?:18|19|20|21)\d{2})(?=$|[\s)\]_-])',
        str(transferred_folder or ''),
    )
    year = f' ({year_match.group(1)})' if year_match else ''
    return Path(base_path) / f'{safe_title}{year} {{tmdbid={int(tmdb_id)}}}'


def _continuous_target_map(coverage: dict) -> dict[tuple[int, int], tuple[int, int]]:
    selected = sorted(int(value) for value in coverage.get('selected_seasons') or [])
    if len(selected) < 2:
        return {}
    source_season = selected[0]
    cursor = 1
    mapping = {}
    for season in selected:
        target = next(
            (row for row in coverage.get('seasons') or [] if int(row.get('season_number') or 0) == season),
            None,
        )
        episodes = sorted(int(value) for value in (target or {}).get('episodes') or [])
        for episode in episodes:
            mapping[(source_season, cursor)] = (season, episode)
            cursor += 1
    return mapping


async def reorganize_continuous_transfer(client, sub: dict, coverage: dict, folder_info: dict) -> dict:
    """Split a validated continuous 115 share into concrete TMDB season folders."""
    if coverage.get('source_numbering') != 'continuous_tmdb_seasons':
        return {'ok': True, 'skipped': True, 'reason': 'not_continuous'}
    target_root = str((folder_info or {}).get('folder_id') or '').strip()
    if not target_root:
        raise ValueError('115 转存目标目录缺失，无法分季整理')
    mapping = _continuous_target_map(coverage)
    if not mapping:
        raise ValueError('连续季号映射为空，无法分季整理')

    candidates = []
    top_folder_name = ''
    for item in await _list_cloud_children(client, target_root):
        if not _is_cloud_folder(item):
            continue
        name = _cloud_item_name(item)
        if _matches_transferred_title(name, sub['title']):
            created = 0.0
            for key in ('t', 'te', 'tp', 'upt'):
                try:
                    created = max(created, float(item.get(key) or 0))
                except (TypeError, ValueError):
                    pass
            candidates.append((created, item))
    if not candidates:
        raise ValueError('115 目标目录中没有找到刚转存的剧集文件夹')
    top_item = max(candidates, key=lambda row: row[0])[1]
    top_id = _cloud_item_id(top_item, folder=True)
    if not top_id:
        raise ValueError('115 转存剧集文件夹 ID 缺失')

    selected = sorted(int(value) for value in coverage.get('selected_seasons') or [])
    season_folders = {}
    for season in selected:
        season_folders[season] = await _ensure_cloud_child_folder(client, top_id, f'Season {season}')

    locations = {}
    for season, folder_id in season_folders.items():
        for item in await _list_cloud_children(client, folder_id):
            if _is_cloud_folder(item):
                continue
            name = _cloud_item_name(item)
            if PurePosixPath(name).suffix.lower() not in VIDEO_SUFFIXES:
                continue
            parsed = _episode_from_name(name)
            if parsed:
                locations.setdefault(parsed, []).append({
                    **(item if isinstance(item, dict) else {}),
                    '_name': name,
                    '_folder': season,
                })
    for raw, rows in locations.items():
        if len(rows) > 1:
            raise ValueError(f'115 分季整理发现重复视频 S{raw[0]:02d}E{raw[1]:02d}')

    expected = {
        season: {
            (season, int(episode))
            for row in coverage.get('seasons') or []
            if int(row.get('season_number') or 0) == season
            for episode in row.get('episodes') or []
        }
        for season in selected
    }
    moved = renamed = 0
    for raw, (target_season, target_episode) in sorted(mapping.items()):
        rows = locations.get(raw) or []
        if not rows:
            # A previous attempt may have completed the 115 move/rename before
            # a later Emby verification failed. Treat that exact target file as
            # evidence that this item is already finalized.
            if (target_season, target_episode) in expected[target_season] and locations.get(
                (target_season, target_episode)
            ):
                continue
            raise ValueError(f'115 分季整理缺少 S{raw[0]:02d}E{raw[1]:02d}')
        item = rows[0]
        file_id = _cloud_item_id(item)
        if not file_id:
            raise ValueError(f'115 文件 ID 缺失: {item["_name"]}')
        if item['_folder'] != target_season:
            response = await client.move_files([file_id], season_folders[target_season])
            if not isinstance(response, dict) or not response.get('state'):
                raise ValueError(f'115 移动文件失败: {item["_name"]}')
            moved += 1
        new_name = _replace_episode_in_name(item['_name'], target_season, target_episode)
        if new_name != item['_name']:
            response = await client.rename_file(file_id, new_name)
            if not isinstance(response, dict) or not response.get('state'):
                raise ValueError(f'115 修改文件名为失败: {item["_name"]}')
            renamed += 1

    observed = {}
    for season, folder_id in season_folders.items():
        pairs = set()
        for item in await _list_cloud_children(client, folder_id):
            if _is_cloud_folder(item):
                continue
            name = _cloud_item_name(item)
            if PurePosixPath(name).suffix.lower() not in VIDEO_SUFFIXES:
                continue
            parsed = _episode_from_name(name)
            if parsed:
                pairs.add(parsed)
        observed[season] = pairs
    if any(observed[season] != expected[season] for season in selected):
        details = {
            str(season): {
                'expected': len(expected[season]),
                'observed': len(observed[season]),
            }
            for season in selected
        }
        raise ValueError('115 分季整理后文件覆盖不一致: ' + json.dumps(details, ensure_ascii=False))
    return {
        'ok': True,
        'moved': moved,
        'renamed': renamed,
        'folders': {str(season): len(expected[season]) for season in selected},
    }


async def verify_emby_coverage(sub: dict, coverage: dict, *, attempts: int = 48, delay_seconds: float = 5) -> dict:
    """Refresh and verify exact Emby season/episode coverage after 115 reorganization."""
    from .refiner_engine.services.emby import EmbyClient

    expected = {}
    for row in coverage.get('seasons') or []:
        season = int(row.get('season_number') or 0)
        expected[season] = {int(episode) for episode in row.get('episodes') or []}
    emby = EmbyClient()
    refreshed = False
    try:
        series = await emby.get_item_by_tmdb(str(sub['tmdb_id']), 'Series')
        series_path = str((series or {}).get('Path') or '').strip()
        if series_path:
            updates = [
                {'Path': series_path, 'UpdateType': 'Changed'},
                *[
                    {'Path': f'{series_path.rstrip("/")}/Season {season}', 'UpdateType': 'Created'}
                    for season in sorted(expected)
                ],
            ]
            await emby._post(
                '/Library/Media/Updated',
                {'Updates': updates, 'FolderPath': series_path},
            )
        if series and series.get('Id'):
            targeted_refresh = await emby._post(
                f"/Items/{str(series['Id'])}/Refresh",
                None,
                params={
                    'Recursive': 'true',
                    'MetadataRefreshMode': 'Default',
                    'ImageRefreshMode': 'Default',
                    'ReplaceAllMetadata': 'false',
                    'ReplaceAllImages': 'false',
                },
            )
            refreshed = targeted_refresh is not None
        for attempt in range(max(1, int(attempts or 1))):
            series = await emby.get_item_by_tmdb(str(sub['tmdb_id']), 'Series')
            if series and series.get('Id'):
                data = await emby._get('/emby/Items', {
                    'ParentId': str(series['Id']),
                    'Recursive': 'true',
                    'IncludeItemTypes': 'Episode',
                    'Fields': 'Path,ParentIndexNumber,IndexNumber',
                    'Limit': 1000,
                })
                items = (data or {}).get('Items') or [] if isinstance(data, dict) else []
                observed = {}
                for item in items:
                    season = int(item.get('ParentIndexNumber') or 0)
                    episode = int(item.get('IndexNumber') or 0)
                    if season > 0 and episode > 0:
                        observed.setdefault(season, set()).add(episode)
                if all(observed.get(season) == episodes for season, episodes in expected.items()):
                    return {
                        'ok': True,
                        'series_id': str(series['Id']),
                        'refreshed': refreshed,
                        'attempts': attempt + 1,
                        'seasons': {str(season): len(episodes) for season, episodes in sorted(observed.items())},
                    }
            if attempt + 1 < max(1, int(attempts or 1)) and delay_seconds > 0:
                await asyncio.sleep(delay_seconds)
        return {
            'ok': False,
            'refreshed': refreshed,
            'reason': 'emby_coverage_pending',
        }
    finally:
        await emby.close()


async def stage_selected_transfer_to_library(client, sub: dict, coverage: dict, folder_info: dict) -> dict:
    """Publish selected 115 episodes into the existing Emby library path.

    Quick-import receives into an operational 115 folder that is intentionally
    outside the media-sync watch list. Stage exact selected seasons as STRM
    files in the Emby series directory before asking Emby to scan.
    """
    if sub.get('media_type') != 'tv':
        return {'ok': True, 'skipped': True, 'reason': 'not_tv'}
    from .refiner_engine.services.emby import EmbyClient

    expected = {
        int(row.get('season_number') or 0): set(int(episode) for episode in row.get('episodes') or [])
        for row in coverage.get('seasons') or []
    }
    if not expected:
        raise ValueError('本地入库范围为空')
    target_root = str((folder_info or {}).get('folder_id') or '').strip()
    if not target_root:
        raise ValueError('115 转存目标目录缺失，无法发布到 Emby 媒体库')

    candidates = []
    for item in await _list_cloud_children(client, target_root):
        if not _is_cloud_folder(item):
            continue
        name = _cloud_item_name(item)
        if _matches_transferred_title(name, sub['title']):
            created = 0.0
            for key in ('t', 'te', 'tp', 'upt'):
                try:
                    created = max(created, float(item.get(key) or 0))
                except (TypeError, ValueError):
                    pass
            candidates.append((created, item))
    if not candidates:
        raise ValueError('115 目标目录中没有找到刚转存的剧集文件夹')
    top_item = max(candidates, key=lambda row: row[0])[1]
    top_folder_name = _cloud_item_name(top_item)
    top_id = _cloud_item_id(top_item, folder=True)
    if not top_id:
        raise ValueError('115 转存剧集文件夹 ID 缺失')

    source_by_season = {}
    direct_items = await _list_cloud_children(client, top_id)
    for season in expected:
        folder = next(
            (
                item
                for item in direct_items
                if _is_cloud_folder(item)
                and _is_season_folder_name(_cloud_item_name(item), season)
            ),
            None,
        )
        rows = await _list_cloud_children(client, _cloud_item_id(folder, folder=True)) if folder else direct_items
        video_rows = {}
        for item in rows:
            if _is_cloud_folder(item):
                continue
            name = _cloud_item_name(item)
            parsed = _episode_from_name(name)
            if parsed and parsed[0] == season and item.get('pc'):
                if parsed[1] in video_rows:
                    raise ValueError(f'115 本地发布发现重复 S{season:02d}E{parsed[1]:02d}')
                video_rows[parsed[1]] = item
        if set(video_rows) != expected[season]:
            raise ValueError(f'115 本地发布缺少完整 S{season:02d} 集数')
        source_by_season[season] = video_rows

    emby = EmbyClient()
    libraries = []
    try:
        series = await emby.get_item_by_tmdb(str(sub['tmdb_id']), 'Series')
        if not series:
            libraries = await emby.get_libraries()
    finally:
        await emby.close()
    series_path = Path(str((series or {}).get('Path') or '').strip())
    created_series_path = False
    if not series_path.is_absolute():
        library_name = str(sub.get('library_name') or '').strip()
        if not library_name:
            raise ValueError('新剧首次入库需要在提交时指定媒体库')
        library = next(
            (
                row
                for row in libraries
                if str(row.get('Name') or '').strip().casefold()
                == library_name.casefold()
            ),
            None,
        )
        locations = [
            str(value).strip()
            for value in ((library or {}).get('Locations') or [])
            if str(value).strip()
        ]
        if not locations:
            raise ValueError(f'媒体库 {library_name} 没有可写入的目录')
        base_path = Path(locations[0])
        if not base_path.is_absolute():
            raise ValueError(f'媒体库 {library_name} 的目录无效')
        series_path = _new_series_path(
            base_path,
            sub['title'],
            top_folder_name,
            int(sub['tmdb_id']),
        )
        series_path.mkdir(parents=True, exist_ok=True)
        created_series_path = True

    stream_base = os.environ.get('EP_115_STRM_BASE_URL', '').rstrip('/')
    backup_root = series_path.parent / '.gaps-quick-backup' / datetime.now(timezone.utc).strftime(
        'local-stage-%Y%m%dT%H%M%SZ'
    )
    written = {}
    for season, rows in sorted(source_by_season.items()):
        target_dir = series_path / f'Season {season}'
        target_dir.mkdir(parents=True, exist_ok=True)
        backup_dir = backup_root / f'Season {season}'
        existing = sorted(target_dir.glob('*.strm'))
        if existing:
            backup_dir.mkdir(parents=True, exist_ok=True)
            for path in existing:
                path.replace(backup_dir / path.name)
        for episode, item in sorted(rows.items()):
            name = str(item.get('n') or '').strip()
            suffix = PurePosixPath(name).suffix.lower() or '.mkv'
            target = target_dir / str(Path(name).with_suffix('.strm'))
            target.write_text(f"{stream_base}/d/{item['pc']}{suffix}\n", encoding='utf-8')
        written[str(season)] = len(rows)
    return {
        'ok': True,
        'series_id': str((series or {}).get('Id') or ''),
        'series_path': str(series_path),
        'created_series_path': created_series_path,
        'seasons': written,
        'backup_root': str(backup_root) if backup_root.exists() else '',
    }


class Store:
    def __init__(self, path=DB_PATH):
        self.path = str(path)

    @contextlib.contextmanager
    def connect(self):
        conn = sqlite3.connect(self.path, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def initialize(self):
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        # Restrict share-link storage to the application user, before opening it.
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        os.chmod(self.path, 0o600)
        with self.connect() as c:
            c.execute('BEGIN IMMEDIATE')
            c.execute('''CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY, fingerprint TEXT UNIQUE NOT NULL,
                status TEXT NOT NULL, submission TEXT NOT NULL,
                transfer_started INTEGER NOT NULL DEFAULT 0,
                message TEXT NOT NULL DEFAULT '', coverage TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)''')
            columns = {row['name'] for row in c.execute('PRAGMA table_info(jobs)')}
            for name, declaration in (
                ('reconcile_after', 'REAL NOT NULL DEFAULT 0'),
                ('reconcile_attempts', 'INTEGER NOT NULL DEFAULT 0'),
            ):
                if name not in columns:
                    c.execute(f'ALTER TABLE jobs ADD COLUMN {name} {declaration}')

    def get(self, jid):
        with self.connect() as c:
            row = c.execute('SELECT * FROM jobs WHERE id=?', (jid,)).fetchone()
        return dict(row) if row else None

    @staticmethod
    def public(job):
        message = job['message']
        if job['status'] in {'failed', 'uncertain'}:
            message = _safe_failure_message(job['status'] == 'uncertain' or bool(job.get('transfer_started')))
        return {'job_id': job['id'], 'status': job['status'], 'message': message,
                'updated_at': job['updated_at'],
                COVERAGE_KEY: json.loads(job['coverage']) if job['status'] == 'waiting_library' else None}

    def enqueue(self, sub):
        # An entire share is transferred only once per media, even when opened
        # from another season or retried after a client-side HTTP timeout.
        fp = hashlib.sha256(json.dumps([sub['share_code'], sub['media_type'], sub['tmdb_id']]).encode()).hexdigest()
        with self.connect() as c:
            c.execute('BEGIN IMMEDIATE')
            old = c.execute('SELECT * FROM jobs WHERE fingerprint=?', (fp,)).fetchone()
            if old and not (old['status'] == 'failed' and not old['transfer_started']):
                previous = json.loads(old['submission'])
                if sub['media_type'] == 'tv' and (previous.get('seasons') != sub.get('seasons') or previous.get('scope') != sub.get('scope') or previous.get('episodes') != sub.get('episodes')):
                    raise ValueError('该分享已有不同季集选择的任务，请先核验原任务；未发起重复转存')
                return dict(self.public(dict(old)), created=False)
            body = json.dumps(sub, ensure_ascii=False)
            if old:
                jid = old['id']
                c.execute("UPDATE jobs SET status='queued',submission=?,message='已加入转存队列',coverage='{}',updated_at=CURRENT_TIMESTAMP WHERE id=?", (body, jid))
            else:
                jid = c.execute("INSERT INTO jobs(fingerprint,status,submission,message) VALUES(?,'queued',?,'已加入转存队列')", (fp, body)).lastrowid
            row = dict(c.execute('SELECT * FROM jobs WHERE id=?', (jid,)).fetchone())
        return dict(self.public(row), created=True)

    def update(self, jid, status, message, coverage=None):
        with self.connect() as c:
            c.execute('UPDATE jobs SET status=?,message=?,coverage=COALESCE(?,coverage),updated_at=CURRENT_TIMESTAMP WHERE id=?',
                      (status, message, json.dumps(coverage, ensure_ascii=False) if coverage is not None else None, jid))

    def uncertain_transfers(self, limit=20):
        with self.connect() as c:
            rows = c.execute(
                "SELECT * FROM jobs WHERE transfer_started=1 AND ("
                "status='uncertain' OR ("
                "status='waiting_library' "
                "AND coverage LIKE '%\"source_numbering\": \"continuous_tmdb_seasons\"%' "
                "AND coverage NOT LIKE '%\"transfer_reorganization\"%'"
                ")) AND reconcile_after<=? "
                "ORDER BY reconcile_after,id LIMIT ?",
                (time.time(), max(1, int(limit or 1))),
            ).fetchall()
        return [dict(row) for row in rows]

    def defer_reconcile(self, jid):
        with self.connect() as c:
            row = c.execute('SELECT reconcile_attempts FROM jobs WHERE id=?', (jid,)).fetchone()
            if row:
                delay = min(600, 30 * (2 ** min(int(row[0]), 5)))
                c.execute('UPDATE jobs SET reconcile_after=?,reconcile_attempts=reconcile_attempts+1 WHERE id=?',
                          (time.time() + delay, jid))

    def reserve_transfer(self, jid):
        with self.connect() as c:
            return c.execute("UPDATE jobs SET transfer_started=1,message='正在转存并核验文件落地',updated_at=CURRENT_TIMESTAMP WHERE id=? AND status='processing' AND transfer_started=0", (jid,)).rowcount == 1

    def marks(self):
        if not Path(self.path).exists():
            return []
        with self.connect() as c:
            rows = c.execute("SELECT id,coverage,updated_at FROM jobs WHERE status='waiting_library' ORDER BY updated_at DESC LIMIT 2000").fetchall()
        result = []
        for row in rows:
            coverage = json.loads(row['coverage'])
            result.append({'resource_key': 'gaps-quick:' + str(row['id']), 'resource_title': coverage.get('resource_title', ''),
                           'series_name': coverage.get('series_name', ''), 'status': 'transferred',
                           'response': {COVERAGE_KEY: coverage}, 'updated_at': row['updated_at']})
        return result


def dependencies():
    from .request_quick_import_patch import parse_share
    from .admin_quick_approval import verify_approved_files
    from .season_preview import read_inventory, VIDEO
    from .refiner_engine.routers.gaps import _explicit_title_seasons, _season_episode_from_text
    from .refiner_engine.services.cloud115 import Cloud115Client
    from .refiner_engine.services.transfer_verify import verify_hdhive_transfer_visible
    from .hdhive_transfer_folders import resolve_hdhive_category_folder
    return SimpleNamespace(parse_share=parse_share, verify_files=verify_approved_files,
                           inventory=read_inventory, VIDEO=VIDEO, explicit_seasons=_explicit_title_seasons,
                           parse_episode=_season_episode_from_text, client=Cloud115Client,
                           verify=verify_hdhive_transfer_visible, tmdb=fetch_tmdb_details,
                           folder=resolve_hdhive_category_folder,
                           reorganize=reorganize_continuous_transfer,
                           verify_emby=verify_emby_coverage,
                           stage=stage_selected_transfer_to_library)


class Worker:
    def __init__(self, store, deps_factory=dependencies):
        self.store, self.deps_factory = store, deps_factory

    async def process(self, job):
        jid, started, client = job['id'], bool(job['transfer_started']), None
        if started:
            self.store.update(jid, 'uncertain', '上次转存阶段曾中断，请核验 115 目录；不会重复转存')
            return
        try:
            deps = self.deps_factory()
            sub = json.loads(job['submission'])
            self.store.update(jid, 'processing', '正在核对所选 TMDB 季与分享文件范围')
            sub = await validate_tmdb_selection(sub, deps)
            client = deps.client()
            paths = await asyncio.wait_for(deps.inventory(client, sub['share_code'], sub['receive_code']), 65)
            coverage = inventory_coverage(paths, sub, deps)
            folder_info = await deps.folder(sub.get('media_type'))
            folder = str(folder_info.get('folder_id') or '').strip()
            if not folder:
                raise ValueError('未解析到 115 转存目录')
            coverage['transfer_target_folder'] = folder
            coverage['transfer_target_folder_path'] = str(folder_info.get('path') or '').strip()
            # Persist validated scope before the irreversible 115 transfer.
            # If the process restarts after sending it, recovery can verify the
            # destination and rebuild the same pending-library mark without
            # sending the share again.
            self.store.update(jid, 'processing', '分享与季集核验通过，准备转存', coverage)
            if not self.store.reserve_transfer(jid):
                return
            started = True
            response = await asyncio.wait_for(client.transfer_from_share(sub['share_code'], sub['receive_code'], folder_id=folder), 75)
            response = dict(response) if isinstance(response, dict) else {}
            response['data'] = dict(response.get('data')) if isinstance(response.get('data'), dict) else {}
            response['data'].update(
                _target_folder=folder,
                _target_folder_path=coverage['transfer_target_folder_path'],
                _share_code=sub['share_code'],
                _receive_code=sub['receive_code'],
            )
            verification = await asyncio.wait_for(
                deps.verify(
                    {'title': sub['title'], 'media_type': sub.get('media_type')},
                    response,
                    attempts=8,
                    delay_seconds=3,
                    account_search_after=_job_created_timestamp(job) or None,
                ),
                90,
            )
            if not isinstance(verification, dict) or not verification.get('ok'):
                raise ValueError('115 转存结果尚未确认，请核验目标目录；不会重复转存')
            if coverage.get('source_numbering') == 'continuous_tmdb_seasons':
                reorganized = await asyncio.wait_for(
                    deps.reorganize(client, sub, coverage, folder_info),
                    150,
                )
                if not isinstance(reorganized, dict) or not reorganized.get('ok'):
                    raise ValueError('115 已转存，但连续季号分季整理未通过')
                coverage['transfer_reorganization'] = reorganized
            staged = await asyncio.wait_for(
                deps.stage(client, sub, coverage, folder_info),
                90,
            )
            if not isinstance(staged, dict) or not staged.get('ok'):
                raise ValueError('115 已落地，但所选季尚未发布到 Emby 媒体库目录')
            coverage['local_staging'] = staged
            self.store.update(jid, 'processing', '115 文件已落地，正在刷新并核对 Emby 入库', coverage)
            emby_result = await asyncio.wait_for(
                deps.verify_emby(sub, coverage),
                300,
            )
            if not isinstance(emby_result, dict) or not emby_result.get('ok'):
                raise ValueError('115 已落地，但 Emby 尚未识别完整的 S01/S02 覆盖')
            coverage['emby_verification'] = emby_result
            # Job result and marks are one atomic persistent update. API queue
            # success and 115 response.state by themselves can never reach here.
            self.store.update(jid, 'waiting_library', '115 已分季且 Emby 入库确认', coverage)
            LOG.info('[GAPS-QUICK-IMPORT] job=%s waiting_library seasons=%s', jid, len(coverage['seasons']))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            message = _safe_failure_message(started)
            self.store.update(jid, 'uncertain' if started else 'failed', message)
            LOG.warning('[GAPS-QUICK-IMPORT] job=%s state=%s error_type=%s', jid, 'uncertain' if started else 'failed', type(exc).__name__)
        finally:
            if client is not None:
                with contextlib.suppress(Exception):
                    await client.close()

    async def reconcile_uncertain(self, limit=20):
        # Use the same process lock as the sender, including for explicit
        # reconciliation calls. A second process must not organize the same
        # file while the original worker is still doing so.
        with self.locked() as acquired:
            if acquired:
                await self._reconcile_uncertain(limit)

    async def _reconcile_uncertain(self, limit=20):
        """Bounded, persistent retries of destination verification; never send."""
        rows = self.store.uncertain_transfers(limit=limit)
        if not rows:
            return
        deps = self.deps_factory()
        for job in rows:
            jid = job['id']
            client = None
            try:
                sub = json.loads(job['submission'])
                stored_coverage = json.loads(job.get('coverage') or '{}')
                if stored_coverage.get('transfer_target_folder'):
                    folder_info = {
                        'folder_id': stored_coverage['transfer_target_folder'],
                        'path': stored_coverage.get('transfer_target_folder_path', ''),
                    }
                else:
                    folder_info = await deps.folder(sub.get('media_type'))
                folder = str(folder_info.get('folder_id') or '').strip()
                if not folder:
                    continue
                coverage = stored_coverage.get('seasons') and stored_coverage
                coverage = coverage or coverage_from_submission(sub, folder_info)
                coverage['transfer_target_folder'] = folder
                coverage['transfer_target_folder_path'] = str(folder_info.get('path') or '').strip()
                response = {
                    'data': {
                        '_target_folder': folder,
                        '_target_folder_path': coverage['transfer_target_folder_path'],
                        '_share_code': sub.get('share_code') or '',
                        '_receive_code': sub.get('receive_code') or '',
                    }
                }
                verification = await asyncio.wait_for(
                    deps.verify(
                        {'title': sub['title'], 'media_type': sub.get('media_type')},
                        response,
                        attempts=8,
                        delay_seconds=3,
                        account_search_after=_job_created_timestamp(job) or None,
                    ),
                    90,
                )
                if not isinstance(verification, dict) or not verification.get('ok'):
                    LOG.info('[GAPS-QUICK-IMPORT] job=%s reconcile=pending', jid)
                    continue
                if coverage.get('source_numbering') == 'continuous_tmdb_seasons':
                    client = deps.client()
                    reorganized = await asyncio.wait_for(
                        deps.reorganize(client, sub, coverage, folder_info),
                        150,
                    )
                    if not isinstance(reorganized, dict) or not reorganized.get('ok'):
                        raise ValueError('115 已转存，但连续季号分季整理未通过')
                    coverage['transfer_reorganization'] = reorganized
                if client is None:
                    client = deps.client()
                staged = await asyncio.wait_for(
                    deps.stage(client, sub, coverage, folder_info),
                    90,
                )
                if not isinstance(staged, dict) or not staged.get('ok'):
                    raise ValueError('115 已落地，但所选季尚未发布到 Emby 媒体库目录')
                coverage['local_staging'] = staged
                emby_result = await asyncio.wait_for(
                    deps.verify_emby(sub, coverage),
                    300,
                )
                if not isinstance(emby_result, dict) or not emby_result.get('ok'):
                    raise ValueError('115 已落地，但 Emby 尚未识别完整的季集覆盖')
                coverage['emby_verification'] = emby_result
                self.store.update(jid, 'waiting_library', '115 已分季且 Emby 入库确认', coverage)
                LOG.info('[GAPS-QUICK-IMPORT] job=%s reconcile=waiting_library', jid)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning('[GAPS-QUICK-IMPORT] job=%s reconcile_error error_type=%s', jid, type(exc).__name__)
            finally:
                self.store.defer_reconcile(jid)
                if client is not None:
                    with contextlib.suppress(Exception):
                        await client.close()

    @contextlib.contextmanager
    def locked(self):
        fd = os.open(self.store.path + '.lock', os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                yield False
                return
            yield True
        finally:
            os.close(fd)

    async def once(self):
        with self.locked() as acquired:
            if not acquired:
                return
            with self.store.connect() as c:
                row = c.execute("SELECT * FROM jobs WHERE status IN ('queued','processing') ORDER BY id LIMIT 1").fetchone()
            if row:
                await self.process(dict(row))
            # Run after recovering interrupted senders, and on every tick.
            # One due job per tick keeps new jobs and old recoveries moving.
            await self._reconcile_uncertain(limit=1)


def list_quick_import_marks():
    try:
        return Store().marks()
    except (sqlite3.Error, ValueError) as exc:
        LOG.warning('[GAPS-QUICK-IMPORT] marks_unavailable error_type=%s', type(exc).__name__)
        return []


def install(app, *, store=None, auth=None, deps_factory=dependencies):
    if getattr(app.state, 'gaps_quick_import', False):
        return
    write_auth = auth
    if auth is None:
        from .subaccount_read_permissions import require_gaps_quick_import, require_gaps_transfer
        auth = require_gaps_quick_import
        write_auth = require_gaps_transfer
    store = store or Store()
    store.initialize()
    worker = Worker(store, deps_factory)
    task = None
    router = APIRouter(prefix='/api/gaps/quick-import', dependencies=[Depends(auth)])

    @router.post('', dependencies=[Depends(write_auth)])
    async def create_job(payload: Payload):
        try:
            deps = deps_factory()
            sub = submission(payload, deps.parse_share)
            sub = await validate_tmdb_selection(sub, deps)
        except (ValueError, TypeError) as exc:
            raise HTTPException(400, str(exc)) from None
        try:
            result = store.enqueue(sub)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from None
        start()
        return JSONResponse({'status': 'success', 'data': result}, headers={'Cache-Control': 'no-store'})

    @router.get('/tmdb/{tmdb_id}/seasons')
    async def get_tmdb_seasons(tmdb_id: int):
        if tmdb_id < 1:
            raise HTTPException(400, 'TMDB 编号无效')
        try:
            data = await tmdb_catalog(tmdb_id, deps_factory())
        except ValueError as exc:
            raise HTTPException(503, str(exc)) from None
        return JSONResponse({'status': 'success', 'data': data}, headers={'Cache-Control': 'no-store'})

    @router.get('/{job_id}')
    async def get_job(job_id: int):
        if job_id < 1:
            raise HTTPException(400, '任务编号无效')
        # Job polling is also a durable worker heartbeat. This recovers after
        # a startup hook or an older worker task has stopped without requiring
        # the user to submit the same share again.
        start()
        job = store.get(job_id)
        if not job:
            raise HTTPException(404, '转存任务不存在')
        return JSONResponse({'status': 'success', 'data': store.public(job)}, headers={'Cache-Control': 'no-store'})

    async def loop():
        while True:
            try:
                await worker.once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning('[GAPS-QUICK-IMPORT] worker error_type=%s', type(exc).__name__)
            await asyncio.sleep(2)

    def start():
        nonlocal task
        if task is None or task.done():
            task = asyncio.create_task(loop())

    async def stop():
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    app.include_router(router)
    from .gaps_ai_import import install_ai_routes
    install_ai_routes(app, auth=auth, write_auth=write_auth)
    previous_lifespan = app.router.lifespan_context

    @contextlib.asynccontextmanager
    async def lifespan(application):
        async with previous_lifespan(application) as state:
            start()
            try:
                yield state
            finally:
                await stop()

    # app.main uses a custom lifespan context, which bypasses on_event
    # startup handlers. Compose with that lifespan so queued jobs resume after
    # every container restart.
    app.router.lifespan_context = lifespan
    app.state.gaps_quick_import = True
    LOG.info('[GAPS-QUICK-IMPORT] installed admin_api=True durable_queue=True')
