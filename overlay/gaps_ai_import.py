"""AI-assisted 115 quick import for Gaps.

Workflow:
1. Parse 115 share and list video files.
2. Load TMDB season/episode metadata + existing Emby inventory.
3. Call configured OpenAI-compatible LLM (AxonHub) to map share files to
   standard TMDB seasons/episodes (with deterministic validation + fallback).
4. Transfer share into an isolated 115 staging subfolder, rename & move files
   into the official 115 library folder mapped to Emby/CMS.
5. Trigger CMS incremental sync (GET /api/sync/lift).
6. Refresh Emby item/library and verify episodes landed.
7. Refresh Gaps series cache so missing episodes are no longer marked.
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
from pathlib import Path, PurePosixPath
import re
import sqlite3
import time
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
import requests

LOG = logging.getLogger(__name__)
DB_PATH = '/workspace/data/gaps-ai-import.sqlite3'
CMS_BINDING_PATH = '/workspace/config/cms-binding.json'
AI_LLM_CONFIG_PATH = '/workspace/config/gaps-ai-llm.json'
VIDEO_SUFFIXES = {'.mp4', '.mkv', '.avi', '.ts', '.m2ts', '.mov', '.webm', '.flv', '.rmvb', '.wmv', '.m4v'}
SUBTITLE_SUFFIXES = {'.ass', '.srt', '.ssa', '.sup', '.vtt', '.sub', '.idx'}
MAX_VIDEO_FILES = 500
LLM_PREFILTER_THRESHOLD = 50
LLM_BATCH_SIZE = 45
_EXPLICIT_SXXEXX_RE = re.compile(r'(?<![a-z0-9])s0*(\d{1,2})[ ._-]*e0*(\d{1,4})(?!\d)', re.IGNORECASE)
_SPECIAL_DIR_RE = re.compile(
    r'(?:^|[\s._/-])(?:season[ ._-]*0{1,2}|specials?|特别篇|特典|番外)(?:$|[\s._/-])',
    re.IGNORECASE,
)


class AiPreviewPayload(BaseModel):
    model_config = ConfigDict(extra='forbid')
    share_url: str = Field(min_length=1, max_length=2048)
    receive_code: str = Field(default='', max_length=16)
    media_type: Literal['movie', 'tv'] = 'tv'
    tmdb_id: int = Field(gt=0)
    series_id: str = Field(default='', max_length=256)
    title: str = Field(min_length=1, max_length=500)
    library_name: str = Field(default='', max_length=200)
    hint: str = Field(default='', max_length=500)
    skip_existing: bool = True


class AiMappingItem(BaseModel):
    model_config = ConfigDict(extra='ignore')
    index: int = Field(ge=0)
    path: str = Field(min_length=1, max_length=1024)
    action: Literal['import', 'skip'] = 'import'
    season: int = Field(default=0, ge=0, le=99)
    episode: int = Field(default=0, ge=0, le=10000)
    target_name: str = Field(default='', max_length=500)
    reason: str = Field(default='', max_length=300)


class AiExecutePayload(BaseModel):
    model_config = ConfigDict(extra='forbid')
    share_url: str = Field(min_length=1, max_length=2048)
    receive_code: str = Field(default='', max_length=16)
    media_type: Literal['movie', 'tv'] = 'tv'
    tmdb_id: int = Field(gt=0)
    series_id: str = Field(default='', max_length=256)
    title: str = Field(min_length=1, max_length=500)
    library_name: str = Field(default='', max_length=200)
    hint: str = Field(default='', max_length=500)
    skip_existing: bool = True
    mappings: list[AiMappingItem] | None = None


def _safe_filename(name: str) -> str:
    cleaned = re.sub(r'[\\/:*?"<>|\x00-\x1f]', ' ', str(name or '')).strip(' .')
    return re.sub(r'\s+', ' ', cleaned)


def _format_episode_ranges(episodes: set[int] | list[int]) -> str:
    nums = sorted(int(e) for e in episodes if int(e) > 0)
    if not nums:
        return ''
    ranges = []
    start = end = nums[0]
    for n in nums[1:]:
        if n == end + 1:
            end = n
        else:
            ranges.append(f'{start}-{end}' if start != end else str(start))
            start = end = n
    ranges.append(f'{start}-{end}' if start != end else str(start))
    return ', '.join(ranges)


def _build_target_filename(title: str, media_type: str, season: int, episode: int, suffix: str) -> str:
    safe_title = _safe_filename(title) or 'Media'
    ext = suffix if suffix.startswith('.') else f'.{suffix}'
    if media_type == 'movie':
        return f'{safe_title}{ext}'
    ep_str = f'{episode:02d}' if episode < 100 else f'{episode:03d}'
    return f'{safe_title} - S{season:02d}E{ep_str}{ext}'


def _normalize_v1_url(url: str) -> str:
    cleaned = str(url or '').strip().rstrip('/')
    if cleaned and not cleaned.endswith('/v1'):
        cleaned += '/v1'
    return cleaned


def _load_llm_candidates() -> list[dict[str, str]]:
    """Return ordered list of LLM endpoints: primary (env/file) -> fallback (NAS AxonHub)."""
    candidates: list[dict[str, str]] = []

    # 1. Explicit env vars (highest priority)
    env_url = _normalize_v1_url(os.environ.get('AI_API_BASE_URL', ''))
    env_key = os.environ.get('AI_API_KEY', '').strip()
    env_model = os.environ.get('AI_MODEL', '').strip()
    if env_url and env_key:
        candidates.append({
            'name': 'env',
            'base_url': env_url,
            'api_key': env_key,
            'model': env_model or 'auto/deepseek-v4.1-flash',
        })

    # 2. Dedicated config file (/workspace/config/gaps-ai-llm.json) — e.g. magpie
    try:
        if os.path.exists(AI_LLM_CONFIG_PATH):
            with open(AI_LLM_CONFIG_PATH, 'r', encoding='utf-8') as fp:
                cfg_file = json.load(fp)
            if isinstance(cfg_file, dict):
                f_url = _normalize_v1_url(cfg_file.get('base_url', ''))
                f_key = str(cfg_file.get('api_key') or '').strip()
                f_model = str(cfg_file.get('model') or 'auto/deepseek-v4.1-flash').strip()
                if f_url and f_key:
                    candidates.append({
                        'name': str(cfg_file.get('name') or 'magpie'),
                        'base_url': f_url,
                        'api_key': f_key,
                        'model': f_model,
                    })
    except Exception as exc:
        LOG.warning('[GAPS-AI-IMPORT] load %s failed: %s', AI_LLM_CONFIG_PATH, type(exc).__name__)

    # 3. Fallback: NAS local AxonHub (from metadata_translate plugin config, using deepseek-v4.1-flash)
    try:
        from app.core.database import SYSTEM_DB_PATH
        from app.plugins.base import PluginBase
        con = sqlite3.connect(SYSTEM_DB_PATH, timeout=10)
        try:
            row = con.execute(
                "SELECT config FROM plugin_state WHERE plugin_id = 'metadata_translate'"
            ).fetchone()
        finally:
            con.close()
        if row and row[0]:
            cfg_mt = json.loads(row[0])
            raw_key = str(cfg_mt.get('api_key') or '').strip()
            api_key = PluginBase.decrypt_field(raw_key) if raw_key else ''
            base_url = _normalize_v1_url(cfg_mt.get('base_url') or '')
            if base_url and api_key:
                candidates.append({
                    'name': 'axonhub-fallback',
                    'base_url': base_url,
                    'api_key': api_key,
                    'model': 'deepseek-ai/deepseek-v4.1-flash',
                })
    except Exception as exc:
        LOG.warning('[GAPS-AI-IMPORT] load_axonhub_fallback error=%s', type(exc).__name__)

    return candidates


def _load_llm_settings() -> dict[str, str]:
    cands = _load_llm_candidates()
    return cands[0] if cands else {'base_url': '', 'api_key': '', 'model': ''}


def _load_cms_config() -> dict[str, Any]:
    if not os.path.exists(CMS_BINDING_PATH):
        raise ValueError('未找到 CMS 配置文件 (/workspace/config/cms-binding.json)')
    with open(CMS_BINDING_PATH, 'r', encoding='utf-8') as fp:
        data = json.load(fp)
    base_url = str(data.get('cms_base_url') or '').strip().rstrip('/')
    username = str(data.get('cms_username') or '').strip()
    password = str(data.get('cms_password') or '').strip()
    if not base_url or not username or not password:
        raise ValueError('CMS 登录配置不完整')
    return {'base_url': base_url, 'username': username, 'password': password}


def _cms_login_and_get(path: str, *, timeout: int = 30) -> dict[str, Any]:
    cms = _load_cms_config()
    login_resp = requests.post(
        f"{cms['base_url']}/api/auth/login",
        json={'username': cms['username'], 'password': cms['password']},
        timeout=15,
    )
    login_resp.raise_for_status()
    login_data = login_resp.json()
    token = ((login_data.get('data') or {}) if isinstance(login_data, dict) else {}).get('token')
    if not token:
        raise ValueError('CMS 登录未返回 token')
    resp = requests.get(
        f"{cms['base_url']}/{path.lstrip('/')}",
        headers={'Authorization': f'Bearer {token}', 'Content-Type': 'application/json'},
        timeout=timeout,
    )
    resp.raise_for_status()
    return resp.json()


async def _cms_get_full_sync_config() -> dict[str, Any]:
    payload = await asyncio.to_thread(_cms_login_and_get, '/api/config/full_sync', timeout=20)
    data = payload.get('data') if isinstance(payload, dict) else {}
    if not isinstance(data, dict) or not data.get('MEDIA_115_CID'):
        raise ValueError('未能从 CMS 获取 115 影视库根目录配置')
    return data


async def _cms_trigger_incremental_sync() -> dict[str, Any]:
    payload = await asyncio.to_thread(_cms_login_and_get, '/api/sync/lift', timeout=120)
    return payload if isinstance(payload, dict) else {'raw': str(payload)[:200]}


def _fetch_tmdb_direct_sync(tmdb_id: int, media_type: str = 'tv') -> dict[str, Any]:
    """Query TMDB API directly so Season 0 (Specials) and official titles are preserved."""
    from app.core.config import cfg
    api_key = str(cfg.get('tmdb_api_key') or '').strip()
    if not api_key:
        return {}
    proxy_url = str(cfg.get('proxy_url') or '').strip()
    proxies = {'http': proxy_url, 'https': proxy_url} if proxy_url else None
    mt = 'movie' if media_type == 'movie' else 'tv'
    resp = requests.get(
        f'https://api.themoviedb.org/3/{mt}/{int(tmdb_id)}',
        params={'api_key': api_key, 'language': 'zh-CN'},
        proxies=proxies,
        timeout=12,
    )
    resp.raise_for_status()
    data = resp.json()
    return data if isinstance(data, dict) else {}


async def _fetch_tmdb_meta(tmdb_id: int, media_type: str = 'tv') -> dict[str, Any]:
    mt = 'movie' if media_type == 'movie' else 'tv'
    raw: dict[str, Any] = {}
    with contextlib.suppress(Exception):
        raw = await asyncio.to_thread(_fetch_tmdb_direct_sync, int(tmdb_id), mt)

    if mt == 'movie':
        return {
            'name': str(raw.get('title') or raw.get('name') or '').strip(),
            'original_name': str(raw.get('original_title') or raw.get('original_name') or '').strip(),
            'year': str(raw.get('release_date') or raw.get('year') or '')[:4],
            'seasons': [],
        }

    # Fallback to app.routers.media_request.get_tv_details if direct TMDB API unavailable
    if not isinstance(raw.get('seasons'), list):
        from app.routers.media_request import get_tv_details
        fb = await asyncio.to_thread(get_tv_details, tmdb_id)
        if not isinstance(fb, dict) or fb.get('status') != 'success' or not isinstance(fb.get('seasons'), list):
            raise ValueError('TMDB 季列表读取失败，请稍后重试')
        raw = fb

    seasons = []
    for row in raw['seasons']:
        if not isinstance(row, dict):
            continue
        sn = row.get('season_number')
        cnt = row.get('episode_count')
        if isinstance(sn, int) and not isinstance(sn, bool) and 0 <= sn <= 99:
            default_label = '特别篇' if sn == 0 else f'第 {sn} 季'
            seasons.append({
                'season_number': sn,
                'name': str(row.get('name') or default_label)[:120],
                'episode_count': int(cnt) if isinstance(cnt, int) and not isinstance(cnt, bool) and cnt > 0 else 0,
            })
    seasons.sort(key=lambda s: s['season_number'])
    return {
        'name': str(raw.get('name') or raw.get('title') or '').strip(),
        'original_name': str(raw.get('original_name') or raw.get('original_title') or '').strip(),
        'year': str(raw.get('first_air_date') or raw.get('release_date') or raw.get('year') or '')[:4],
        'seasons': seasons,
    }


async def _fetch_emby_context(tmdb_id: int, media_type: str, library_name: str = '') -> dict[str, Any]:
    from .refiner_engine.services.emby import EmbyClient
    emby = EmbyClient()
    try:
        item_type = 'Movie' if media_type == 'movie' else 'Series'
        item = await emby.get_item_by_tmdb(str(tmdb_id), item_type)
        existing_episodes: dict[int, set[int]] = {}
        series_id = str((item or {}).get('Id') or '').strip()
        series_path = str((item or {}).get('Path') or '').strip()
        if item_type == 'Series' and series_id:
            start_index = 0
            while True:
                data = await emby._get('/emby/Items', {
                    'ParentId': series_id,
                    'Recursive': 'true',
                    'IncludeItemTypes': 'Episode',
                    'Fields': 'ParentIndexNumber,IndexNumber,IndexNumberEnd,LocationType',
                    'StartIndex': start_index,
                    'Limit': 1000,
                })
                batch = (data or {}).get('Items') or [] if isinstance(data, dict) else []
                for ep in batch:
                    if ep.get('LocationType') == 'Virtual' or ep.get('IsMissing'):
                        continue
                    s = int(ep.get('ParentIndexNumber') or 0)
                    e_start = int(ep.get('IndexNumber') or 0)
                    e_end = int(ep.get('IndexNumberEnd') or e_start)
                    if s >= 0 and e_start > 0:
                        for e in range(e_start, max(e_start, min(e_end, e_start + 10)) + 1):
                            existing_episodes.setdefault(s, set()).add(e)
                total = int((data or {}).get('TotalRecordCount') or 0) if isinstance(data, dict) else 0
                start_index += len(batch)
                if not batch or start_index >= total or start_index >= 10000:
                    break
        libraries = []
        if not series_path:
            libraries = await emby.get_libraries()
        return {
            'series_id': series_id,
            'series_path': series_path,
            'existing_episodes': existing_episodes,
            'libraries': libraries,
            'library_name': library_name,
        }
    finally:
        await emby.close()


def _resolve_target_115_relative_segments(
    emby_ctx: dict[str, Any],
    cms_cfg: dict[str, Any],
    title: str,
    tmdb_id: int,
    media_type: str,
) -> tuple[list[str], str, str]:
    """Return (relative_segments_under_MEDIA_115_CID, full_115_path, local_emby_path)."""
    local_root = str(cms_cfg.get('LOCAL_PATH') or '/media').rstrip('/')
    cloud_root_path = str(cms_cfg.get('MEDIA_115_CID_PATH') or '/115/115影视').rstrip('/')
    series_path = str(emby_ctx.get('series_path') or '').strip()

    if series_path:
        local_path = series_path
        if media_type == 'movie' and PurePosixPath(local_path).suffix.lower() in (VIDEO_SUFFIXES | {'.strm'}):
            local_path = str(PurePosixPath(local_path).parent)
    else:
        lib_name = str(emby_ctx.get('library_name') or '').strip()
        libraries = emby_ctx.get('libraries') or []
        chosen_loc = ''
        for lib in libraries:
            if lib_name and str(lib.get('Name') or '').strip().casefold() == lib_name.casefold():
                locs = [str(x).strip() for x in (lib.get('Locations') or []) if str(x).strip()]
                if locs:
                    chosen_loc = locs[0]
                    break
        if not chosen_loc:
            raise ValueError('Emby 中尚未找到该条目且未匹配到有效媒体库路径，请确认条目已在 Emby 中存在')
        safe_title = _safe_filename(title) or f'tmdb_{tmdb_id}'
        local_path = f"{chosen_loc.rstrip('/')}/{safe_title} {{tmdbid={int(tmdb_id)}}}"

    # Convert local_path (/media/115/115影视/...) -> cloud_path (/115/115影视/...)
    if local_path.startswith(local_root + '/'):
        cloud_path = local_path[len(local_root):]
    elif local_path.startswith(cloud_root_path + '/'):
        cloud_path = local_path
    else:
        raise ValueError(f'Emby 路径不在 CMS 115 同步目录 ({local_root}{cloud_root_path}) 下: {local_path}')

    if not cloud_path.startswith(cloud_root_path + '/'):
        raise ValueError(f'目标路径不在 115 影视库根目录 ({cloud_root_path}) 下: {cloud_path}')

    rel = cloud_path[len(cloud_root_path):].strip('/')
    segments = [seg for seg in rel.split('/') if seg]
    if not segments:
        raise ValueError('解析到的 115 目标子目录为空')
    return segments, cloud_path, local_path


def _extract_season_episode_info(rel_path: str) -> tuple[int, int, bool]:
    """Return (season, episode, is_explicit_sxxexx) with full Season 0 / S00Exx support."""
    from .refiner_engine.routers.gaps import _explicit_title_seasons, _season_episode_from_text

    p = PurePosixPath(rel_path)
    name = p.name
    m = _EXPLICIT_SXXEXX_RE.search(name)
    if m:
        return int(m.group(1)), int(m.group(2)), True

    hint = -1
    for part in reversed(p.parts[:-1]):
        if _SPECIAL_DIR_RE.search(part):
            hint = 0
            break
        ex = _explicit_title_seasons(part)
        if len(ex) == 1:
            hint = next(iter(ex))
            break
    if hint < 0:
        ex_name = _explicit_title_seasons(name)
        if len(ex_name) == 1:
            hint = next(iter(ex_name))
        elif _SPECIAL_DIR_RE.search(name):
            hint = 0

    season, episode = _season_episode_from_text(name, hint)
    is_explicit_special = bool(season == 0 and episode > 0 and hint == 0)
    return season, episode, is_explicit_special


def _is_valid_tv_season_episode(
    season: int,
    episode: int,
    seasons_map: dict[int, int],
    *,
    allow_explicit_special: bool = False,
) -> bool:
    if season < 0 or season > 99 or episode < 1:
        return False
    if season in seasons_map:
        max_ep = int(seasons_map[season] or 0)
        return True if max_ep <= 0 else episode <= max_ep
    if season == 0 and allow_explicit_special and episode <= 999:
        return True
    return False


def _fallback_regex_match(
    video_files: list[str],
    media_type: str,
    title: str,
    seasons_map: dict[int, int],
    existing_episodes: dict[int, set[int]],
    skip_existing: bool,
    *,
    used_targets: set[tuple[int, int]] | None = None,
) -> dict[str, Any]:
    mappings = []
    warnings = []
    seen_targets: set[tuple[int, int]] = set(used_targets or set())
    for idx, rel_path in enumerate(video_files):
        p = PurePosixPath(rel_path)
        name = p.name
        ext = p.suffix.lower() or '.mkv'
        if media_type == 'movie':
            action = 'import' if (idx == 0 and (0, 0) not in seen_targets) else 'skip'
            if action == 'import':
                seen_targets.add((0, 0))
            mappings.append({
                'index': idx,
                'path': rel_path,
                'name': name,
                'action': action,
                'season': 0,
                'episode': 0,
                'target_name': _build_target_filename(title, 'movie', 0, 0, ext),
                'target_folder': '',
                'reason': '主影片' if action == 'import' else '额外视频文件',
            })
            continue

        season, episode, is_explicit = _extract_season_episode_info(rel_path)
        if _is_valid_tv_season_episode(season, episode, seasons_map, allow_explicit_special=is_explicit):
            key = (season, episode)
            ep_str = f'{episode:02d}' if episode < 100 else f'{episode:03d}'
            if skip_existing and episode in existing_episodes.get(season, set()):
                mappings.append({
                    'index': idx, 'path': rel_path, 'name': name, 'action': 'skip',
                    'season': season, 'episode': episode,
                    'target_name': _build_target_filename(title, 'tv', season, episode, ext),
                    'target_folder': '',
                    'reason': 'Emby 已存在该集',
                })
            elif key in seen_targets:
                mappings.append({
                    'index': idx, 'path': rel_path, 'name': name, 'action': 'skip',
                    'season': season, 'episode': episode,
                    'target_name': _build_target_filename(title, 'tv', season, episode, ext),
                    'target_folder': '',
                    'reason': '重复集数，跳过',
                })
            else:
                seen_targets.add(key)
                tag = '特别篇' if season == 0 else '规则识别'
                mappings.append({
                    'index': idx, 'path': rel_path, 'name': name, 'action': 'import',
                    'season': season, 'episode': episode,
                    'target_name': _build_target_filename(title, 'tv', season, episode, ext),
                    'target_folder': f'Season {season}',
                    'reason': f'{tag} S{season:02d}E{ep_str}',
                })
        else:
            mappings.append({
                'index': idx, 'path': rel_path, 'name': name, 'action': 'skip',
                'season': 0, 'episode': 0, 'target_name': name,
                'target_folder': '',
                'reason': '未能匹配到有效 TMDB 季集',
            })
            warnings.append(f'未识别文件: {name}')
    return {'summary': '已使用规则引擎完成季集匹配', 'warnings': warnings, 'mappings': mappings, 'engine': 'regex'}


def _extract_json_object(text: str) -> dict[str, Any]:
    raw = str(text or '').strip()
    if raw.startswith('```'):
        raw = re.sub(r'^```(?:json)?\s*', '', raw)
        raw = re.sub(r'\s*```$', '', raw)
    start = raw.find('{')
    end = raw.rfind('}')
    if start < 0 or end <= start:
        raise ValueError('AI 返回内容不包含有效 JSON')
    return json.loads(raw[start:end + 1])


def _llm_safe_label(rel_path: str) -> tuple[str, str]:
    """Strip file extension and replace dots with spaces so gateway host/domain redactors don't mangle S01E02.mkv."""
    p = PurePosixPath(rel_path)
    stem = re.sub(r'\.+', ' ', p.stem).strip()
    parent = str(p.parent)
    if parent in ('', '.'):
        return stem, stem
    clean_parent = re.sub(r'\.+', ' ', parent).strip()
    return stem, f'{clean_parent}/{stem}'


def _call_llm_match_sync(
    llm_cfg: dict[str, str],
    video_files: list[str],
    media_type: str,
    title: str,
    original_title: str,
    year: str,
    tmdb_id: int,
    tmdb_seasons: list[dict[str, Any]],
    existing_episodes: dict[int, set[int]],
    hint: str,
    skip_existing: bool,
) -> dict[str, Any]:
    existing_summary = {
        f'S{s:02d}': _format_episode_ranges(eps)
        for s, eps in sorted(existing_episodes.items())
        if eps
    }
    file_entries = []
    for i, p in enumerate(video_files):
        clean_name, clean_path = _llm_safe_label(p)
        file_entries.append({'index': i, 'name': clean_name, 'path': clean_path})
    system_prompt = (
        '你是严格、专业的影视媒体库整理助手。你必须按以下优先级完成两件事：\n'
        '【第一优先级：作品身份核验（最高红线）】\n'
        '先仔细核对 files 中的文件名/目录名，判断这份 115 分享是否真的是目标作品（title / original_title / 常见中英文译名、别名、缩写，结合 year）。\n'
        '- 如果分享内容明显是【另一部完全不同的影视作品】（例如目标是《蜡笔小新》，而分享文件是《新扎师兄1988》），'
        '你必须设置 "title_match": false，填写 "detected_title" 和 "mismatch_reason"，并将 mappings 中所有文件全部设为 "action": "skip"，绝不允许张冠李戴！\n'
        '- 如果文件名仅包含集数/季号（如 "01.mkv", "S01E01.mkv"）而没有出现其他冲突作品名，视为可以匹配目标作品（"title_match": true）。\n'
        '【第二优先级：TMDB 季集映射】\n'
        '严格要求：\n'
        '1. 只输出合法 JSON 对象，不要输出任何额外解释或 markdown 代码块。\n'
        '2. JSON 结构：{"title_match":true|false,"detected_title":"从文件名识别出的作品名","mismatch_reason":"不匹配原因(匹配时为空字符串)","summary":"简短中文总结","warnings":["注意事项"],"mappings":[{"index":0,"action":"import"|"skip","season":1,"episode":1,"reason":"简短原因"}]}\n'
        '3. mappings 必须严格按输入 files 的 index 一一对应，禁止编造不存在的文件后缀或把标准视频文件误判为非视频。\n'
        '4. 对于剧集(tv)：正片 season 必须在 tmdb_seasons 中存在且 episode 在 1..episode_count 范围内；'
        '支持 Season 0（特别篇/Specials，season=0）：当 tmdb_seasons 包含 season_number=0 或文件名明确标注 S00Exx / 位于 Season 0 / Specials / 特别篇目录时，'
        '请正确映射为 season=0 与对应 episode（不要一刀切丢弃特别篇）；'
        '如为连续总集数或非标准命名（如 EP01、第12集、纯数字），按 TMDB 各季集数或 user_hint 拆分到正确季号与季内集号；'
        '纯粹的无关花絮/预告/OP/ED/样本/无法确认集数的文件设为 action="skip"。\n'
        '5. 如果 skip_existing=true 且某集（含 S00 特别篇）已经在 existing_emby_episodes 中存在，请设为 action="skip" 并说明 "Emby 已存在该集"。\n'
        '6. 同一 (season, episode) 只能有一个 action="import"，重复版本保留更优的一个。\n'
        '7. 对于电影(movie)：主正片设为 action="import", season=0, episode=0，其余花絮/预告设为 "skip"。'
    )
    user_payload = {
        'title': title,
        'original_title': original_title,
        'year': year,
        'tmdb_id': tmdb_id,
        'media_type': media_type,
        'user_hint': hint,
        'skip_existing': skip_existing,
        'tmdb_seasons': tmdb_seasons,
        'existing_emby_episodes': existing_summary,
        'files': file_entries,
    }
    resp = requests.post(
        f"{llm_cfg['base_url']}/chat/completions",
        headers={
            'Authorization': f"Bearer {llm_cfg['api_key']}",
            'Content-Type': 'application/json',
        },
        json={
            'model': llm_cfg['model'],
            'temperature': 0.1,
            'messages': [
                {'role': 'system', 'content': system_prompt},
                {'role': 'user', 'content': json.dumps(user_payload, ensure_ascii=False)},
            ],
        },
        timeout=(5, 65),
    )
    resp.raise_for_status()
    data = resp.json()
    content = (((data.get('choices') or [{}])[0]).get('message') or {}).get('content') or ''
    return _extract_json_object(content)


async def generate_ai_plan(
    *,
    share_code: str,
    receive_code: str,
    media_type: str,
    tmdb_id: int,
    series_id: str,
    title: str,
    library_name: str,
    hint: str,
    skip_existing: bool,
    tmdb_meta: dict[str, Any] | None = None,
    emby_ctx: dict[str, Any] | None = None,
    cms_cfg: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from .season_preview import read_inventory
    from .refiner_engine.services.cloud115 import Cloud115Client

    client = Cloud115Client()
    try:
        all_paths = await asyncio.wait_for(read_inventory(client, share_code, receive_code), 65)
    finally:
        with contextlib.suppress(Exception):
            await client.close()

    video_files = [
        p for p in all_paths
        if PurePosixPath(p).suffix.lower() in VIDEO_SUFFIXES
    ]
    if not video_files:
        raise ValueError('该 115 分享中未检测到可整理的视频文件')
    if len(video_files) > MAX_VIDEO_FILES:
        raise ValueError(f'单次 AI 整理最多支持 {MAX_VIDEO_FILES} 个视频文件，当前分享包含 {len(video_files)} 个')

    if tmdb_meta is None:
        tmdb_meta = await _fetch_tmdb_meta(tmdb_id, media_type)
    tmdb_seasons = tmdb_meta.get('seasons') or []
    seasons_map = {int(s['season_number']): int(s.get('episode_count') or 0) for s in tmdb_seasons}
    if emby_ctx is None:
        emby_ctx = await _fetch_emby_context(tmdb_id, media_type, library_name)
    if cms_cfg is None:
        cms_cfg = await _cms_get_full_sync_config()

    effective_title = str(title or '').strip() or str(tmdb_meta.get('name') or '').strip() or f'tmdb_{tmdb_id}'
    rel_segments, target_115_path, local_emby_path = _resolve_target_115_relative_segments(
        emby_ctx, cms_cfg, effective_title, tmdb_id, media_type
    )

    existing_episodes: dict[int, set[int]] = emby_ctx.get('existing_episodes') or {}

    # Step 1: Deterministic pre-filtering for large shares (> 50 videos) when skip_existing=True
    pre_skipped: dict[int, dict[str, Any]] = {}
    pending_indices: list[int] = []
    if media_type == 'tv' and skip_existing and len(video_files) > LLM_PREFILTER_THRESHOLD:
        for idx, rel_path in enumerate(video_files):
            det_s, det_e, is_explicit = _extract_season_episode_info(rel_path)
            if (
                is_explicit
                and _is_valid_tv_season_episode(det_s, det_e, seasons_map, allow_explicit_special=True)
                and det_e in existing_episodes.get(det_s, set())
            ):
                p = PurePosixPath(rel_path)
                ext = p.suffix.lower() or '.mkv'
                pre_skipped[idx] = {
                    'index': idx,
                    'path': rel_path,
                    'name': p.name,
                    'action': 'skip',
                    'season': det_s,
                    'episode': det_e,
                    'target_name': p.name,
                    'target_folder': '',
                    'reason': 'Emby 已存在该集',
                }
            else:
                pending_indices.append(idx)
    else:
        pending_indices = list(range(len(video_files)))

    # Step 2: Batched LLM execution (only pending files; or a tiny sample if 100% pre-skipped for title verification)
    llm_candidates = _load_llm_candidates()
    engine = 'ai'
    used_model = ''
    warnings: list[str] = []
    title_match = True
    detected_title = ''
    mismatch_reason = ''
    summaries: list[str] = []
    llm_by_idx: dict[int, dict[str, Any]] = {}
    failed_indices: set[int] = set()
    llm_batch_count = 0
    llm_sent_count = 0
    any_llm_succeeded = False

    if llm_candidates:
        if pending_indices:
            if len(pending_indices) > LLM_PREFILTER_THRESHOLD:
                batches = [
                    pending_indices[pos:pos + LLM_BATCH_SIZE]
                    for pos in range(0, len(pending_indices), LLM_BATCH_SIZE)
                ]
            else:
                batches = [pending_indices]
            title_check_only = False
        else:
            # All files were deterministically matched as already in Emby; send a tiny sample only to verify work identity
            sample_size = min(8, len(video_files))
            batches = [list(range(sample_size))]
            title_check_only = True

        preferred_cand_idx = 0
        fallback_warned = False
        llm_title = effective_title
        llm_orig_title = str(tmdb_meta.get('original_name') or '').strip()
        if tmdb_meta.get('name') and tmdb_meta['name'] != llm_title and tmdb_meta['name'] != llm_orig_title:
            llm_orig_title = f"{tmdb_meta['name']} / {llm_orig_title}" if llm_orig_title else tmdb_meta['name']

        for batch_num, batch_indices in enumerate(batches):
            batch_files = [video_files[i] for i in batch_indices]
            llm_batch_count += 1
            llm_sent_count += len(batch_files)
            batch_result = None
            cand_order = list(range(preferred_cand_idx, len(llm_candidates))) + list(range(0, preferred_cand_idx))
            for cand_i in cand_order:
                cand = llm_candidates[cand_i]
                try:
                    batch_result = await asyncio.to_thread(
                        _call_llm_match_sync,
                        cand,
                        batch_files,
                        media_type,
                        llm_title,
                        llm_orig_title,
                        tmdb_meta.get('year', ''),
                        tmdb_id,
                        tmdb_seasons,
                        existing_episodes,
                        hint,
                        skip_existing,
                    )
                    preferred_cand_idx = cand_i
                    used_model = f"{cand.get('name', 'ai')}:{cand['model']}"
                    if cand_i > 0 and not fallback_warned:
                        warnings.append(f"主模型暂不可达，已自动切换至兜底模型 ({cand['model']})")
                        fallback_warned = True
                    any_llm_succeeded = True
                    break
                except Exception as exc:
                    LOG.warning(
                        '[GAPS-AI-IMPORT] LLM candidate %s batch=%s/%s failed: %s',
                        cand.get('name'), batch_num + 1, len(batches), type(exc).__name__,
                    )

            if batch_result is None:
                if not title_check_only:
                    failed_indices.update(batch_indices)
                continue

            if batch_result.get('title_match') is False:
                title_match = False
                detected_title = str(batch_result.get('detected_title') or '').strip()[:120]
                mismatch_reason = str(batch_result.get('mismatch_reason') or '').strip()[:240]
                break

            if not detected_title and batch_result.get('detected_title'):
                detected_title = str(batch_result.get('detected_title') or '').strip()[:120]
            batch_sum = str(batch_result.get('summary') or '').strip()
            if batch_sum and batch_sum not in summaries:
                summaries.append(batch_sum[:200])
            for w in batch_result.get('warnings') or []:
                ws = str(w).strip()[:200]
                if ws and ws not in warnings:
                    warnings.append(ws)

            if not title_check_only:
                for row in batch_result.get('mappings') or []:
                    if isinstance(row, dict) and isinstance(row.get('index'), int):
                        local_i = row['index']
                        if 0 <= local_i < len(batch_indices):
                            llm_by_idx[batch_indices[local_i]] = row

        if not any_llm_succeeded:
            warnings.append('AI 模型暂时不可用，已自动回退为规则引擎匹配，请核对结果')
            engine = 'regex'
        elif failed_indices:
            warnings.append(f'部分批次（{len(failed_indices)} 个文件）AI 响应异常，已对这些文件自动使用规则引擎兜底')
    else:
        warnings.append('未检测到已配置的 AI 模型密钥，已使用规则引擎匹配')
        engine = 'regex'

    # Step 3: Build unified validated mappings (preserving original order 0..len(video_files)-1)
    if not any_llm_succeeded:
        fallback = _fallback_regex_match(
            video_files, media_type, effective_title, seasons_map, existing_episodes, skip_existing
        )
        fallback['warnings'] = warnings + fallback.get('warnings', [])
        validated_mappings = fallback['mappings']
        summary = fallback['summary']
        warnings = fallback['warnings']
    else:
        if not title_match:
            reason_text = mismatch_reason or f'分享内容（{detected_title or "未知作品"}）与当前目标作品《{effective_title}》不一致，已拦截'
            summary = f'作品不匹配，已拦截：{reason_text}'
            warnings.insert(0, reason_text)
        elif pre_skipped and not pending_indices:
            summary = f'已核验作品一致，全部 {len(pre_skipped)} 个视频均已在 Emby 中存在，无需重复入库'
        elif summaries:
            prefix = f'预过滤跳过 {len(pre_skipped)} 个已存在集，分 {llm_batch_count} 批送 AI 解析 {llm_sent_count} 个文件：' if (pre_skipped or llm_batch_count > 1) else ''
            summary = (prefix + '；'.join(summaries[:2]))[:300]
        else:
            summary = 'AI 已对照 TMDB 完成整理方案'

        # Compute regex fallback for any partial failed batches
        partial_regex_by_idx: dict[int, dict[str, Any]] = {}
        if title_match and failed_indices:
            ordered_failed = sorted(failed_indices)
            fb_sub = _fallback_regex_match(
                [video_files[i] for i in ordered_failed],
                media_type,
                effective_title,
                seasons_map,
                existing_episodes,
                skip_existing,
            )
            for local_i, row in enumerate(fb_sub['mappings']):
                partial_regex_by_idx[ordered_failed[local_i]] = row

        validated_mappings = []
        used_targets: set[tuple[int, int]] = set()
        for idx, rel_path in enumerate(video_files):
            p = PurePosixPath(rel_path)
            ext = p.suffix.lower() or '.mkv'

            if not title_match:
                validated_mappings.append({
                    'index': idx,
                    'path': rel_path,
                    'name': p.name,
                    'action': 'skip',
                    'season': 0,
                    'episode': 0,
                    'target_name': p.name,
                    'target_folder': '',
                    'reason': mismatch_reason or '作品不匹配，已拦截',
                })
                continue

            if idx in pre_skipped:
                validated_mappings.append(pre_skipped[idx])
                continue

            row = partial_regex_by_idx.get(idx) if idx in partial_regex_by_idx else (llm_by_idx.get(idx) or {})
            action = 'import' if str(row.get('action') or '').lower() == 'import' else 'skip'
            season = int(row.get('season') or 0) if str(row.get('season', '')).lstrip('-').isdigit() else 0
            episode = int(row.get('episode') or 0) if str(row.get('episode', '')).lstrip('-').isdigit() else 0
            reason = str(row.get('reason') or '')[:200]

            det_s, det_e, is_explicit = _extract_season_episode_info(rel_path) if media_type == 'tv' else (0, 0, False)

            # 当作品身份已核验通过、且文件本身带有明确标准 SxxExx（含 S00Exx 特别篇）命名时，防止网关脱敏/模型幻觉误跳过
            if media_type == 'tv' and action == 'skip':
                if not any(k in reason for k in ('已存在', '重复', '花絮', '预告', '样本', 'OP', 'ED')):
                    if _is_valid_tv_season_episode(det_s, det_e, seasons_map, allow_explicit_special=is_explicit):
                        season, episode = det_s, det_e
                        action = 'import'
                        ep_str = f'{det_e:02d}' if det_e < 100 else f'{det_e:03d}'
                        tag = '特别篇校验' if det_s == 0 else '标准季集校验'
                        reason = f'{tag} S{det_s:02d}E{ep_str}'

            if media_type == 'movie':
                season, episode = 0, 0
                if action == 'import' and (0, 0) in used_targets:
                    action = 'skip'
                    reason = '已存在主影片，跳过重复'
                elif action == 'import':
                    used_targets.add((0, 0))
            else:
                if action == 'import':
                    allow_s0 = bool(season == 0 and (0 in seasons_map or (is_explicit and det_s == 0)))
                    if not _is_valid_tv_season_episode(season, episode, seasons_map, allow_explicit_special=allow_s0):
                        action = 'skip'
                        reason = f'季集 S{season:02d}E{episode:02d} 超出 TMDB 范围，已拦截'
                        warnings.append(f'{p.name}: {reason}')
                    elif skip_existing and episode in existing_episodes.get(season, set()):
                        action = 'skip'
                        reason = 'Emby 已存在该集'
                    elif (season, episode) in used_targets:
                        action = 'skip'
                        reason = f'重复目标 S{season:02d}E{episode:02d}，已跳过'
                    else:
                        used_targets.add((season, episode))

            target_name = (
                _build_target_filename(effective_title, media_type, season, episode, ext)
                if action == 'import' else p.name
            )
            validated_mappings.append({
                'index': idx,
                'path': rel_path,
                'name': p.name,
                'action': action,
                'season': season,
                'episode': episode,
                'target_name': target_name,
                'target_folder': f'Season {season}' if (media_type == 'tv' and action == 'import') else '',
                'reason': reason,
            })

    import_count = sum(1 for m in validated_mappings if m['action'] == 'import')
    skip_count = len(validated_mappings) - import_count
    return {
        'engine': engine,
        'model': used_model if engine == 'ai' else 'regex',
        'title_match': title_match,
        'detected_title': detected_title,
        'mismatch_reason': mismatch_reason,
        'summary': summary,
        'warnings': warnings,
        'target_115_path': target_115_path,
        'local_emby_path': local_emby_path,
        'target_115_segments': rel_segments,
        'series_id': emby_ctx.get('series_id') or series_id,
        'total_videos': len(video_files),
        'import_count': import_count,
        'skip_count': skip_count,
        'pre_filtered_count': len(pre_skipped),
        'llm_sent_count': llm_sent_count,
        'llm_batch_count': llm_batch_count,
        'tmdb_meta': tmdb_meta,
        'mappings': validated_mappings,
    }


def _default_stages() -> list[dict[str, str]]:
    return [
        {'key': 'analyze', 'label': 'AI 对照 TMDB 匹配', 'status': 'pending', 'detail': ''},
        {'key': 'transfer', 'label': '115 转存到临时目录', 'status': 'pending', 'detail': ''},
        {'key': 'organize', 'label': '115 重命名并归档至正式库', 'status': 'pending', 'detail': ''},
        {'key': 'cms_sync', 'label': 'CMS 增量同步 STRM', 'status': 'pending', 'detail': ''},
        {'key': 'emby_verify', 'label': 'Emby 刷新并核验入库', 'status': 'pending', 'detail': ''},
        {'key': 'gap_refresh', 'label': '刷新缺失记录消除缺集标记', 'status': 'pending', 'detail': ''},
    ]


class AiJobStore:
    def __init__(self, path: str = DB_PATH):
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
        fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        os.chmod(self.path, 0o600)
        with self.connect() as c:
            c.execute('BEGIN IMMEDIATE')
            c.execute('''CREATE TABLE IF NOT EXISTS ai_jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                status TEXT NOT NULL,
                stage TEXT NOT NULL DEFAULT 'analyze',
                message TEXT NOT NULL DEFAULT '',
                stages_json TEXT NOT NULL DEFAULT '[]',
                result_json TEXT NOT NULL DEFAULT '{}',
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )''')
            columns = {row['name'] for row in c.execute('PRAGMA table_info(ai_jobs)')}
            for name, declaration in (
                ('fingerprint', 'TEXT'),
                ('request_json', "TEXT NOT NULL DEFAULT '{}'"),
                ('checkpoint_json', "TEXT NOT NULL DEFAULT '{}'"),
                ('transfer_started', 'INTEGER NOT NULL DEFAULT 0'),
                ('retry_after', 'REAL NOT NULL DEFAULT 0'),
                ('attempts', 'INTEGER NOT NULL DEFAULT 0'),
            ):
                if name not in columns:
                    c.execute(f'ALTER TABLE ai_jobs ADD COLUMN {name} {declaration}')
            c.execute('CREATE UNIQUE INDEX IF NOT EXISTS ai_job_fingerprint ON ai_jobs(fingerprint)')
            # Old workers never saved requests or send boundaries. They cannot
            # be replayed safely, even when their last stage says "analyze".
            c.execute("""UPDATE ai_jobs SET status='failed',
                      message='旧任务缺少恢复记录，请人工核验 115 目录；未自动重发',
                      transfer_started=1,updated_at=CURRENT_TIMESTAMP
                      WHERE request_json='{}' AND status IN ('queued','processing','recovering')""")

    @staticmethod
    def intent(req):
        # Display labels, AI explanations and input ordering do not change
        # the work. Changing the selected files or their targets does.
        mappings = [
            {k: m.get(k) for k in ('path', 'action', 'season', 'episode', 'target_name')}
            for m in (req.get('mappings') or [])
        ]
        mappings.sort(key=lambda m: json.dumps(m, sort_keys=True))
        return {
            'mappings': mappings, 'skip_existing': bool(req.get('skip_existing', True)),
            'library_name': req.get('library_name', ''), 'hint': req.get('hint', '') if not mappings else '',
        }

    def enqueue(self, req) -> dict[str, Any]:
        fp = hashlib.sha256(json.dumps(
            [req['share_code'], req['media_type'], int(req['tmdb_id'])]
        ).encode()).hexdigest()
        with self.connect() as c:
            c.execute('BEGIN IMMEDIATE')
            old = c.execute('SELECT * FROM ai_jobs WHERE fingerprint=?', (fp,)).fetchone()
            retry = old and old['status'] == 'failed' and not old['transfer_started']
            if old and not retry:
                if self.intent(json.loads(old['request_json'])) != self.intent(req):
                    raise ValueError('该分享已有不同整理范围的任务，请先核验原任务；未重复转存')
                jid, created = old['id'], False
            elif retry:
                jid, created = old['id'], True
                c.execute("""UPDATE ai_jobs SET status='queued',stage='analyze',
                          request_json=?,checkpoint_json='{}',result_json='{}',stages_json=?,
                          message='已重新加入 AI 入库队列',retry_after=0,attempts=0,
                          updated_at=CURRENT_TIMESTAMP WHERE id=?""",
                          (json.dumps(req, ensure_ascii=False), json.dumps(_default_stages()), jid))
            else:
                jid = c.execute("""INSERT INTO ai_jobs
                    (status,stage,message,stages_json,request_json,fingerprint)
                    VALUES('queued','analyze','已加入 AI 入库队列',?,?,?)""",
                    (json.dumps(_default_stages()), json.dumps(req, ensure_ascii=False), fp)).lastrowid
                created = True
        return dict(self.get(jid), created=created)

    def private(self, jid):
        with self.connect() as c:
            row = c.execute('SELECT * FROM ai_jobs WHERE id=?', (jid,)).fetchone()
        return dict(row) if row else None

    def checkpoint(self, jid, value=None):
        if value is not None:
            with self.connect() as c:
                c.execute('UPDATE ai_jobs SET checkpoint_json=?,updated_at=CURRENT_TIMESTAMP WHERE id=?',
                          (json.dumps(value, ensure_ascii=False), jid))
        return json.loads(self.private(jid)['checkpoint_json'])

    def reserve_transfer(self, jid):
        with self.connect() as c:
            return c.execute("""UPDATE ai_jobs SET transfer_started=1,updated_at=CURRENT_TIMESTAMP
                WHERE id=? AND transfer_started=0 AND status='processing'
                AND checkpoint_json<>'{}'""", (jid,)).rowcount == 1

    def defer(self, jid):
        with self.connect() as c:
            row = c.execute('SELECT attempts FROM ai_jobs WHERE id=?', (jid,)).fetchone()
            if row:
                delay = min(600, 30 * (2 ** min(int(row[0]), 5)))
                c.execute('UPDATE ai_jobs SET retry_after=?,attempts=attempts+1 WHERE id=?',
                          (time.time() + delay, jid))

    def get(self, jid: int) -> dict[str, Any] | None:
        with self.connect() as c:
            row = c.execute('SELECT * FROM ai_jobs WHERE id=?', (jid,)).fetchone()
        if not row:
            return None
        return {
            'job_id': row['id'],
            'status': row['status'],
            'stage': row['stage'],
            'message': row['message'],
            'stages': json.loads(row['stages_json'] or '[]'),
            'result': json.loads(row['result_json'] or '{}'),
            'updated_at': row['updated_at'],
        }

    def update(self, jid: int, *, status: str | None = None, stage: str | None = None,
               message: str | None = None, stages: list[dict] | None = None,
               result: dict | None = None) -> None:
        current = self.get(jid)
        if not current:
            return
        with self.connect() as c:
            c.execute(
                '''UPDATE ai_jobs SET status=?, stage=?, message=?, stages_json=?, result_json=?,
                   updated_at=CURRENT_TIMESTAMP WHERE id=?''',
                (
                    status if status is not None else current['status'],
                    stage if stage is not None else current['stage'],
                    message if message is not None else current['message'],
                    json.dumps(stages if stages is not None else current['stages'], ensure_ascii=False),
                    json.dumps(result if result is not None else current['result'], ensure_ascii=False),
                    jid,
                ),
            )


async def _walk_115_folder(client, folder_id: str, prefix: str = '') -> list[dict[str, Any]]:
    from .gaps_quick_import import _list_cloud_children, _is_cloud_folder, _cloud_item_name, _cloud_item_id
    collected: list[dict[str, Any]] = []
    for item in await _list_cloud_children(client, folder_id):
        name = _cloud_item_name(item)
        if not name:
            continue
        rel = f'{prefix}/{name}' if prefix else name
        if _is_cloud_folder(item):
            cid = _cloud_item_id(item, folder=True)
            if cid:
                collected.extend(await _walk_115_folder(client, cid, rel))
        else:
            fid = _cloud_item_id(item, folder=False)
            if fid:
                collected.append({
                    'fid': fid,
                    'parent_cid': str(folder_id),
                    'name': name,
                    'size': int(item.get('s') or item.get('size') or item.get('file_size') or 0),
                    'sha1': str(item.get('sha') or item.get('sha1') or '').lower(),
                    'rel_path': rel,
                    'parent_rel': prefix,
                    'stem': PurePosixPath(name).stem,
                    'suffix': PurePosixPath(name).suffix.lower(),
                })
    return collected


def _set_stage(stages: list[dict[str, str]], key: str, status: str, detail: str = '') -> None:
    for row in stages:
        if row['key'] == key:
            row['status'] = status
            if detail:
                row['detail'] = detail[:240]
            break


class RecoveryPending(Exception):
    """A sent transfer or downstream inventory is not yet observable."""


class ImportConflict(Exception):
    """Fail closed when recovery cannot establish an unambiguous file identity."""


def _check_file_identity(actual, expected):
    if actual['fid'] != expected['fid'] or (
        expected.get('size') and actual.get('size') != expected['size']
    ) or (expected.get('sha1') and actual.get('sha1') != expected['sha1']):
        raise ImportConflict('115 文件身份或大小发生变化，已停止整理，请核对目标目录')


def _expected_emby_paths(plan, operations, media_type):
    root = str(plan.get('local_emby_path') or '').rstrip('/')
    paths = set()
    for op in operations:
        if op['kind'] != 'video':
            continue
        parent = f"{root}/Season {op['season']}" if media_type == 'tv' else root
        paths.add(str(PurePosixPath(parent) / PurePosixPath(op['target_name']).with_suffix('.strm')))
    return paths


def _emby_file_paths(items):
    paths = set()
    for item in items:
        if item.get('LocationType') == 'Virtual' or item.get('IsMissing'):
            continue
        for value in [item.get('Path')] + [s.get('Path') for s in item.get('MediaSources') or []]:
            if value:
                paths.add(str(value).replace('\\', '/'))
    return paths


async def _organize_ai_files(store, jid, req, checkpoint, client):
    """Persist every source/destination before the first rename or move."""
    from .gaps_quick_import import _ensure_cloud_child_folder
    plan = checkpoint['plan']
    if not checkpoint.get('dest_base_cid'):
        dest = checkpoint['media_root_cid']
        for segment in plan['target_115_segments']:
            dest = await _ensure_cloud_child_folder(client, dest, segment)
        checkpoint['dest_base_cid'] = dest
        store.checkpoint(jid, checkpoint)

    if 'operations' not in checkpoint:
        files = await _walk_115_folder(client, checkpoint['stage_cid'])
        videos = [f for f in files if f['suffix'] in VIDEO_SUFFIXES]
        used, seasons, operations, destinations = set(), {}, [], set()
        for item in [m for m in plan['mappings'] if m.get('action') == 'import']:
            path = str(item.get('path') or '').strip('/')
            candidates = [f for f in videos if f['fid'] not in used and f['rel_path'].strip('/') == path]
            if not candidates:
                candidates = [f for f in videos if f['fid'] not in used and (
                    f['rel_path'].endswith('/' + path) or path.endswith('/' + f['rel_path'])
                )]
            if not candidates:
                candidates = [f for f in videos if f['fid'] not in used and f['name'] == PurePosixPath(path).name]
            if not candidates:
                raise RecoveryPending('等待 115 分享内所选文件完整落地；不会重复转存')
            if len(candidates) != 1:
                raise ImportConflict('分享中存在同名视频，无法唯一确认原文件，请人工核验')
            source = candidates[0]
            if source['size'] <= 0:
                raise RecoveryPending('115 尚未返回完整文件大小，等待文件清单稳定后继续整理')
            used.add(source['fid'])
            season, episode = int(item.get('season') or 0), int(item.get('episode') or 0)
            if req['media_type'] == 'tv' and (season < 0 or episode <= 0):
                raise ImportConflict('所选文件缺少有效季集编号，请人工核验')
            name = str(item.get('target_name') or '').strip() or _build_target_filename(
                req['title'], req['media_type'], season, episode, source['suffix'])
            if name != PurePosixPath(name).name or '\\' in name or name in {'.', '..'}:
                raise ImportConflict('目标文件名无效，已停止整理')
            if PurePosixPath(name).suffix.lower() != source['suffix']:
                raise ImportConflict('目标文件扩展名与源文件不一致，已停止整理')
            dest = checkpoint['dest_base_cid']
            if req['media_type'] == 'tv':
                if season not in seasons:
                    seasons[season] = await _ensure_cloud_child_folder(client, dest, f'Season {season}')
                dest = seasons[season]
            group = [(source, name, 'video')]
            for sub in files:
                if (sub['suffix'] in SUBTITLE_SUFFIXES and
                    (sub['parent_rel'], sub['stem']) == (source['parent_rel'], source['stem'])):
                    group.append((sub, PurePosixPath(name).stem + sub['suffix'], 'subtitle'))
            for original, target, kind in group:
                key = (dest, target.casefold())
                if key in destinations:
                    raise ImportConflict('多个文件指向相同目标名，已停止整理以保留所有版本')
                destinations.add(key)
                operations.append({
                    'fid': original['fid'], 'size': original['size'], 'sha1': original['sha1'],
                    'source_cid': original['parent_cid'], 'source_name': original['name'],
                    'dest_cid': str(dest), 'target_name': target, 'kind': kind,
                    'season': season, 'episode': episode,
                })
        if not operations:
            raise ImportConflict('没有可确认的整理文件')
        checkpoint['operations'] = operations
        store.checkpoint(jid, checkpoint)

    # Include both sides of a move: a crash after the API accepted it can
    # leave the file on either side, with its original ID and content intact.
    current = {
        f['fid']: f for f in (
            await _walk_115_folder(client, checkpoint['stage_cid']) +
            await _walk_115_folder(client, checkpoint['dest_base_cid'])
        )
    }
    operations = checkpoint['operations']
    for op in operations:
        actual = current.get(op['fid'])
        if actual is None:
            raise RecoveryPending('正在核验已转存文件的位置；不会重新转存')
        _check_file_identity(actual, op)
        if actual['parent_cid'] not in {op['source_cid'], op['dest_cid']} or actual['name'] not in {
            op['source_name'], op['target_name'],
        }:
            raise ImportConflict('文件位置或名称已被其他操作改变，请人工核验')
        for other in current.values():
            if other['fid'] == op['fid']:
                continue
            if (other['parent_cid'] in {actual['parent_cid'], op['dest_cid']} and
                other['name'].casefold() == op['target_name'].casefold()):
                raise ImportConflict('目标目录已存在同名文件，已保留原文件并停止覆盖')

    for op in operations:
        actual = current[op['fid']]
        if actual['name'] != op['target_name']:
            response = await client.rename_file(op['fid'], op['target_name'])
            if not isinstance(response, dict) or not response.get('state'):
                raise RecoveryPending('115 重命名结果待核验，后台将继续核对文件 ID')
            actual['name'] = op['target_name']
        if actual['parent_cid'] != op['dest_cid']:
            response = await client.move_files([op['fid']], op['dest_cid'])
            if not isinstance(response, dict) or not response.get('state'):
                raise RecoveryPending('115 归档结果待核验，后台将继续核对文件 ID')
            actual['parent_cid'] = op['dest_cid']

    landed = {f['fid']: f for f in await _walk_115_folder(client, checkpoint['dest_base_cid'])}
    expected, moved_count = {}, 0
    for op in operations:
        actual = landed.get(op['fid'])
        if not actual or actual['parent_cid'] != op['dest_cid'] or actual['name'] != op['target_name']:
            raise RecoveryPending('等待 115 正式目录确认全部文件落地')
        _check_file_identity(actual, op)
        if op['kind'] == 'video':
            moved_count += 1
            if req['media_type'] == 'tv':
                expected.setdefault(op['season'], set()).add(op['episode'])
    checkpoint['organized'] = True
    store.checkpoint(jid, checkpoint)
    return moved_count, expected


async def _run_ai_job(store: AiJobStore, jid: int, req: dict[str, Any]) -> None:
    from .gaps_quick_import import _ensure_cloud_child_folder
    from .hdhive_transfer_folders import resolve_hdhive_category_folder
    from .refiner_engine.services.cloud115 import Cloud115Client
    from .refiner_engine.services.emby import EmbyClient

    stages = store.get(jid)['stages'] or _default_stages()
    checkpoint = store.checkpoint(jid)
    client = None
    try:
        if store.private(jid)['transfer_started'] and not (
            checkpoint.get('plan') and checkpoint.get('stage_cid') and checkpoint.get('media_root_cid')
        ):
            raise ImportConflict('转存已经发送但恢复记录不完整，请人工核验 115；不会重复转存')
        # Stage 1: Analyze & match with TMDB
        _set_stage(stages, 'analyze', 'running', '正在读取分享并调用 AI 对照 TMDB 匹配')
        store.update(jid, status='processing', stage='analyze', message='正在解析 115 分享并由 AI 对照 TMDB 匹配…', stages=stages)

        if checkpoint.get('plan'):
            plan = checkpoint['plan']
        elif req.get('mappings'):
            # Re-verify target paths and use user-confirmed mappings
            emby_ctx = await _fetch_emby_context(req['tmdb_id'], req['media_type'], req.get('library_name', ''))
            cms_cfg = await _cms_get_full_sync_config()
            rel_segments, target_115_path, local_emby_path = _resolve_target_115_relative_segments(
                emby_ctx, cms_cfg, req['title'], req['tmdb_id'], req['media_type']
            )
            mappings = [dict(m) for m in req['mappings']]
            series_id = emby_ctx.get('series_id') or req.get('series_id', '')
            plan = {
                'engine': 'confirmed',
                'target_115_path': target_115_path,
                'local_emby_path': local_emby_path,
                'target_115_segments': rel_segments,
                'series_id': series_id,
                'mappings': mappings,
            }
        else:
            plan = await generate_ai_plan(
                share_code=req['share_code'],
                receive_code=req['receive_code'],
                media_type=req['media_type'],
                tmdb_id=req['tmdb_id'],
                series_id=req.get('series_id', ''),
                title=req['title'],
                library_name=req.get('library_name', ''),
                hint=req.get('hint', ''),
                skip_existing=bool(req.get('skip_existing', True)),
            )
            cms_cfg = await _cms_get_full_sync_config()

        if plan.get('title_match') is False:
            raise ValueError(plan.get('mismatch_reason') or f"分享内容与目标作品《{req['title']}》不符，已拦截转存")

        to_import = [m for m in plan['mappings'] if m.get('action') == 'import']
        if not to_import:
            raise ValueError('AI 分析后没有需要入库的新文件（可能已全部存在于 Emby 或未能匹配有效季集）')

        if not checkpoint.get('plan'):
            checkpoint.update(plan=plan, media_root_cid=str(cms_cfg['MEDIA_115_CID']))
            store.checkpoint(jid, checkpoint)
        _set_stage(stages, 'analyze', 'done', f"匹配到 {len(to_import)} 个待整理入库文件")
        store.update(jid, stage='transfer', message=f"已匹配 {len(to_import)} 个文件，正在转存到 115 临时目录…", stages=stages)

        # Stage 2: Transfer share into isolated 115 staging folder
        _set_stage(stages, 'transfer', 'running', '正在创建隔离临时目录并转存 115 分享')
        store.update(jid, stage='transfer', stages=stages)

        client = Cloud115Client()
        if not checkpoint.get('stage_cid'):
            if not checkpoint.get('staging_root_cid'):
                folder_info = await resolve_hdhive_category_folder(req['media_type'])
                staging_root = str((folder_info or {}).get('folder_id') or '').strip()
                if not staging_root:
                    raise ValueError('未解析到 115 转存根目录')
                checkpoint['staging_root_cid'] = staging_root
                store.checkpoint(jid, checkpoint)
            # Stable across restarts, including a crash before saving the CID.
            stage_dir_name = f"_ai_import_{jid}_{store.private(jid)['fingerprint'][:12]}"
            checkpoint['stage_cid'] = await _ensure_cloud_child_folder(
                client, checkpoint['staging_root_cid'], stage_dir_name)
            store.checkpoint(jid, checkpoint)

        if not store.private(jid)['transfer_started']:
            if not store.reserve_transfer(jid):
                raise ImportConflict('任务已被其他执行器接管，请核验原任务')
            tr_resp = await asyncio.wait_for(
                client.transfer_from_share(req['share_code'], req['receive_code'],
                                           folder_id=checkpoint['stage_cid']), 75)
            if not isinstance(tr_resp, dict) or not tr_resp.get('state'):
                raise RecoveryPending('115 转存结果待核验，后台将继续检查目录；不会重复转存')
        _set_stage(stages, 'transfer', 'done', '转存请求已发送，按文件 ID 核验与整理')
        store.update(jid, stage='organize', message='115 转存完成，正在重命名并归档至 115 正式影视库…', stages=stages)

        # Stage 3: Rename & move to official 115 library folder
        _set_stage(stages, 'organize', 'running', f"目标目录: {plan['target_115_path']}")
        store.update(jid, stage='organize', stages=stages)

        moved_count, expected_by_season = await _organize_ai_files(store, jid, req, checkpoint, client)

        _set_stage(stages, 'organize', 'done', f"已重命名并移入 {moved_count} 个视频至 {plan['target_115_path']}")
        store.update(jid, stage='cms_sync', message='115 整理完成，正在触发 CMS 增量同步…', stages=stages)

        # Stage 4: CMS incremental sync
        _set_stage(stages, 'cms_sync', 'running', '正在调用 CMS 增量同步 (/api/sync/lift)')
        store.update(jid, stage='cms_sync', stages=stages)

        cms_resp = await _cms_trigger_incremental_sync()
        cms_msg = str(cms_resp.get('msg') or cms_resp.get('message') or f"code={cms_resp.get('code')}")
        await asyncio.sleep(4)
        _set_stage(stages, 'cms_sync', 'done', f'CMS 增量同步已触发 ({cms_msg[:80]})')
        store.update(jid, stage='emby_verify', message='CMS 增量同步完成，正在通知 Emby 刷新并核验入库…', stages=stages)

        # Stage 5: Emby refresh & verify
        _set_stage(stages, 'emby_verify', 'running', '正在通知 Emby 扫描并核验目标集数')
        store.update(jid, stage='emby_verify', stages=stages)

        emby = EmbyClient()
        emby_ok = False
        series_id = str(plan.get('series_id') or req.get('series_id') or '').strip()
        local_emby_path = str(plan.get('local_emby_path') or '').strip()
        expected_paths = _expected_emby_paths(plan, checkpoint['operations'], req['media_type'])
        try:
            async def _trigger_emby_scan():
                updates = []
                if local_emby_path:
                    updates.append({'Path': local_emby_path, 'UpdateType': 'Changed'})
                    for s in sorted(expected_by_season):
                        updates.append({'Path': f"{local_emby_path.rstrip('/')}/Season {s}", 'UpdateType': 'Created'})
                    await emby._post('/Library/Media/Updated', {'Updates': updates, 'FolderPath': local_emby_path})
                if series_id:
                    await emby._post(
                        f'/Items/{series_id}/Refresh',
                        None,
                        params={
                            'Recursive': 'true',
                            'MetadataRefreshMode': 'Default',
                            'ImageRefreshMode': 'Default',
                            'ReplaceAllMetadata': 'false',
                            'ReplaceAllImages': 'false',
                        },
                    )

            await _trigger_emby_scan()
            for attempt in range(18):
                item_type = 'Movie' if req['media_type'] == 'movie' else 'Series'
                emby_item = await emby.get_item_by_tmdb(str(req['tmdb_id']), item_type)
                if emby_item and emby_item.get('Id'):
                    series_id = str(emby_item['Id'])
                    if req['media_type'] == 'movie':
                        emby_ok = bool(expected_paths) and expected_paths.issubset(_emby_file_paths([emby_item]))
                        if emby_ok:
                            break
                    data = await emby._get('/emby/Items', {
                        'ParentId': series_id,
                        'Recursive': 'true',
                        'IncludeItemTypes': 'Episode',
                        'Fields': 'ParentIndexNumber,IndexNumber,IndexNumberEnd,LocationType,Path,MediaSources',
                        'Limit': 2000,
                    }) if req['media_type'] == 'tv' else {}
                    observed: dict[int, set[int]] = {}
                    episodes = ((data or {}).get('Items') or []) if isinstance(data, dict) else []
                    for ep in episodes:
                        if ep.get('LocationType') == 'Virtual' or ep.get('IsMissing'):
                            continue
                        s = int(ep.get('ParentIndexNumber') or 0)
                        e1 = int(ep.get('IndexNumber') or 0)
                        e2 = int(ep.get('IndexNumberEnd') or e1)
                        if s >= 0 and e1 > 0:
                            for e in range(e1, max(e1, min(e2, e1 + 10)) + 1):
                                observed.setdefault(s, set()).add(e)
                    if (req['media_type'] == 'tv' and expected_paths and
                        expected_paths.issubset(_emby_file_paths(episodes)) and
                        all(expected_by_season[s].issubset(observed.get(s, set())) for s in expected_by_season)):
                        emby_ok = True
                        break
                if attempt == 5:
                    # Mid-way retry: trigger CMS incremental sync + Emby scan once more
                    with contextlib.suppress(Exception):
                        await _cms_trigger_incremental_sync()
                    await asyncio.sleep(3)
                    with contextlib.suppress(Exception):
                        await _trigger_emby_scan()
                await asyncio.sleep(5)
        finally:
            await emby.close()

        if emby_ok:
            _set_stage(stages, 'emby_verify', 'done', 'Emby 已确认新入库条目在线')
        else:
            raise RecoveryPending('115 已整理，等待 Emby 确认全部目标季集；后台将自动继续核验')
        store.update(jid, stage='gap_refresh', message='正在刷新缺失管理缓存以消除缺集标记…', stages=stages)

        # Stage 6: Refresh Gaps series so missing episodes are no longer marked
        _set_stage(stages, 'gap_refresh', 'running', '正在重算该剧缺集状态')
        store.update(jid, stage='gap_refresh', stages=stages)

        gap_refreshed = False
        gap_detail = '已完成'
        if series_id and req['media_type'] == 'tv':
            from .refiner_engine.routers import gaps as gaps_router
            for _ in range(5):
                res = await gaps_router.refresh_gap_series(gaps_router.GapRefreshSeriesPayload(series_id=series_id))
                if isinstance(res, dict) and str(res.get('status') or '').lower() == 'success':
                    gap_refreshed = True
                    gap_detail = str(res.get('message') or '缺集状态已更新')
                    break
                await asyncio.sleep(3)
        else:
            gap_refreshed = True
            gap_detail = '电影条目已刷新'

        _set_stage(stages, 'gap_refresh', 'done', gap_detail)
        final_msg = (
            f"AI 整理入库完成：已归档 {moved_count} 个文件，CMS 增量同步与 Emby 刷新已完成"
            + ("，缺集标记已更新" if gap_refreshed else "（缺集缓存将在稍后同步）")
        )
        store.update(
            jid,
            status='completed',
            stage='gap_refresh',
            message=final_msg,
            stages=stages,
            result={
                'moved_count': moved_count,
                'target_115_path': plan['target_115_path'],
                'series_id': series_id,
                'emby_verified': emby_ok,
                'gap_refreshed': gap_refreshed,
                'seasons': {str(s): sorted(eps) for s, eps in sorted(expected_by_season.items())},
            },
        )
        LOG.info('[GAPS-AI-IMPORT] job=%s completed moved=%s emby_ok=%s gap_refreshed=%s',
                 jid, moved_count, emby_ok, gap_refreshed)
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        sent = bool(store.private(jid)['transfer_started'])
        pending = sent and not isinstance(exc, ImportConflict)
        # Do not persist/return raw upstream errors (they can contain codes).
        err_msg = str(exc) if isinstance(exc, (RecoveryPending, ImportConflict)) else (
            '任务已发送，后台将自动恢复核验；不会重复转存' if sent else
            '分享解析或入库规划失败，尚未转存；请检查分享和目标季集后重试')
        for row in stages:
            if row['status'] == 'running':
                row['status'] = 'running' if pending else 'failed'
                row['detail'] = err_msg[:240]
                break
        store.update(jid, status='recovering' if pending else 'failed', message=err_msg[:300], stages=stages)
        LOG.warning('[GAPS-AI-IMPORT] job=%s recovery=%s error_type=%s', jid, pending, type(exc).__name__)
    finally:
        if client is not None:
            with contextlib.suppress(Exception):
                await client.close()


class AiWorker:
    """One durable queue consumer across processes; flock releases on exit."""

    def __init__(self, store):
        self.store = store

    async def once(self):
        fd = os.open(self.store.path + '.lock', os.O_CREAT | os.O_RDWR, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return
            with self.store.connect() as c:
                row = c.execute("""SELECT * FROM ai_jobs
                    WHERE status IN ('queued','processing','recovering') AND retry_after<=?
                    ORDER BY CASE WHEN retry_after=0 THEN CAST(strftime('%s',created_at) AS REAL)
                    ELSE retry_after END,id LIMIT 1""", (time.time(),)).fetchone()
            if row:
                jid = row['id']
                try:
                    await asyncio.wait_for(
                        _run_ai_job(self.store, jid, json.loads(row['request_json'])), 600)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    sent = bool(self.store.private(jid)['transfer_started'])
                    self.store.update(jid, status='recovering' if sent else 'failed',
                                      message='执行暂时中断，后台将继续核验；不会重复转存' if sent else
                                      '解析任务中断，尚未发送转存，请重新提交')
                    LOG.warning('[GAPS-AI-IMPORT] worker job=%s error_type=%s', jid, type(exc).__name__)
                finally:
                    self.store.defer(jid)
        finally:
            os.close(fd)


def install_ai_routes(app, *, auth=None, write_auth=None, store=None) -> None:
    if getattr(app.state, 'gaps_ai_import', False):
        return
    if auth is None:
        from .subaccount_read_permissions import require_gaps_quick_import
        auth = require_gaps_quick_import
    if write_auth is None:
        from .subaccount_read_permissions import require_gaps_transfer
        write_auth = require_gaps_transfer

    store = store or AiJobStore()
    store.initialize()
    worker = AiWorker(store)
    task = None
    router = APIRouter(prefix='/api/gaps/quick-import/ai', dependencies=[Depends(auth)])

    async def loop():
        while True:
            try:
                await worker.once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning('[GAPS-AI-IMPORT] queue error_type=%s', type(exc).__name__)
            await asyncio.sleep(2)

    def start():
        nonlocal task
        if task is None or task.done():
            task = asyncio.create_task(loop(), name='gaps-ai-import-worker')

    async def stop():
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    @router.post('/preview')
    async def ai_preview(payload: AiPreviewPayload):
        from .request_quick_import_patch import parse_share
        try:
            share = parse_share(payload.share_url, payload.receive_code)
            plan = await generate_ai_plan(
                share_code=share['share_code'],
                receive_code=share['receive_code'],
                media_type=payload.media_type,
                tmdb_id=payload.tmdb_id,
                series_id=payload.series_id,
                title=payload.title,
                library_name=payload.library_name,
                hint=payload.hint,
                skip_existing=payload.skip_existing,
            )
        except (ValueError, TypeError) as exc:
            raise HTTPException(400, str(exc)) from None
        except Exception as exc:
            LOG.warning('[GAPS-AI-IMPORT] preview error=%s', type(exc).__name__)
            raise HTTPException(502, f'AI 解析预览失败: {exc}') from None
        return JSONResponse({'status': 'success', 'data': plan}, headers={'Cache-Control': 'no-store'})

    @router.post('/execute', dependencies=[Depends(write_auth)])
    async def ai_execute(payload: AiExecutePayload):
        from .request_quick_import_patch import parse_share
        try:
            share = parse_share(payload.share_url, payload.receive_code)
        except (ValueError, TypeError) as exc:
            raise HTTPException(400, str(exc)) from None

        req_dict = {
            'share_code': share['share_code'],
            'receive_code': share['receive_code'],
            'media_type': payload.media_type,
            'tmdb_id': payload.tmdb_id,
            'series_id': payload.series_id,
            'title': payload.title,
            'library_name': payload.library_name,
            'hint': payload.hint,
            'skip_existing': payload.skip_existing,
            'mappings': [m.model_dump() for m in payload.mappings] if payload.mappings else None,
        }
        try:
            job = store.enqueue(req_dict)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from None
        start()
        return JSONResponse({'status': 'success', 'data': job}, headers={'Cache-Control': 'no-store'})

    @router.get('/jobs/{job_id}')
    async def ai_job_status(job_id: int):
        if job_id < 1:
            raise HTTPException(400, '任务编号无效')
        start()
        job = store.get(job_id)
        if not job:
            raise HTTPException(404, 'AI 整理任务不存在')
        return JSONResponse({'status': 'success', 'data': job}, headers={'Cache-Control': 'no-store'})

    app.include_router(router)
    previous_lifespan = app.router.lifespan_context

    @contextlib.asynccontextmanager
    async def lifespan(application):
        async with previous_lifespan(application) as state:
            start()
            try:
                yield state
            finally:
                await stop()

    app.router.lifespan_context = lifespan
    app.state.gaps_ai_import = True
    LOG.info('[GAPS-AI-IMPORT] installed routes=/api/gaps/quick-import/ai/* durable_queue=True')
