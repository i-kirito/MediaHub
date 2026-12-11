"""Polling, parsing, matching and dispatch for tg_channel_monitor."""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import sqlite3
import threading
import time
import unicodedata
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import requests

from .rules import (NEW_TV_WHOLE_SEASON_REASON, clean_title, decide, movie_quality_decision,
                    new_tv_whole_season_gate, norm, parse_episodes, parse_seasons,
                    season_complete, season_quality_decision, tv_tier, quality_profile)

GAP_DB = '/workspace/data/refiner/refiner.db'
SYSTEM_DB = '/workspace/data/mediahub.db'
CMS_DB = '/cms-config/cms-online.db'
STRM_ROOT = os.environ.get('EP_115_STRM_BASE_URL', '')
VIDEO_EXTS = {'.mp4', '.mkv', '.avi', '.ts', '.m2ts', '.mts', '.mov', '.wmv', '.flv', '.webm'}
PACKAGE_EXTS = {'.iso'}
OPEN_REQUEST_STATUS = (0, 1, 4, 7)
UA = 'Mozilla/5.0 EmbyPulse-TGChannelMonitor/1.0'
TMDB_RETRY_DELAYS = (0.5, 1.5)

SEASON_WORD = re.compile(r'(?<![A-Za-z])Season\s*\d{1,2}(?!\d)|第\s*[0-9一二三四五六七八九十百]+\s*季', re.I)
EXTRA_NAME = re.compile(
    r'(?i)(?<![A-Za-z])(?:sample|samples|trailer|teasers?|preview|featurette|making[_-]?of|'
    r'花絮|幕后|预告|片花|特典|片尾曲|主题曲|NCOP|NCED|OP|ED|PV|CM)(?![A-Za-z])')
EP_RANGE = re.compile(r'(?<![A-Za-z])E(?:P)?\s*[-_.]?\s*(\d{1,4})\s*[-~至到]\s*E?(?:P)?\s*(\d{1,4})(?!\d)', re.I)
EP_LOOSE = re.compile(r'(?<![A-Za-z])E(?:P)?\s*[-_.]?\s*(\d{1,4})(?!\d)', re.I)
EP_CN = re.compile(r'第\s*(\d{1,4})\s*[集话]')
EP_BRACKET_RANGE = re.compile(r'\[\s*(\d{1,3})\s*[-~]\s*(\d{1,3})\s*\]')
EP_BRACKET = re.compile(r'\[\s*(\d{1,3})\s*\]')
EP_LEADING = re.compile(r'^\s*(\d{1,4})(?=\s*(?:[.\-_ ]|$))')
EPISODE_SEASON = re.compile(r'(?<![A-Za-z])S(\d{1,2})\s*E\d{1,4}(?!\d)', re.I)
RESOLUTION_TOKENS = {360, 480, 540, 576, 720, 1080, 2160}


class MonitorError(RuntimeError):
    pass


class DeadLink(MonitorError):
    pass


class Ambiguous(MonitorError):
    pass


def _truthy(value) -> bool:
    return value is True or str(value or '').strip().lower() in ('1', 'true', 'on', 'yes')


def _message_id(item: dict) -> int:
    guid = str(item.get('guid') or '')
    match = re.search(r'/(\d+)/', guid)
    return int(match.group(1)) if match else 0


def _fingerprint(item: dict) -> str:
    raw = '|'.join(str(item.get(k) or '') for k in ('channel', 'guid', 'share_url', 'access_code', 'title'))
    return hashlib.sha1(raw.encode('utf-8')).hexdigest()


def _parse_115_share(url: str, code: str = '') -> tuple[str, str]:
    parsed = urlparse(str(url or ''))
    host = (parsed.hostname or '').lower()
    if not (host in {'115.com', 'www.115.com', '115cdn.com', 'www.115cdn.com'} or host.endswith('.115.com')):
        raise MonitorError('不是 115 分享链接')
    match = re.search(r'/(?:s|sharing)/([A-Za-z0-9]+)', parsed.path)
    share = match.group(1) if match else (parse_qs(parsed.query).get('share_code') or [''])[0]
    if not re.fullmatch(r'[A-Za-z0-9]{3,64}', share or ''):
        raise MonitorError('115 分享码无效')
    receive = str(code or '').strip()
    if not receive:
        receive = (parse_qs(parsed.query).get('password') or parse_qs(parsed.query).get('receive_code') or [''])[0]
    if receive and not re.fullmatch(r'[A-Za-z0-9]{1,16}', receive):
        raise MonitorError('115 提取码格式无效')
    return share, receive


def _parse_quark_share(url: str, code: str = '') -> tuple[str, str]:
    text = str(url or '') + ((' 提取码 ' + str(code)) if code else '')
    from app.plugins.quark115.quark import parse_share_text
    share = parse_share_text(text)
    if not share.get('pwd_id'):
        raise MonitorError('夸克分享码无效')
    return share['pwd_id'], share.get('passcode') or ''


def _folder(row: dict) -> bool:
    return str(row.get('fc', '1')) == '0' or bool(row.get('cid') and not row.get('fid'))


def _size(row: dict) -> int:
    try:
        return int(row.get('s') or row.get('size') or 0)
    except (TypeError, ValueError):
        return 0


def _reconstruct_paths(rows: list[dict]) -> list[dict]:
    names = {}
    for row in rows:
        if _folder(row) and row.get('cid'):
            names[str(row.get('cid'))] = str(row.get('n') or row.get('name') or '').strip()
    files = []
    for row in rows:
        if _folder(row):
            continue
        name = str(row.get('n') or row.get('name') or '').strip()
        if not name:
            continue
        parts = [name]
        prefix = row.get('__share_prefix')
        if isinstance(prefix, list):
            parts = [*prefix, name]
            path = '/'.join(parts)
        else:
            parent = str(row.get('__share_parent_cid') or row.get('pdir_fid') or '0')
            seen = set()
            while parent not in ('', '0') and parent in names and parent not in seen:
                seen.add(parent)
                parts.append(names[parent])
                parent = str(next((r.get('__share_parent_cid') or r.get('pdir_fid') or '0'
                                   for r in rows if _folder(r) and str(r.get('cid')) == parent), '0'))
            path = '/'.join(reversed(parts))
        files.append({'name': name, 'path': path, 'size': _size(row),
                      'fid': str(row.get('fid') or ''), 'cid': str(row.get('cid') or '')})
    return files


def _inventory_rows(rows: list[dict]) -> dict:
    files = _reconstruct_paths(rows)
    seasons, episodes = set(), set()
    videos = []
    for row in files:
        ext = os.path.splitext(row['name'])[1].lower()
        if ext not in VIDEO_EXTS:
            continue
        videos.append(row)
        eps = parse_episodes(row['path'])
        if not eps:
            path_seasons = parse_seasons(row['path'])
            single = re.search(r'(?<![A-Za-z])E(?:P)?\s*(\d{1,4})(?!\d)', row['path'], re.I)
            if single and path_seasons:
                eps = {(next(iter(sorted(path_seasons))), int(single.group(1)))}
        seasons.update(parse_seasons(row['path']))
        for season, episode in eps:
            seasons.add(season)
            episodes.add((season, episode))
    if not videos:
        raise MonitorError('分享内没有视频文件')
    return {'files': videos, 'seasons': seasons, 'episodes': episodes}


def _episode_ok(value: int) -> bool:
    if value <= 0 or value > 2000:
        return False
    if 1900 <= value <= 2099 or value in RESOLUTION_TOKENS:
        return False
    return True


def _has_explicit_season(text: str) -> bool:
    text = str(text or '')
    return bool(parse_seasons(text) or SEASON_WORD.search(text) or EPISODE_SEASON.search(text))


def _is_extra_file(path: str) -> bool:
    name = os.path.basename(str(path or ''))
    stem = os.path.splitext(name)[0]
    return bool(EXTRA_NAME.search(stem) or EXTRA_NAME.search(os.path.basename(os.path.dirname(str(path or '')))))


def _loose_episode_numbers(text: str) -> set[int]:
    text = str(text or '')
    numbers: set[int] = set()
    for match in EP_RANGE.finditer(text):
        start, end = int(match.group(1)), int(match.group(2))
        if start < end and end - start <= 200:
            numbers.update(range(start, end + 1))
    for match in EP_LOOSE.finditer(text):
        numbers.add(int(match.group(1)))
    for match in EP_CN.finditer(text):
        numbers.add(int(match.group(1)))
    name = os.path.basename(text)
    for match in EP_BRACKET_RANGE.finditer(name):
        start, end = int(match.group(1)), int(match.group(2))
        if start < end and end - start <= 200:
            numbers.update(range(start, end + 1))
    for match in EP_BRACKET.finditer(name):
        numbers.add(int(match.group(1)))
    match = EP_LEADING.search(os.path.splitext(name)[0])
    if match:
        numbers.add(int(match.group(1)))
    return {value for value in numbers if _episode_ok(value)}


def infer_single_season(title: str, media: dict, files: list[dict]) -> dict:
    """Plan S01 inference for a season-less TV share.

    Pure function (no I/O) so the rule can be unit tested offline. Inference is
    allowed only when TMDB reports exactly one regular season and neither the
    message title nor any share path carries an explicit season marker.
    """
    info = {'attempted': False, 'applied': False, 'reason': '',
            'season_count': media.get('season_count'),
            'episodes': []}
    if str(media.get('media_type') or '') != 'tv':
        return info
    paths = [str(row.get('path') or row.get('name') or '') for row in files if isinstance(row, dict)]
    if any(_has_explicit_season(text) for text in (title, media.get('title'))):
        info['reason'] = '标题已显式携带季号，不推定'
        return info
    if any(_has_explicit_season(path) for path in paths):
        info['reason'] = '分享文件名已显式携带季号，不推定'
        return info
    if any(os.path.splitext(path)[1].lower() in PACKAGE_EXTS or '/BDMV/' in '/' + path.upper()
           for path in paths):
        info['reason'] = 'BDMV/ISO 包结构无直出视频，不推定'
        return info
    numbers = media.get('regular_season_numbers')
    count = media.get('season_count')
    tmdb_count = media.get('tmdb_number_of_seasons')
    if not isinstance(numbers, list) or len(numbers) != 1 or int(numbers[0]) != 1 or count != 1:
        info['reason'] = 'TMDB 正片季数不是确定的 1 季，不推定'
        return info
    if tmdb_count not in (None, 1):
        info['reason'] = 'TMDB number_of_seasons 与季列表不一致，不推定'
        return info
    info['attempted'] = True
    found: set[int] = set()
    for path in paths:
        if os.path.splitext(path)[1].lower() in PACKAGE_EXTS:
            continue
        if _is_extra_file(path):
            continue
        found |= _loose_episode_numbers(path)
    if not found:
        info['reason'] = 'TMDB 单季剧，但文件名未提取到集号'
        return info
    info['applied'] = True
    info['episodes'] = sorted(found)
    info['reason'] = 'TMDB 单季剧，推定 S01'
    return info


class Sync115:
    """Minimal synchronous 115 web API client used only by this plugin."""

    def __init__(self, cookie: str):
        self.cookie = str(cookie or '')
        if not self.cookie:
            raise MonitorError('115 Cookie 未配置')
        self.session = requests.Session()
        self.session.headers.update({'Cookie': self.cookie, 'User-Agent': UA})

    def _get(self, url, params=None):
        try:
            response = self.session.get(url, params=params or {}, timeout=20)
            response.raise_for_status()
            data = response.json()
        except (requests.RequestException, ValueError) as exc:
            raise MonitorError('115 请求失败：' + type(exc).__name__) from None
        if not isinstance(data, dict):
            raise MonitorError('115 返回格式异常')
        return data

    def _post(self, url, data=None):
        try:
            response = self.session.post(url, data=data or {}, timeout=25)
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as exc:
            raise MonitorError('115 请求失败：' + type(exc).__name__) from None
        return payload if isinstance(payload, dict) else {}

    def list_folder(self, cid: str) -> list[dict]:
        rows, offset = [], 0
        while True:
            data = self._get('https://webapi.115.com/files', {
                'aid': 1, 'cid': str(cid or '0'), 'o': 'file_name', 'asc': 1,
                'offset': offset, 'limit': 115, 'show_dir': 1, 'format': 'json',
            })
            if not data.get('state'):
                raise MonitorError(str(data.get('error') or '115 目录读取失败'))
            batch = data.get('data') if isinstance(data.get('data'), list) else []
            rows.extend(row for row in batch if isinstance(row, dict))
            if len(batch) < 115:
                break
            offset += 115
        return rows

    def create_folder(self, name: str, parent: str) -> str:
        data = self._post('https://webapi.115.com/files/add', {'pid': str(parent or '0'), 'cname': name})
        if not data.get('state'):
            raise MonitorError(str(data.get('error') or '115 建目录失败'))
        payload = data.get('data') if isinstance(data.get('data'), dict) else {}
        cid = str(payload.get('cid') or payload.get('file_id')
                  or data.get('cid') or data.get('file_id') or '')
        if not cid:
            for row in self.list_folder(parent):
                if _folder(row) and str(row.get('n') or '') == name:
                    cid = str(row.get('cid') or '')
                    break
        if not cid:
            raise MonitorError('115 建目录未返回 cid')
        return cid

    def ensure_folder(self, name: str, parent: str) -> str:
        for row in self.list_folder(parent):
            if _folder(row) and str(row.get('n') or '') == name:
                return str(row.get('cid') or '')
        return self.create_folder(name, parent)

    def resolve_path(self, parts: list[str]) -> str:
        cid = '0'
        for part in parts:
            cid = self.ensure_folder(str(part), cid)
        return cid

    def share_snap(self, code: str, receive: str = '', cid: str = '0', offset: int = 0, limit: int = 100):
        data = self._get('https://webapi.115.com/share/snap', {
            'share_code': code, 'receive_code': receive or '', 'cid': cid,
            'offset': max(0, offset), 'limit': max(1, min(limit, 100)),
            'asc': 1, 'o': 'file_name', 'format': 'json',
        })
        if not data.get('state'):
            raise DeadLink(str(data.get('error') or '分享已失效或需要访问码'))
        return data

    def list_share_files(self, code: str, receive: str = '', cid: str = '0', depth: int = 3,
                         _prefix: list[str] | None = None) -> list[dict]:
        prefix = list(_prefix or [])
        rows, offset = [], 0
        while True:
            data = self.share_snap(code, receive, cid, offset, 100)
            payload = data.get('data') if isinstance(data.get('data'), dict) else {}
            batch = payload.get('list') if isinstance(payload.get('list'), list) else []
            for row in batch:
                if isinstance(row, dict):
                    item = dict(row)
                    item['__share_parent_cid'] = str(cid or '0')
                    item['__share_prefix'] = prefix
                    rows.append(item)
            count = int(payload.get('count') or len(rows))
            if len(batch) < 100 or len(rows) >= count:
                break
            offset += 100
        if depth > 0:
            children = []
            for row in list(rows):
                if _folder(row) and row.get('cid'):
                    name = str(row.get('n') or row.get('name') or '').strip()
                    children.extend(self.list_share_files(code, receive, str(row['cid']), depth - 1,
                                                          prefix + ([name] if name else [])))
            rows.extend(children)
        return rows

    def transfer(self, code: str, receive: str, file_ids: list[str], target: str):
        data = self.share_snap(code, receive)
        payload = data.get('data') if isinstance(data.get('data'), dict) else {}
        snap_id = str((payload.get('shareinfo') or {}).get('snap_id') or '')
        return self._post('https://webapi.115.com/share/receive', {
            'share_code': code, 'receive_code': receive or '', 'snap_id': snap_id,
            'file_id': ','.join(str(x) for x in file_ids), 'cid': str(target or '0'),
        })

    def move(self, file_id: str, target: str):
        return self._post('https://webapi.115.com/files/move', {
            'pid': str(target or '0'), 'fid': str(file_id),
        })

    def rename(self, file_id: str, name: str):
        return self._post('https://webapi.115.com/files/rename', {
            'fid': str(file_id), 'fn': str(name), 'file_name': str(name),
        })

    def wait_file(self, cid: str, name: str, size: int, timeout: float = 300.0) -> dict:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for row in self.list_folder(cid):
                if str(row.get('n') or '') == name and int(row.get('s') or 0) == int(size or 0):
                    return row
            time.sleep(4)
        raise MonitorError('115 文件落地超时')


class TmdbAdapter:
    def __init__(self, key: str, proxy: str = ''):
        self.key = str(key or '')
        self.proxies = {'http': proxy, 'https': proxy} if proxy else None
        if not self.key:
            raise MonitorError('未配置 TMDB API Key')

    def _get(self, url: str):
        attempts = len(TMDB_RETRY_DELAYS) + 1
        last: Exception | None = None
        for attempt in range(attempts):
            try:
                response = requests.get(url, timeout=25, proxies=self.proxies,
                                        headers={'User-Agent': UA, 'Accept': 'application/json'})
                response.raise_for_status()
                return response.json()
            except requests.HTTPError as exc:
                status = getattr(exc.response, 'status_code', 0)
                if status in (400, 401, 403, 404):
                    raise
                last = exc
            except (requests.RequestException, ValueError, RuntimeError) as exc:
                last = exc
            if attempt + 1 < attempts:
                time.sleep(TMDB_RETRY_DELAYS[attempt])
        raise last if last is not None else MonitorError('TMDB 查询失败')

    async def fetch(self, url: str) -> bytes:
        data = await asyncio.to_thread(self._get, url)
        return json.dumps(data).encode('utf-8')

    async def media_info(self, kind: str, tid: int) -> dict:
        data = await asyncio.to_thread(
            self._get, f'https://api.themoviedb.org/3/{kind}/{int(tid)}?api_key={self.key}&language=zh-CN')
        if int(data.get('id') or 0) != int(tid):
            raise MonitorError('TMDB 身份核验失败')
        info = {
            'media_type': kind, 'tmdb_id': int(tid),
            'title': str(data.get('title') or data.get('name') or ''),
            'year': str(data.get('release_date') or data.get('first_air_date') or '')[:4],
            'original_language': str(data.get('original_language') or ''),
            'genres': [row.get('name') for row in data.get('genres') or [] if isinstance(row, dict)],
        }
        if kind == 'tv':
            regular = sorted(
                int(row.get('season_number') or 0)
                for row in data.get('seasons') or []
                if isinstance(row, dict) and int(row.get('season_number') or 0) > 0
            )
            info['regular_season_numbers'] = regular
            info['season_count'] = len(regular)
            info['tmdb_number_of_seasons'] = data.get('number_of_seasons')
        return info

    async def season_episode_count(self, tid: int, season: int) -> int:
        data = await asyncio.to_thread(
            self._get,
            f'https://api.themoviedb.org/3/tv/{int(tid)}/season/{int(season)}?api_key={self.key}&language=zh-CN')
        episodes = data.get('episodes') if isinstance(data.get('episodes'), list) else []
        return len({int(row.get('episode_number') or 0)
                    for row in episodes if isinstance(row, dict) and int(row.get('episode_number') or 0) > 0})

    def resolve(self, item: dict) -> dict:
        async def run():
            if str(item.get('tmdb_id') or '').isdigit() and item.get('media_type') in {'movie', 'tv'}:
                return await self.media_info(item['media_type'], int(item['tmdb_id']))
            from overlay.telegram_tmdb_matcher import TelegramTMDBMatcher
            matcher = TelegramTMDBMatcher(self)
            output = await matcher.match({'resource_name': clean_title(item.get('resource_name') or item.get('title'))})
            return output['media']
        try:
            return asyncio.run(run())
        except ValueError as exc:
            raise Ambiguous(str(exc)) from None
        except MonitorError:
            raise
        except Exception as exc:
            raise MonitorError('TMDB 查询失败：' + type(exc).__name__) from None


def cloud115_cookie() -> str:
    try:
        from app.plugins import get_plugin
        plugin = get_plugin('cloud115')
        if plugin is not None:
            return str((plugin._get_config() or {}).get('cookie') or '')
    except Exception:
        pass
    try:
        from overlay.refiner_engine.config import settings
        return str(settings.cloud115_cookie or '')
    except Exception:
        return ''


def inspect_115(share_url: str, code: str) -> dict:
    share, receive = _parse_115_share(share_url, code)
    client = Sync115(cloud115_cookie())
    rows = client.list_share_files(share, receive, depth=3)
    inventory = _inventory_rows(rows)
    inventory.update(share_code=share, receive_code=receive)
    return inventory


def inspect_quark(share_url: str, code: str) -> dict:
    share, receive = _parse_quark_share(share_url, code)
    cookie = ''
    try:
        from app.plugins import get_plugin
        plugin = get_plugin('quark115')
        if plugin is not None:
            cookie = plugin._cookie() if hasattr(plugin, '_cookie') else ''
    except Exception:
        cookie = ''
    if not cookie:
        raise MonitorError('夸克 Cookie 未配置')
    from app.plugins.quark115.quark import QuarkClient, QuarkError, VIDEO_EXTS as QUARK_VIDEO
    client = QuarkClient(cookie)
    try:
        stoken = client.share_token(share, receive)
        entries = client.share_entries(share, stoken, recursive=True)
    except QuarkError as exc:
        raise DeadLink(str(exc)) from None
    names = {str(row.get('cid')): str(row.get('name') or '') for row in entries if row.get('is_dir')}
    files = []
    for row in entries:
        if row.get('is_dir') or os.path.splitext(str(row.get('name') or ''))[1].lower() not in QUARK_VIDEO:
            continue
        parts = [str(row.get('name') or '')]
        parent = str(row.get('parent_cid') or '0')
        seen = set()
        while parent not in ('', '0') and parent in names and parent not in seen:
            seen.add(parent)
            parts.append(names[parent])
            parent = str(next((r.get('parent_cid') for r in entries if str(r.get('cid')) == parent), '0'))
        files.append({'name': row['name'], 'path': '/'.join(reversed(parts)),
                      'size': int(row.get('size') or 0), 'fid': str(row.get('fid') or '')})
    if not files:
        raise MonitorError('夸克分享内没有视频文件')
    seasons, episodes = set(), set()
    for row in files:
        eps = parse_episodes(row['path'])
        seasons.update(parse_seasons(row['path']))
        for season, episode in eps:
            seasons.add(season)
            episodes.add((season, episode))
    return {'files': files, 'seasons': seasons, 'episodes': episodes,
            'share_code': share, 'receive_code': receive}


class Emby:
    def __init__(self, host: str, key: str):
        self.host = str(host or '').rstrip('/')
        if self.host.endswith('/emby'):
            self.host = self.host[:-5]
        self.key = str(key or '')

    def _get(self, path: str, params=None):
        response = requests.get(self.host + '/emby/' + path.lstrip('/'), params=params or {},
                                headers={'X-Emby-Token': self.key}, timeout=25)
        response.raise_for_status()
        return response.json() if response.content else {}

    def _post(self, path: str, data=None, params=None):
        response = requests.post(self.host + '/emby/' + path.lstrip('/'), json=data or {},
                                 params=params or {}, headers={'X-Emby-Token': self.key}, timeout=25)
        response.raise_for_status()
        return response.json() if response.content else {}

    def item_by_tmdb(self, tmdb: str, kind: str) -> dict | None:
        data = self._get('Items', {'Recursive': 'true', 'IncludeItemTypes': kind,
                                   'AnyProviderIdEquals': f'tmdb.{tmdb}',
                                   'Fields': 'Path,ProviderIds,MediaSources,Width,Height', 'Limit': 1})
        rows = data.get('Items') if isinstance(data.get('Items'), list) else []
        return rows[0] if rows else None

    @staticmethod
    def _folder_texts(item: dict | None) -> list[str]:
        item = item or {}
        texts: list[str] = []
        path = str(item.get('Path') or '')
        if path:
            folder = os.path.dirname(path)
            try:
                for name in sorted(os.listdir(folder)):
                    if os.path.splitext(name)[1].lower() in (VIDEO_EXTS | {'.strm'}):
                        texts.append(name)
            except OSError:
                pass
            if not texts:
                texts.append(os.path.basename(path))
        for source in item.get('MediaSources') or []:
            if not isinstance(source, dict):
                continue
            for candidate in (source.get('Path'), source.get('Name')):
                if candidate and os.path.basename(str(candidate)) not in texts:
                    texts.append(os.path.basename(str(candidate)))
        return [text for text in texts if os.path.splitext(text)[1].lower() in (VIDEO_EXTS | {'.strm'})]

    def movie_version_texts(self, tmdb: str) -> list[str]:
        return self._folder_texts(self.item_by_tmdb(tmdb, 'Movie'))

    def season_episodes(self, series_id: str, season: int) -> list[dict]:
        data = self._get('Items', {'ParentId': series_id, 'Recursive': 'true',
                                   'IncludeItemTypes': 'Episode', 'Fields': 'Path,MediaSources',
                                   'Limit': 5000})
        result = []
        for row in data.get('Items') or []:
            if int(row.get('ParentIndexNumber') or 0) != int(season):
                continue
            result.append(row)
        return result

    def season_version_texts(self, series_id: str, season: int) -> list[str]:
        texts: list[str] = []
        scanned: set[str] = set()
        for row in self.season_episodes(series_id, season):
            folder = os.path.dirname(str(row.get('Path') or ''))
            if folder and folder not in scanned:
                scanned.add(folder)
                for text in self._folder_texts(row):
                    if text not in texts:
                        texts.append(text)
            path = str(row.get('Path') or '')
            if path and os.path.basename(path) not in texts:
                texts.append(os.path.basename(path))
        return texts

    def episodes(self, series_id: str, seasons: set[int] | None = None) -> set[tuple[int, int]]:
        data = self._get('Items', {'ParentId': series_id, 'Recursive': 'true',
                                   'IncludeItemTypes': 'Episode',
                                   'Fields': 'ParentIndexNumber,IndexNumber', 'Limit': 5000})
        result = set()
        for row in data.get('Items') or []:
            season = int(row.get('ParentIndexNumber') or 0)
            episode = int(row.get('IndexNumber') or 0)
            if season > 0 and episode > 0 and (not seasons or season in seasons):
                result.add((season, episode))
        return result

    def libraries(self) -> list[dict]:
        data = self._get('Library/VirtualFolders')
        return data if isinstance(data, list) else []

    def state(self, tmdb: str, kind: str, seasons: set[int] | None = None) -> dict:
        if kind == 'movie':
            item = self.item_by_tmdb(tmdb, 'Movie')
            return {'movie_exists': bool(item), 'item': item}
        item = self.item_by_tmdb(tmdb, 'Series')
        if not item:
            return {'series_exists': False, 'episodes': set(), 'seasons': set(), 'item': None}
        episodes = self.episodes(str(item.get('Id') or ''), seasons)
        return {'series_exists': True, 'episodes': episodes,
                'seasons': {season for season, _ in episodes}, 'item': item}

    def refresh_series(self, series_id: str):
        self._post(f'Items/{series_id}/Refresh', params={
            'Recursive': 'true', 'MetadataRefreshMode': 'Default', 'ImageRefreshMode': 'Default',
            'ReplaceAllMetadata': 'false', 'ReplaceAllImages': 'false'})

    def mark_updated(self, path: str):
        try:
            self._post('Library/Media/Updated', {'Updates': [{'Path': path, 'UpdateType': 'Created'}],
                                                 'FolderPath': path})
        except Exception:
            pass


def load_gaps() -> dict:
    try:
        conn = sqlite3.connect(GAP_DB, timeout=15)
        row = conn.execute('select result_json from gap_scan_cache order by id desc limit 1').fetchone()
        conn.close()
    except sqlite3.Error:
        return {}
    if not row:
        return {}
    try:
        data = json.loads(row[0])
    except (TypeError, ValueError):
        return {}
    result = {}
    for series in data if isinstance(data, list) else []:
        tmdb = str(series.get('tmdb_id') or '')
        if tmdb.isdigit():
            result[tmdb] = series
    return result


def load_requests() -> list[dict]:
    try:
        conn = sqlite3.connect(SYSTEM_DB, timeout=15)
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "select tmdb_id,media_type,title,year,season,episodes,status from media_requests "
            f"where status in ({','.join(str(x) for x in OPEN_REQUEST_STATUS)})"
        ).fetchall()
        conn.close()
    except sqlite3.Error:
        return []
    return [dict(row) for row in rows]


def _pick_tv_library(libraries: list[dict], media: dict) -> str:
    names = [str(row.get('Name') or '') for row in libraries]
    lang = str(media.get('original_language') or '').lower()
    genres = ' '.join(media.get('genres') or [])
    preferred = []
    if '动画' in genres or 'Animation' in genres:
        preferred = ['日本番剧', '国产动漫', '欧美动漫', '儿童动画']
    elif lang in {'zh', 'cn'}:
        preferred = ['国产剧集', '港台剧集']
    elif lang in {'ja', 'ko'}:
        preferred = ['日韩剧集']
    elif lang in {'cn', 'hk', 'tw'}:
        preferred = ['港台剧集']
    preferred += ['国产剧集', '欧美剧集', '日韩剧集', '港台剧集', '南亚剧集']
    for wanted in preferred:
        for name in names:
            if name == wanted:
                return name
    for name in names:
        if '剧' in name:
            return name
    return names[0] if names else ''


def _pick_movie_library(libraries: list[dict], media: dict) -> tuple[str, str]:
    names = [str(row.get('Name') or '') for row in libraries]
    lang = str(media.get('original_language') or '').lower()
    genres = ' '.join(media.get('genres') or [])
    if '动画' in genres or 'Animation' in genres:
        wanted = '动画电影'
    elif lang in {'zh', 'cn'}:
        wanted = '国产电影'
    else:
        wanted = '外语电影'
    for name in names:
        if name == wanted:
            return name, wanted
    for name in names:
        if '电影' in name:
            return name, name
    return '', wanted


class Monitor:
    def __init__(self, store, *, settings_getter, logger):
        self.store = store
        self.settings_getter = settings_getter
        self.logger = logger
        self.stop = threading.Event()
        self._lock = threading.Lock()
        self._last_scan = 0.0
        self._last_error = ''
        self._log_times = {}
        self._scanning = False
        self._tmdb = None
        self._tmdb_key = ''
        self._defer = {}

    # -- logging -------------------------------------------------------
    def log(self, message: str, level: str = 'info', key: str = '', every: float = 60):
        now = time.time()
        if key and now - self._log_times.get(key, 0) < every:
            return
        if key:
            self._log_times[key] = now
        try:
            self.logger(message, level=level, notify=False)
        except Exception:
            pass

    # -- public --------------------------------------------------------
    def status(self) -> dict:
        return {'scanning': self._scanning, 'last_scan': self._last_scan,
                'last_error': self._last_error, 'summary': self.store.summary(),
                'channels': self.store.channels()}

    def scan_once(self, *, dry_run: bool = True, limit: int = 20) -> dict:
        cfg = self.settings_getter()
        result = {'started_at': time.time(), 'dry_run': bool(dry_run), 'channels': []}
        for url in cfg['channels']:
            name = url.rsplit('/', 1)[-1].lower()
            current = self.store.channel(name) or {}
            if (int(current.get('failures') or 0) > 0
                    and float(current.get('next_scan_at') or 0) > time.time()):
                result['channels'].append({'channel': name, 'ok': False, 'backoff': True,
                                           'error': current.get('last_error') or '失败退避中'})
                self.log(f'{name} 处于失败退避期，本轮跳过', 'warning', key='backoff:' + name, every=300)
                continue
            try:
                row = self._scan_channel(name, url, cfg, dry_run=dry_run, limit=limit)
            except Exception as exc:
                failures = int(current.get('failures') or 0) + 1
                delay = min(3600, max(60, int(cfg['interval_seconds']) * (2 ** min(failures, 5))))
                self.store.channel_result(name, status='error',
                                          error=type(exc).__name__ + ': ' + str(exc)[:200],
                                          failures=failures, next_scan_at=time.time() + delay)
                row = {'channel': name, 'ok': False, 'error': type(exc).__name__ + ': ' + str(exc)[:200]}
                self.log(f'{name} 巡检失败：{row["error"]}', 'warning', key='scan:' + name)
            result['channels'].append(row)
        result['finished_at'] = time.time()
        self._last_scan = result['finished_at']
        self._last_error = '' if all(row.get('ok') for row in result['channels']) else '部分频道失败'
        self.store.set_meta('last_scan', result)
        return result

    # -- polling -------------------------------------------------------
    def _scan_channel(self, name: str, url: str, cfg: dict, *, dry_run: bool, limit: int) -> dict:
        from overlay.telegram_forward_source import read_channel
        self.store.ensure_channel(name, url)
        channel = self.store.channel(name) or {}
        first = int(channel.get('last_message_id') or 0) == 0
        floor = max(int(channel.get('last_message_id') or 0),
                    int(channel.get('last_seen_message_id') or 0))
        initializing = first and not dry_run
        data = asyncio.run(read_channel(name, max(1, min(100, int(limit or 20))), proxy=cfg['proxy'],
                                        min_id=0 if initializing else floor,
                                        enrich=not initializing))
        items = [item for item in data.get('items') or [] if int(_message_id(item)) > 0]
        pending = {int(row.get('id') or 0): row for row in data.get('deferred') or []
                   if int(row.get('id') or 0) > 0}
        max_id = int(data.get('last_id') or 0) or max((_message_id(item) for item in items),
                                                      default=0) or floor
        scanned = len(items)
        parsed = matched = 0
        if initializing:
            for item in items:
                fp = _fingerprint(item)
                if not self.store.seen(name, _message_id(item), fp):
                    self.store.add_message(name, _message_id(item), fp, item,
                                           status='observed', reason_code='first_run',
                                           reason='首次巡检仅建立游标', title=item.get('title') or '')
            self.store.channel_result(name, last_message_id=max_id, last_seen_message_id=max_id,
                                      status='ok', scanned=scanned,
                                      next_scan_at=time.time() + cfg['interval_seconds'])
            return {'channel': name, 'ok': True, 'scanned': scanned, 'parsed': 0, 'matched': 0,
                    'initialized': True, 'cursor': max_id}

        candidates = items if floor <= 0 else [item for item in items if _message_id(item) > floor]
        deferred = []

        def defer(mid: int, row: dict) -> None:
            rounds = self._defer.get((name, mid), 0) + 1
            self._defer[(name, mid)] = rounds
            detail = '; '.join(str(x) for x in row.get('errors') or [])[:240] or '未知网络错误'
            if dry_run:
                self.log(f'{name}/{mid} 二级页读取失败（dry-run）：{detail}', 'warning',
                         key='telegraph:' + name, every=300)
                return
            if rounds <= 2:
                deferred.append(mid)
                self.log(f'{name}/{mid} 二级页读取失败，本条延后重试（第 {rounds} 次）：{detail}',
                         'warning', key='telegraph:' + name, every=300)
                return
            title = next((x.strip() for x in str(row.get('text') or '').splitlines() if x.strip()),
                         f'{name} 消息 {mid}')[:240]
            self.store.add_message(name, mid, 'telegraph-failed:' + str(mid),
                                   {'channel': name, 'id': mid, 'link': f'https://t.me/{name}/{mid}',
                                    'telegraph_errors': row.get('errors') or []},
                                   status='skip', reason_code='telegraph_failed',
                                   reason='二级页读取失败，已放弃：' + detail, title=title)
            self.log(f'{name}/{mid} 二级页读取失败，放弃该条：{detail}', 'warning',
                     key='telegraph:' + name, every=300)

        deferred_now = set()
        for item in candidates:
            if self.stop.is_set():
                break
            mid = _message_id(item)
            fp = _fingerprint(item)
            if mid in pending or mid in deferred_now:
                if mid in pending:
                    deferred_now.add(mid)
                    defer(mid, pending.pop(mid))
                continue
            if not dry_run and self.store.seen(name, mid, fp):
                continue
            self._defer.pop((name, mid), None)
            try:
                outcome = self._evaluate(item, cfg, dry_run=dry_run)
                parsed += 1
            except Exception as exc:
                outcome = {'status': 'skip', 'reason_code': 'parse_failed',
                           'reason': type(exc).__name__ + ': ' + str(exc)[:200]}
                self.log(f'{name}/{mid} 解析失败：{type(exc).__name__}', 'warning', key='parse-fail')
            if outcome.get('match'):
                matched += 1
            outcome_payload = outcome.get('payload') or {}
            self.store.add_message(
                name, mid, fp, item,
                status=outcome.get('status') or ('dry_run' if dry_run else 'skip'),
                reason_code=outcome.get('reason_code') or '',
                reason=outcome.get('reason') or '',
                title=clean_title(item.get('title')),
                year=str((outcome_payload.get('media') or {}).get('year') or ''),
                media_type=str((outcome_payload.get('media') or {}).get('media_type') or ''),
                tmdb_id=str((outcome_payload.get('media') or {}).get('tmdb_id') or ''),
                share_url=item.get('share_url') or '', code=item.get('access_code') or '',
                link_type=outcome_payload.get('link_type') or '',
                match_kind=outcome.get('match_kind') or '',
                target_label=outcome.get('target_label') or '',
                seasons=outcome.get('seasons') or [], episodes=outcome.get('episodes') or [])
            if not dry_run and outcome.get('status') == 'matched':
                self.store.update_message(name, mid, fp, status='matched')
        for mid, row in pending.items():
            defer(mid, row)
        if deferred:
            max_id = max(floor, min(max_id, min(deferred) - 1))
        if not dry_run:
            self.store.channel_result(name, last_message_id=max_id, last_seen_message_id=max_id,
                                      status='ok', scanned=scanned,
                                      parsed=parsed, matched=matched,
                                      next_scan_at=time.time() + cfg['interval_seconds'])
        else:
            self.store.channel_result(name, last_seen_message_id=max_id, status='dry-run',
                                      scanned=scanned, parsed=parsed,
                                      matched=matched, next_scan_at=time.time() + cfg['interval_seconds'])
        return {'channel': name, 'ok': True, 'scanned': scanned, 'parsed': parsed,
                'matched': matched, 'cursor': max_id}

    # -- one message ---------------------------------------------------
    def _evaluate(self, item: dict, cfg: dict, *, dry_run: bool) -> dict:
        if item.get('identity_status') == 'ambiguous':
            return {'status': 'skip', 'reason_code': 'parse_failed',
                    'reason': item.get('review_reason') or '消息存在多个影视身份'}
        share_url = str(item.get('share_url') or '')
        code = str(item.get('access_code') or '')
        if 'quark.cn' in share_url:
            link_type = 'quark'
            if not cfg['enable_quark']:
                return {'status': 'skip', 'reason_code': 'parse_failed',
                        'reason': '夸克来源已在配置中关闭'}
        elif '115' in share_url:
            link_type = '115'
            if not cfg['enable_115']:
                return {'status': 'skip', 'reason_code': 'parse_failed',
                        'reason': '115 来源已在配置中关闭'}
        else:
            return {'status': 'skip', 'reason_code': 'parse_failed',
                    'reason': '不支持的分享链接'}
        media = self._resolve_media(item, cfg)
        inventory = inspect_quark(share_url, code) if link_type == 'quark' else inspect_115(share_url, code)
        seasons = {int(x) for x in inventory.get('seasons') or set()}
        episodes = {(int(s), int(e)) for s, e in inventory.get('episodes') or set()}
        inference = {'attempted': False, 'applied': False, 'reason': '', 'season_count': None,
                     'episodes': []}
        if media['media_type'] == 'tv' and not {s for s in seasons if s > 0}:
            inference = infer_single_season(item.get('title') or item.get('resource_name'),
                                            media, inventory.get('files') or [])
            if inference.get('applied'):
                seasons = {1}
                episodes = {(1, int(e)) for e in inference.get('episodes') or []}
        emby_client = self._emby(cfg)
        emby = emby_client.state(str(media['tmdb_id']), media['media_type'], seasons or None)
        wash = None
        if cfg.get('enable_wash', True):
            wash = self._wash_verdict(media, emby, inventory, emby_client, episodes, seasons)
        if wash and wash.get('decision') in {'wash', 'dual'}:
            wash_verdict = {
                'decision': 'match', 'match_kind': wash['kind'],
                'target_label': media.get('title') or clean_title(item.get('title')),
                'tmdb_id': media['tmdb_id'], 'media_type': media['media_type'],
                'seasons': wash.get('seasons') or [], 'episodes': wash.get('episodes') or [],
                'series_id': wash.get('series_id') or '',
                'wash': wash,
            }
            payload_wash = {
                'media': media, 'inventory': {'files': len(inventory.get('files') or []),
                                              'seasons': sorted(seasons),
                                              'episodes': sorted(episodes)},
                'link_type': link_type, 'share_code': inventory.get('share_code') or '',
                'receive_code': inventory.get('receive_code') or '',
                'season_inference': {**{k: v for k, v in inference.items() if k != 'episodes'},
                                     'episodes': len(inference.get('episodes') or [])},
                'wash': wash,
            }
            return {'status': 'matched', 'match_kind': wash['kind'],
                    'target_label': wash_verdict['target_label'],
                    'seasons': wash_verdict['seasons'], 'episodes': wash_verdict['episodes'],
                    'reason_code': 'matched' if not dry_run else 'dry_run_match',
                    'reason': wash['reason'], 'match': True,
                    'payload': payload_wash, 'verdict': wash_verdict}
        if wash and wash.get('decision') == 'skip' and wash.get('authoritative'):
            return {'status': 'skip', 'reason_code': 'wash_rejected', 'reason': wash['reason'],
                    'payload': {'media': media, 'link_type': link_type,
                                'wash': {k: v for k, v in wash.items() if k != 'replace_texts'}}}
        verdict = decide({
            'tmdb_id': media['tmdb_id'], 'media_type': media['media_type'],
            'title': media.get('title') or item.get('title'),
            'share_seasons': seasons, 'share_episodes': episodes,
            'share_files': len(inventory.get('files') or []),
        }, load_gaps(), load_requests(), emby, auto_new=cfg['auto_new'])
        if (verdict.get('decision') == 'match' and verdict.get('match_kind') == 'new'
                and media['media_type'] == 'tv' and not verdict.get('series_id')):
            allowed, reason_code = new_tv_whole_season_gate(
                seasons, episodes, len(inventory.get('files') or []))
            if not allowed:
                verdict = {'decision': 'skip', 'reason_code': reason_code,
                           'reason': NEW_TV_WHOLE_SEASON_REASON}
        payload = {'media': media, 'inventory': {'files': len(inventory.get('files') or []),
                                                'seasons': sorted(seasons),
                                                'episodes': sorted(episodes)},
                   'link_type': link_type, 'share_code': inventory.get('share_code') or '',
                   'receive_code': inventory.get('receive_code') or '',
                   'season_inference': {**{k: v for k, v in inference.items() if k != 'episodes'},
                                        'episodes': len(inference.get('episodes') or [])}}
        if verdict['decision'] == 'skip':
            reason = verdict['reason']
            if (verdict['reason_code'] == 'parse_failed' and inference.get('attempted')
                    and not inference.get('applied')):
                reason = '单季剧推定 S01 失败：' + (inference.get('reason') or '未提取到集号')
            return {'status': 'skip',
                    'reason_code': verdict['reason_code'], 'reason': reason,
                    'payload': payload}
        result = {'status': 'matched', 'match_kind': verdict['match_kind'],
                  'target_label': verdict.get('target_label') or '',
                  'seasons': verdict.get('seasons') or [],
                  'episodes': verdict.get('episodes') or [],
                  'reason_code': 'matched' if not dry_run else 'dry_run_match',
                  'reason': f"命中{ {'gap':'缺失管理','request':'求片工单','new':'库内无资源'}.get(verdict['match_kind'], verdict['match_kind']) }"
                            + ('（TMDB 单季推定 S01）' if inference.get('applied') else ''),
                  'match': True, 'payload': payload, 'verdict': verdict}
        if dry_run:
            return result
        try:
            job_ref = self._dispatch(item, verdict, payload, cfg)
        except Exception as exc:
            return {'status': 'failed', 'reason_code': 'transfer_failed',
                    'reason': type(exc).__name__ + ': ' + str(exc)[:240], 'payload': payload,
                    'match': True, 'match_kind': verdict['match_kind'],
                    'target_label': verdict.get('target_label') or '',
                    'seasons': verdict.get('seasons') or [], 'episodes': verdict.get('episodes') or []}
        result['status'] = 'queued'
        result['job_ref'] = job_ref
        self.store.update_message(item.get('channel') or '', _message_id(item), _fingerprint(item),
                                  job_ref=job_ref, status='queued')
        return result

    def _resolve_media(self, item: dict, cfg: dict) -> dict:
        key = cfg['tmdb_key']
        if not self._tmdb or key != self._tmdb_key:
            self._tmdb = TmdbAdapter(key, cfg['proxy'])
            self._tmdb_key = key
        return self._tmdb.resolve(item)

    def _wash_verdict(self, media: dict, emby: dict, inventory: dict, emby_client: Emby,
                      episodes: set, seasons: set) -> dict | None:
        """Evaluate movie dual/wash and whole-season wash before the normal decision."""
        files = [row for row in inventory.get('files') or [] if isinstance(row, dict)]
        tmdb = str(media.get('tmdb_id') or '')
        if media.get('media_type') == 'movie':
            if not emby.get('movie_exists'):
                return None
            existing = emby_client.movie_version_texts(tmdb)
            return movie_quality_decision([row.get('name') for row in files], existing)
        if media.get('media_type') != 'tv' or not emby.get('series_exists'):
            return None
        target_seasons = sorted(int(s) for s in seasons if int(s) > 0)
        if len(target_seasons) != 1:
            return None
        season = target_seasons[0]
        if season not in {int(s) for s in emby.get('seasons') or set()}:
            return None
        episode_count = 0
        try:
            episode_count = int(asyncio.run(
                self._tmdb.season_episode_count(int(tmdb), season)) if self._tmdb else 0)
        except Exception as exc:
            self.log('TMDB 季集数读取失败：' + type(exc).__name__, 'warning', key='tmdb-season')
        complete = season_complete(episodes, season, episode_count)
        if not complete:
            return {'decision': 'skip', 'kind': '', 'authoritative': False,
                    'reason': f'TMDb 该季共 {episode_count or "未知"} 集，分享未覆盖整季，不触发剧集洗版'}
        incoming_texts = []
        for row in files:
            row_eps = parse_episodes(row.get('path') or '')
            if not row_eps or any(int(s) == season for s, _ in row_eps):
                incoming_texts.append(row.get('name') or row.get('path') or '')
        series_id = str((emby.get('item') or {}).get('Id') or '')
        existing_texts = emby_client.season_version_texts(series_id, season) if series_id else []
        result = season_quality_decision(incoming_texts, existing_texts, complete, episode_count)
        result['seasons'] = [season]
        result['episodes'] = sorted((season, int(e)) for s, e in episodes if int(s) == season)
        result['series_id'] = series_id
        result['episode_count'] = episode_count
        return result

    def _emby(self, cfg: dict) -> Emby:
        from overlay.refiner_engine.config import settings
        return Emby(str(settings.emby_host or ''), str(settings.emby_api_key or ''))

    # -- dispatch ------------------------------------------------------
    def _dispatch(self, item: dict, verdict: dict, payload: dict, cfg: dict) -> str:
        media = payload['media']
        if verdict.get('match_kind') in {'wash', 'dual'} and media['media_type'] == 'tv':
            if payload['link_type'] != '115':
                raise MonitorError('剧集整季洗版仅支持 115 分享')
            return self._dispatch_115_tv_wash(item, verdict, payload, cfg)
        if payload['link_type'] == 'quark':
            return self._dispatch_quark(item, verdict, payload, cfg)
        if media['media_type'] == 'movie':
            return self._dispatch_movie(item, verdict, payload, cfg)
        return self._dispatch_115_tv(item, verdict, payload, cfg)

    def _dispatch_115_tv_wash(self, item: dict, verdict: dict, payload: dict, cfg: dict) -> str:
        media = payload['media']
        wash = verdict.get('wash') or {}
        season = int((verdict.get('seasons') or [0])[0] or 0)
        if season <= 0:
            raise MonitorError('整季洗版缺少季号')
        job_id = self.store.enqueue_movie({
            'tmdb_id': str(media['tmdb_id']), 'media_type': 'tv',
            'title': media.get('title') or item.get('title') or '',
            'year': media.get('year') or '',
            'original_language': media.get('original_language') or '',
            'genres': media.get('genres') or [],
            'share_code': payload['share_code'], 'receive_code': payload['receive_code'],
            'mode': 'tv_wash', 'season': season,
            'episode_count': int(wash.get('episode_count') or 0),
            'wash_reason': wash.get('reason') or '',
            'replace_json': wash.get('replace_texts') or [],
        })
        return f"movie:{job_id}"

    def _dispatch_115_tv(self, item: dict, verdict: dict, payload: dict, cfg: dict) -> str:
        import overlay.gaps_quick_import as gq
        media = payload['media']
        seasons = sorted({int(x) for x in verdict.get('seasons') or []})
        if not seasons:
            seasons = sorted({s for s, _ in verdict.get('episodes') or []})
        episodes = sorted({int(e) for s, e in verdict.get('episodes') or [] if int(s) == seasons[0]}) if len(seasons) == 1 else []
        scope = 'episode' if len(episodes) == 1 and len(verdict.get('episodes') or []) == 1 else 'season'
        emby = self._emby(cfg)
        state = emby.state(str(media['tmdb_id']), 'tv', set(seasons))
        library = ''
        if not state.get('series_exists'):
            library = _pick_tv_library(emby.libraries(), media)
        sub = {
            'media_type': 'tv', 'tmdb_id': int(media['tmdb_id']),
            'series_id': str((state.get('item') or {}).get('Id') or ''),
            'title': media.get('title') or item.get('title') or '',
            'year': media.get('year') or '', 'library_name': library,
            'season': seasons[0] if seasons else 0, 'seasons': seasons,
            'quick_scope': scope, 'episodes': episodes if scope == 'episode' else [],
            'share_code': payload['share_code'], 'receive_code': payload['receive_code'],
            'share_url': f"https://115.com/s/{payload['share_code']}", 'scope': scope,
        }
        store = gq.Store()
        store.initialize()
        result = store.enqueue(sub)
        if not result.get('created') and result.get('status') in {'failed', 'uncertain'}:
            raise MonitorError('115 任务已存在且此前失败，需人工核验；不会重复转存')
        return f"gaps-quick:{result['job_id']}"

    def _dispatch_movie(self, item: dict, verdict: dict, payload: dict, cfg: dict) -> str:
        wash = verdict.get('wash') or {}
        mode = verdict.get('match_kind') if verdict.get('match_kind') in {'wash', 'dual'} else 'new'
        movie_id = self.store.enqueue_movie({
            'tmdb_id': str(payload['media']['tmdb_id']),
            'media_type': 'movie',
            'title': payload['media'].get('title') or item.get('title') or '',
            'year': payload['media'].get('year') or '',
            'original_language': payload['media'].get('original_language') or '',
            'genres': payload['media'].get('genres') or [],
            'share_code': payload['share_code'], 'receive_code': payload['receive_code'],
            'mode': mode, 'wash_reason': wash.get('reason') or '',
            'replace_json': wash.get('replace_texts') or [],
        })
        return f"movie:{movie_id}"

    def _dispatch_quark(self, item: dict, verdict: dict, payload: dict, cfg: dict) -> str:
        from app.plugins import get_plugin
        from app.plugins.quark115 import ingest
        from app.plugins.quark115.quark import QuarkClient
        media = payload['media']
        if media['media_type'] != 'tv':
            raise MonitorError('夸克来源暂只支持已有剧集，电影请使用 115 分享')
        emby = self._emby(cfg)
        state = emby.state(str(media['tmdb_id']), 'tv', set(verdict.get('seasons') or []))
        series = state.get('item') or {}
        if not state.get('series_exists') or not series.get('Id'):
            raise MonitorError('夸克兜底要求目标剧集已在 Emby 媒体库')
        plugin = get_plugin('quark115')
        if plugin is None or not plugin.enabled:
            raise MonitorError('quark115 插件未启用')
        client = QuarkClient(plugin._cookie())
        share = payload['share_code']
        receive = payload['receive_code']
        stoken = client.share_token(share, receive)
        files = plugin._collect_share_files(client, share, stoken)
        wanted = {(int(s), int(e)) for s, e in verdict.get('episodes') or set()}
        wanted_seasons = {int(x) for x in verdict.get('seasons') or set()}
        selected = []
        for row in files:
            season, episode = int(row.get('season') or 0), int(row.get('episode') or 0)
            if season <= 0 or episode <= 0:
                continue
            if wanted and (season, episode) in wanted:
                selected.append(row)
            elif not wanted and season in wanted_seasons:
                selected.append(row)
        if not selected:
            raise MonitorError('夸克分享内未找到与目标季集对应的视频')
        series_name = str(series.get('Name') or media.get('title') or '')
        items = [{
            'fid': row['fid'], 'fid_token': row.get('fid_token') or '', 'name': row['name'],
            'size': int(row.get('size') or 0), 'season': int(row['season']),
            'episode': int(row['episode']),
            'dst': ingest.build_dst(series_name, int(row['season']), int(row['episode']), row['name']),
        } for row in selected]
        job_id = plugin.store.create(series_id=str(series['Id']), series_name=series_name,
                                     share_url=f'https://pan.quark.cn/s/{share}',
                                     passcode=receive, items=items)
        return f'quark115:{job_id}'

    # -- job sync ------------------------------------------------------
    def sync_jobs(self):
        for record in self.store.records(limit=300):
            ref = str(record.get('job_ref') or '')
            if not ref or record.get('status') not in {'queued', 'failed'}:
                continue
            try:
                status, reason, code = self._job_status(ref)
            except Exception:
                continue
            if not status:
                continue
            if status != record.get('status') or reason != record.get('reason'):
                self.store.update_message(record['channel'], record['message_id'], record['fingerprint'],
                                          status=status, reason=reason, reason_code=code)
                if status == 'done':
                    self.log(f"入库完成：{record.get('target_label') or record.get('title')}")

    def _job_status(self, ref: str) -> tuple[str, str, str]:
        kind, _, ident = ref.partition(':')
        if kind == 'gaps-quick':
            import overlay.gaps_quick_import as gq
            job = gq.Store().get(int(ident))
            if not job:
                return '', '', ''
            status = str(job.get('status') or '')
            if status in {'queued', 'processing'}:
                return 'queued', '115 转存排队/处理中', ''
            if status == 'waiting_library':
                return 'done', '115 已转存并完成 Emby 入库核验', ''
            if status == 'uncertain':
                return 'failed', '115 转存结果未确认，需人工核验；不会重复转存', 'transfer_uncertain'
            if status == 'failed':
                return 'failed', '115 转存失败或季集核验未通过', 'transfer_failed'
            return '', '', ''
        if kind == 'quark115':
            from app.plugins import get_plugin
            plugin = get_plugin('quark115')
            job = plugin.store.get(ident) if plugin else None
            if not job:
                return '', '', ''
            status = str(job.get('status') or '')
            if status in {'queued', 'running'}:
                return 'queued', '夸克跨盘任务排队/处理中', ''
            if status in {'done', 'partial'}:
                return 'done', '夸克跨盘任务结束', ''
            if status == 'failed':
                return 'failed', str(job.get('error') or '夸克跨盘失败')[:200], 'transfer_failed'
            return '', '', ''
        if kind == 'movie':
            job = self.store.movie_job(int(ident))
            if not job:
                return '', '', ''
            status = str(job.get('status') or '')
            if status in {'queued', 'running'}:
                return 'queued', '电影 115 直转处理中', ''
            if status == 'done':
                return 'done', str(job.get('message') or '电影已入库')[:200], ''
            if status == 'failed':
                return 'failed', str(job.get('message') or '电影转存失败')[:200], 'transfer_failed'
        return '', '', ''

    # -- movie worker --------------------------------------------------
    def process_movie_jobs(self, cfg: dict):
        job = self.store.next_movie_job()
        if not job:
            return
        self.store.update_movie_job(job['id'], status='running', message='开始 115 直转')
        try:
            message = self._run_movie_job(job, cfg)
            self.store.update_movie_job(job['id'], status='done', message=message[:300])
            self.log(f"电影入库完成：{job['title']} ({job['year']})")
        except Exception as exc:
            self.store.update_movie_job(job['id'], status='failed',
                                        message=(type(exc).__name__ + ': ' + str(exc))[:300])
            self.log(f"电影入库失败：{job['title']}：{type(exc).__name__}", 'warning')

    def _run_movie_job(self, job: dict, cfg: dict) -> str:
        mode = str(job.get('mode') or 'new')
        if mode == 'tv_wash':
            return self._run_tv_season_wash(job, cfg)
        if mode in {'wash', 'dual'}:
            return self._run_movie_wash_job(job, cfg, mode)
        tmdb = str(job['tmdb_id'])
        emby = self._emby(cfg)
        if emby.state(tmdb, 'movie').get('movie_exists'):
            return 'Emby 已有该电影，未重复入库'
        client = Sync115(cloud115_cookie())
        staging_parent = client.resolve_path(['115转存', '电影'])
        staging = client.create_folder('TGM-' + str(job['id']) + '-' + str(int(time.time()))[-6:], staging_parent)
        snap = client.list_share_files(job['share_code'], job['receive_code'], depth=3)
        inventory = _inventory_rows(snap)
        top = [row for row in snap if _folder(row) and str(row.get('__share_parent_cid') or '0') == '0']
        file_ids = [str(row.get('fid') or row.get('cid') or '') for row in (top or snap) if str(row.get('fid') or row.get('cid') or '')]
        response = client.transfer(job['share_code'], job['receive_code'], file_ids, staging)
        if not response.get('state'):
            raise MonitorError(str(response.get('error') or '115 转存失败'))
        videos = self._wait_staging_videos(client, staging, inventory)
        if len(videos) != 1:
            raise MonitorError('分享内视频数量不唯一，需人工确认')
        video = videos[0]
        libraries = emby.libraries()
        library_name, category = _pick_movie_library(libraries, {
            'original_language': job.get('original_language') or '',
            'genres': json.loads(job.get('genres') or '[]'),
        })
        if not library_name:
            raise MonitorError('未找到电影媒体库')
        target_parent = client.resolve_path(['115', '115影视', '电影', category])
        folder_name = f"{job['title']} ({job['year']}) {{tmdbid={tmdb}}}".strip()
        target = client.ensure_folder(folder_name, target_parent)
        moved = client.move(video['fid'], target)
        if moved.get('state') is False:
            raise MonitorError(str(moved.get('error') or '115 移动失败'))
        row = client.wait_file(target, video['name'], video['size'], timeout=300)
        local_dir = f'/media/115/115影视/电影/{category}/{folder_name}'
        self._write_movie_library(row, video, local_dir, folder_name, category, target)
        emby.mark_updated(local_dir)
        try:
            for lib in libraries:
                if str(lib.get('Name') or '') == library_name:
                    emby._post(f"Library/Refresh/{lib.get('ItemId') or lib.get('Id') or ''}")
                    break
        except Exception:
            pass
        return f"已转存到 {category}/{folder_name}"

    def _run_movie_wash_job(self, job: dict, cfg: dict, mode: str) -> str:
        tmdb = str(job['tmdb_id'])
        emby = self._emby(cfg)
        item = emby.item_by_tmdb(tmdb, 'Movie')
        path = str((item or {}).get('Path') or '')
        if not item or not path:
            raise MonitorError('未在 Emby 找到目标电影目录')
        local_dir = os.path.dirname(path)
        if not os.path.isdir(local_dir):
            raise MonitorError('电影目录不可访问：' + local_dir)
        folder_name = os.path.basename(local_dir)
        category = os.path.basename(os.path.dirname(local_dir))
        rel_parts = self._rel_115_parts(local_dir)
        client = Sync115(cloud115_cookie())
        target = client.resolve_path(rel_parts)
        staging_parent = client.resolve_path(['115转存', '电影'])
        staging = client.create_folder('TGW-' + str(job['id']) + '-' + str(int(time.time()))[-6:], staging_parent)
        snap = client.list_share_files(job['share_code'], job['receive_code'], depth=3)
        inventory = _inventory_rows(snap)
        top = [row for row in snap if _folder(row) and str(row.get('__share_parent_cid') or '0') == '0']
        file_ids = [str(row.get('fid') or row.get('cid') or '') for row in (top or snap)
                    if str(row.get('fid') or row.get('cid') or '')]
        response = client.transfer(job['share_code'], job['receive_code'], file_ids, staging)
        if not response.get('state'):
            raise MonitorError(str(response.get('error') or '115 转存失败'))
        videos = self._wait_staging_videos(client, staging, inventory)
        if len(videos) != 1:
            raise MonitorError('分享内视频数量不唯一，需人工确认')
        video = videos[0]
        replace_texts = self._replace_texts(job)
        moved = client.move(video['fid'], target)
        if moved.get('state') is False:
            raise MonitorError(str(moved.get('error') or '115 移动失败'))
        row = client.wait_file(target, video['name'], video['size'], timeout=300)
        if mode == 'wash' and replace_texts:
            backup = client.resolve_path(['冗余数据', 'tg_wash_backup', folder_name,
                                          time.strftime('%Y%m%d-%H%M%S')])
            for old in client.list_folder(target):
                if _folder(old) or str(old.get('n') or '') not in replace_texts:
                    continue
                moved_old = client.move(str(old.get('fid') or ''), backup)
                if moved_old.get('state') is False:
                    raise MonitorError('旧版本移入安全回收目录失败：' + str(moved_old.get('error') or ''))
        for name in replace_texts:
            self._remove_local_strm(local_dir, name, category, folder_name)
        self._write_movie_library(row, video, local_dir, folder_name, category, target)
        emby.mark_updated(local_dir)
        try:
            for lib in emby.libraries():
                if str(lib.get('Name') or '') in {category, '外语电影', '国产电影', '动画电影', '华语电影', '日韩电影'}:
                    emby._post(f"Library/Refresh/{lib.get('ItemId') or lib.get('Id') or ''}")
                    break
        except Exception:
            pass
        action = '双版本补槽' if mode == 'dual' else '洗版'
        return f'{action}完成：{category}/{folder_name} ← {video["name"]}'

    def _run_tv_season_wash(self, job: dict, cfg: dict) -> str:
        tmdb = str(job['tmdb_id'])
        season = int(job.get('season') or 0)
        expected = int(job.get('episode_count') or 0)
        emby = self._emby(cfg)
        state = emby.state(tmdb, 'tv', {season})
        series = state.get('item') or {}
        series_id = str(series.get('Id') or '')
        episodes = emby.season_episodes(series_id, season)
        if not series_id or not episodes:
            raise MonitorError('未在 Emby 找到目标剧集季')
        season_dir = os.path.dirname(str(episodes[0].get('Path') or ''))
        series_dir = os.path.dirname(season_dir)
        if not os.path.isdir(season_dir):
            raise MonitorError('季目录不可访问：' + season_dir)
        folder_name = os.path.basename(series_dir)
        rel_parts = self._rel_115_parts(series_dir)
        client = Sync115(cloud115_cookie())
        series_cid = client.resolve_path(rel_parts)
        staging_parent = client.resolve_path(['115转存', '剧集'])
        staging = client.create_folder('TGW-' + str(job['id']) + '-' + str(int(time.time()))[-6:], staging_parent)
        snap = client.list_share_files(job['share_code'], job['receive_code'], depth=3)
        top = [row for row in snap if _folder(row) and str(row.get('__share_parent_cid') or '0') == '0']
        file_ids = [str(row.get('fid') or row.get('cid') or '') for row in (top or snap)
                    if str(row.get('fid') or row.get('cid') or '')]
        response = client.transfer(job['share_code'], job['receive_code'], file_ids, staging)
        if not response.get('state'):
            raise MonitorError(str(response.get('error') or '115 转存失败'))
        new_cid = ''
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            rows = client.list_folder(staging)
            folders = [row for row in rows if _folder(row)]
            if len(rows) == 1 and folders:
                new_cid = str(folders[0].get('cid') or '')
                break
            if rows and not folders:
                new_cid = staging
                break
            time.sleep(5)
        if not new_cid:
            raise MonitorError('整季包落地超时')
        videos = [row for row in client.list_folder(new_cid) if not _folder(row)]
        if expected and len(videos) != expected:
            raise MonitorError(f'整季包文件数 {len(videos)} 与 TMDB {expected} 集不一致')
        old_name = f'Season {season}'
        old_cid = ''
        for row in client.list_folder(series_cid):
            if _folder(row) and str(row.get('n') or '') in {old_name, f'Season {season:02d}', f'S{season:02d}'}:
                old_cid = str(row.get('cid') or '')
                break
        if not old_cid:
            raise MonitorError('未在 115 找到旧季目录')
        backup = client.resolve_path(['冗余数据', 'tg_wash_backup', folder_name,
                                      f'{old_name}-' + time.strftime('%Y%m%d-%H%M%S')])
        moved = client.move(old_cid, backup)
        if moved.get('state') is False:
            raise MonitorError('旧季目录移入安全回收目录失败')
        moved = client.move(new_cid, series_cid)
        if moved.get('state') is False:
            raise MonitorError('新季目录就位失败')
        live_cid, live_name = '', ''
        for row in client.list_folder(series_cid):
            name = str(row.get('n') or '')
            if _folder(row) and name in {old_name, f'Season {season:02d}', f'S{season:02d}'}:
                live_cid, live_name = str(row.get('cid') or ''), name
                break
        if live_cid and live_name != old_name:
            renamed = client.rename(live_cid, old_name)
            if renamed.get('state') is False:
                raise MonitorError('新季目录重命名失败')
        if not live_cid:
            raise MonitorError('新季目录在 115 未找到')
        self._cms_delete_prefix(season_dir)
        rows = client.list_folder(live_cid)
        local_season = os.path.join(series_dir, old_name)
        os.makedirs(local_season, exist_ok=True)
        for row in rows:
            if _folder(row):
                continue
            self._write_season_file(row, local_season, series_dir, folder_name, season,
                                    live_cid, series_cid)
        emby.mark_updated(local_season)
        emby.refresh_series(series_id)
        return f'整季洗版完成：{folder_name} / {old_name}，{len(videos)} 集'

    def _wait_staging_videos(self, client: Sync115, staging: str, inventory: dict, timeout: float = 240.0):
        expected = {row['name']: int(row['size'] or 0) for row in inventory['files']}
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            found = []
            for row in client.list_folder(staging):
                name = str(row.get('n') or '')
                if _folder(row):
                    for child in client.list_folder(str(row.get('cid') or '')):
                        if str(child.get('n') or '') in expected:
                            found.append({'name': name if not child.get('n') else str(child['n']),
                                          'size': int(child.get('s') or 0), 'fid': str(child.get('fid') or '')})
                elif name in expected:
                    found.append({'name': name, 'size': int(row.get('s') or 0), 'fid': str(row.get('fid') or '')})
            if found:
                return found
            time.sleep(5)
        raise MonitorError('115 转存文件落地超时')

    def _write_movie_library(self, row: dict, video: dict, local_dir: str, folder_name: str,
                             category: str, target_cid: str):
        os.makedirs(local_dir, exist_ok=True)
        pick_code = str(row.get('pc') or '')
        if not pick_code:
            raise MonitorError('115 未返回 pick_code')
        dst_name = str(row.get('n') or video['name'])
        ext = os.path.splitext(dst_name)[1].lstrip('.').lower() or 'mkv'
        stem = os.path.splitext(dst_name)[0]
        strm_path = os.path.join(local_dir, stem + '.strm')
        with open(strm_path, 'w', encoding='utf-8') as handle:
            handle.write(f'{STRM_ROOT}/d/{pick_code}.{ext}?/{dst_name}\n')
        try:
            from app.plugins.quark115 import ingest
            now = int(time.time())
            cms_dir = f'/115/115影视/电影/{category}/{folder_name}'
            base = {
                'f_modify_time': int(row.get('te') or now), 'p_name': folder_name,
                'pick_code': '', 'sha1': '', 'size': 0, 'is_media_dir': 1, 'suffix': '',
                'thumb': '', 'local_name': folder_name, 'local_path': local_dir,
                'action': 'STRM', 'status': 1, 'sync_time': now, 'desc': 'TG 频道监控补缺',
                'create_time': time.strftime('%Y-%m-%d %H:%M:%S'),
                'last_update_time': time.strftime('%Y-%m-%d %H:%M:%S'),
            }
            ingest.cms_upsert({
                **base, 'fid': str(target_cid), 'name': folder_name, 'pid': '', 'is_dir': 1,
                'local_path': os.path.dirname(local_dir), 'local_name': folder_name, 'action': 'DIR',
                'full_y_path': cms_dir,
            })
            ingest.cms_upsert({
                **base, 'fid': str(row.get('fid') or ''), 'name': dst_name, 'pid': str(target_cid),
                'pick_code': pick_code, 'sha1': str(row.get('sha') or ''),
                'size': int(row.get('s') or 0), 'is_dir': 0, 'suffix': ext,
                'local_name': stem + '.strm',
                'full_y_path': f'{cms_dir}/{dst_name}',
            })
        except Exception as exc:
            self.log('CMS 记录更新失败：' + type(exc).__name__, 'warning', key='cms-error')

    @staticmethod
    def _rel_115_parts(local_dir: str) -> list[str]:
        prefix = '/media/115/'
        text = str(local_dir or '')
        if not text.startswith(prefix):
            raise MonitorError('目录不在 115 挂载内：' + text)
        return ['115', *[part for part in text[len(prefix):].split('/') if part]]

    @staticmethod
    def _replace_texts(job: dict) -> list[str]:
        try:
            value = json.loads(job.get('replace_json') or '[]')
        except (TypeError, ValueError):
            return []
        return [str(item) for item in value if str(item or '').strip()]

    def _remove_local_strm(self, local_dir: str, name: str, category: str, folder_name: str):
        stem = os.path.splitext(str(name or ''))[0]
        path = os.path.join(local_dir, stem + '.strm')
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        self._cms_delete_paths(local_dir, [stem + '.strm'])

    @staticmethod
    def _cms_delete_paths(local_dir: str, local_names: list[str]):
        try:
            conn = sqlite3.connect(CMS_DB, timeout=20)
            for name in local_names:
                conn.execute('delete from cloud_data where local_path=? and local_name=?',
                             (local_dir, name))
                conn.execute('delete from cloud_data where full_y_path like ?',
                             (os.path.join(local_dir, name),))
            conn.commit()
            conn.close()
        except sqlite3.Error:
            pass

    @staticmethod
    def _cms_delete_prefix(local_dir: str):
        try:
            conn = sqlite3.connect(CMS_DB, timeout=20)
            conn.execute('delete from cloud_data where local_path=? or local_path like ?',
                         (local_dir, local_dir.rstrip('/') + '/%'))
            conn.commit()
            conn.close()
        except sqlite3.Error:
            pass

    def _write_season_file(self, row: dict, local_season: str, series_dir: str, folder_name: str,
                           season: int, season_cid: str, series_cid: str):
        name = str(row.get('n') or '')
        pick_code = str(row.get('pc') or '')
        if not name or not pick_code:
            raise MonitorError('115 未返回文件名或 pick_code')
        ext = os.path.splitext(name)[1].lstrip('.').lower() or 'mkv'
        stem = os.path.splitext(name)[0]
        os.makedirs(local_season, exist_ok=True)
        with open(os.path.join(local_season, stem + '.strm'), 'w', encoding='utf-8') as handle:
            handle.write(f'{STRM_ROOT}/d/{pick_code}.{ext}?/{name}\n')
        try:
            from app.plugins.quark115 import ingest
            now = int(time.time())
            cms_dir = f'/115/115影视/剧集/{os.path.basename(os.path.dirname(series_dir))}/{folder_name}'
            base = {
                'f_modify_time': int(row.get('te') or now), 'p_name': f'Season {season}',
                'pick_code': '', 'sha1': '', 'size': 0, 'is_media_dir': 1, 'suffix': '',
                'thumb': '', 'local_name': f'Season {season}', 'local_path': local_season,
                'action': 'STRM', 'status': 1, 'sync_time': now, 'desc': 'TG 频道监控整季洗版',
                'create_time': time.strftime('%Y-%m-%d %H:%M:%S'),
                'last_update_time': time.strftime('%Y-%m-%d %H:%M:%S'),
            }
            ingest.cms_upsert({
                **base, 'fid': str(season_cid), 'name': f'Season {season}', 'pid': str(series_cid),
                'is_dir': 1, 'local_path': series_dir, 'local_name': f'Season {season}',
                'action': 'DIR', 'full_y_path': f'{cms_dir}/Season {season}',
            })
            ingest.cms_upsert({
                **base, 'fid': str(row.get('fid') or ''), 'name': name, 'pid': str(season_cid),
                'pick_code': pick_code, 'sha1': str(row.get('sha') or ''),
                'size': int(row.get('s') or 0), 'is_dir': 0, 'suffix': ext,
                'local_name': stem + '.strm', 'full_y_path': f'{cms_dir}/Season {season}/{name}',
            })
        except Exception as exc:
            self.log('CMS 记录更新失败：' + type(exc).__name__, 'warning', key='cms-error')

    # -- retry ---------------------------------------------------------
    def retry(self, record_id: int, cfg: dict) -> dict:
        record = self.store.get_record(record_id)
        if not record:
            raise MonitorError('记录不存在')
        if record.get('reason_code') == 'transfer_uncertain':
            raise MonitorError('上次转存结果未确认，禁止自动重试')
        if record.get('job_ref', '').startswith('quark115:'):
            from app.plugins import get_plugin
            plugin = get_plugin('quark115')
            job_id = record['job_ref'].split(':', 1)[1]
            plugin.store.reset_failed(job_id)
            self.store.update_message(record['channel'], record['message_id'], record['fingerprint'],
                                      status='queued', reason='已重新排队夸克任务', reason_code='')
            return {'ok': True, 'job_ref': record['job_ref']}
        item = record.get('payload') or {}
        if not item:
            item = {'channel': record['channel'], 'guid': f"{record['channel']}/{record['message_id']}/retry",
                    'title': record.get('title'), 'resource_name': record.get('title'),
                    'share_url': record.get('share_url'), 'access_code': record.get('code')}
        outcome = self._evaluate(item, cfg, dry_run=False)
        if outcome.get('status') == 'failed':
            raise MonitorError(outcome.get('reason') or '重试失败')
        return {'ok': True, 'job_ref': outcome.get('job_ref', '')}
