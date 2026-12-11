"""Resolve a Telegram resource's title using TMDB; never pick by popularity."""
from __future__ import annotations

import asyncio
from collections import OrderedDict
from copy import deepcopy
import json
import re
import time
import unicodedata
from urllib.parse import urlencode

MISSING_ID = '频道消息未提供唯一 TMDB 电影/剧集链接'
YEAR = r'(?:18|19|20)\d{2}'
SEASON = re.compile(r'(?<![A-Za-z])S(\d{1,3})(?:E\d{1,4})?(?![A-Za-z])|第\s*([一二三四五六七八九十百\d]+)\s*季', re.I)
TECH = re.compile(r'(?<![\w])(?:\d{3,4}[pPiI]|[248]K|UHD|WEB[ ._-]?DL|WEBRip|Blu[ ._-]?Ray|BDRip|REMUX|HEVC|H[ .]?26[45]|x26[45]|HDR10\+?|HDR|DoVi|AAC|DDP|Atmos)(?![A-Za-z])', re.I)


def normalize(value):
    return ''.join(c for c in unicodedata.normalize('NFKC', str(value or '')).casefold() if c.isalnum())


def title_hints(raw):
    original = unicodedata.normalize('NFKC', str(raw or '').strip())
    if not original or len(original) > 2000:
        raise ValueError('无法提取有效片名，需人工确认')
    first = next((line.strip() for line in original.splitlines() if line.strip()), '')
    season_match = SEASON.search(first)
    tv = '📺' in first or bool(season_match) or bool(re.match(r'^[^\w]*(?:电视剧|剧集)\s*[:：\]】 ]', first))
    movie = '🎬' in first or '🎥' in first or bool(re.match(r'^[^\w]*电影\s*[:：\]】 ]', first))
    if movie and tv:
        raise ValueError('帖子电影/剧集类型冲突，需人工确认')
    kind = 'tv' if tv else 'movie' if movie else None
    # Never attach a multi-film collection to the first film mentioned.
    if re.search(r'系列\s*[\d一二三四五六七八九十]|[\d一二三四五六七八九十]+\s*部(?:曲|合集)|全\s*[\d一二三四五六七八九十]+\s*部|三部曲|多部合集|trilogy', first, re.I):
        raise ValueError('帖子疑似多部影视合集，需人工确认归属')
    season = None
    if season_match:
        value = season_match[1] or season_match[2]
        if value.isdigit():
            season = int(value)
        else:
            season = {'一':1,'二':2,'三':3,'四':4,'五':5,'六':6,'七':7,'八':8,'九':9,'十':10}.get(value)
    text = re.sub(r'^[^\w]+', '', first).strip()
    text = re.sub(r'^(?:名称|片名|资源名称|电影|电视剧|剧集)\s*[:：\]】]\s*', '', text)
    year = None
    match = re.search(r'[（(\[【]\s*('+YEAR+r')\s*[）)\]】]', text)
    if match and normalize(text[:match.start()]):
        year = int(match[1]); text = text[:match.start()]
    else:
        # Do not interpret a numeric title such as "1917" as its release year.
        match = re.search(r'[ ._-]('+YEAR+r')(?=[ ._\-\[(]|$)', text)
        if match and normalize(text[:match.start()]):
            year = int(match[1]); text = text[:match.start()]
    cut = [m.start() for regex in (SEASON, TECH) if (m := regex.search(text))]
    if cut:
        text = text[:min(cut)]
    text = re.sub(r'\.(?:mkv|mp4|avi|m2ts|iso)$', '', text, flags=re.I)
    text = text.replace('_', ' ').replace('.', ' ')
    text = re.sub(r'^[^\w]+|[^\w]+$', '', text).strip()
    text = re.sub(r'\s+', ' ', text)
    if not normalize(text) or len(text) > 160 or (len(normalize(text)) < 2 and not year):
        raise ValueError('片名信息不足，需人工确认')
    return {'query': text, 'year': year, 'kind': kind, 'season': season}


class TelegramTMDBMatcher:
    def __init__(self, adapter, cfg=None, ttl=1800, miss_ttl=180, max_entries=256, clock=time.monotonic):
        self.adapter, self.cfg = adapter, cfg
        self.ttl, self.miss_ttl, self.max_entries, self.clock = ttl, miss_ttl, max_entries, clock
        self.cache = OrderedDict()
        self.lock = asyncio.Lock()

    def _remember(self, key, result=None, error=None):
        now = self.clock()
        for old in list(self.cache):
            if self.cache[old][0] <= now:
                self.cache.pop(old, None)
        self.cache[key] = (now + (self.miss_ttl if error else self.ttl), deepcopy(result), error)
        self.cache.move_to_end(key)
        while len(self.cache) > self.max_entries:
            self.cache.popitem(last=False)

    async def _json(self, path, params=None):
        config = self.cfg
        if config is None:
            from app.core.config import cfg
            config = cfg
        key = config.get('tmdb_api_key')
        if not key:
            raise RuntimeError('未配置 TMDB API Key，稍后重试')
        values = dict(params or {}, api_key=key, language='zh-CN')
        try:
            body = await self.adapter.fetch('https://api.themoviedb.org/3/' + path + '?' + urlencode(values))
            result = json.loads(body)
            if not isinstance(result, dict) or result.get('success') is False:
                raise RuntimeError('TMDB 返回错误响应')
            return result
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Do not expose request URLs, API keys, or proxy credentials.
            raise RuntimeError('TMDB 查询暂不可用（' + type(exc).__name__ + '），稍后重试') from None

    async def _search(self, kind, hints):
        params = {'query': hints['query'], 'include_adult': 'false', 'page': 1}
        year = hints['year']
        later_season = kind == 'tv' and (hints['season'] or 0) > 1
        if year and not later_season:
            params['year' if kind == 'movie' else 'first_air_date_year'] = year
        results = []
        data = await self._json('search/' + kind, params)
        try:
            pages = int(data.get('total_pages', 1))
        except (TypeError, ValueError):
            raise RuntimeError('TMDB 搜索分页响应无效') from None
        if pages > 3:
            raise ValueError('TMDB 候选过多，需补充年份或更完整片名')
        for page in range(1, max(1, pages) + 1):
            if page != 1:
                data = await self._json('search/' + kind, dict(params, page=page))
            rows = data.get('results')
            if not isinstance(rows, list):
                raise RuntimeError('TMDB 搜索结果格式无效')
            results.extend(rows)
        hits = {}
        for row in results:
            if not isinstance(row, dict) or row.get('adult') is True:
                continue
            field = 'name' if kind == 'tv' else 'title'
            if normalize(hints['query']) not in {normalize(row.get(field)), normalize(row.get('original_' + field))}:
                continue
            tid = row.get('id')
            if isinstance(tid, bool) or not isinstance(tid, int) or tid <= 0:
                continue
            release = str(row.get('first_air_date' if kind == 'tv' else 'release_date') or '')[:4]
            if year and release != str(year):
                if not later_season:
                    continue
                try:
                    season = await self._json('tv/' + str(tid) + '/season/' + str(hints['season']))
                except RuntimeError:
                    # A same-name candidate may have fewer seasons (TMDB 404):
                    # skip that candidate instead of failing the whole match.
                    continue
                if season.get('season_number') != hints['season'] or str(season.get('air_date') or '')[:4] != str(year):
                    continue
            hits[(kind, tid)] = row
        return hits

    async def match(self, resource):
        raw = resource.get('resource_name') or resource.get('title') if isinstance(resource, dict) else resource
        hints = title_hints(raw)
        cache_key = (normalize(hints['query']), hints['year'], hints['kind'], hints['season'])
        async with self.lock:
            cached = self.cache.get(cache_key)
            if cached and cached[0] > self.clock():
                self.cache.move_to_end(cache_key)
                if cached[2]:
                    raise ValueError(cached[2])
                return deepcopy(cached[1])
            try:
                hits = {}
                for kind in [hints['kind']] if hints['kind'] else ['movie', 'tv']:
                    hits.update(await self._search(kind, hints))
                if not hits:
                    raise ValueError('TMDB 未找到片名、年份及类型一致的条目：' + hints['query'])
                if len(hits) != 1:
                    raise ValueError('TMDB 存在多个同名条目，需人工确认：' + hints['query'])
                (kind, tid), chosen = next(iter(hits.items()))
                try:
                    media = await self.adapter.media_info(kind, tid)
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    raise RuntimeError('TMDB 详情核验暂不可用（' + type(exc).__name__ + '）') from None
                if not isinstance(media, dict) or media.get('tmdb_id') != tid or media.get('media_type') != kind:
                    raise RuntimeError('TMDB 详情身份核验失败')
                output = {'media': media, 'tmdb_match': {
                    'method': 'title_exact', 'query': hints['query'], 'id': tid, 'type': kind,
                    'matched_title': chosen.get('name' if kind == 'tv' else 'title') or media.get('title'),
                    'year': hints['year'], 'season': hints['season']}}
                self._remember(cache_key, output)
                return deepcopy(output)
            except ValueError as exc:
                self._remember(cache_key, error=str(exc))
                raise


def requeue_missing_identity(store, now=None):
    """One-time upgrade of only old no-ID reviews; claims and cursors are untouched."""
    now = time.time() if now is None else now
    with store.db() as conn:
        conn.execute('BEGIN IMMEDIATE')
        conn.execute('CREATE TABLE IF NOT EXISTS studio_tg_migrations (name TEXT PRIMARY KEY, applied_at REAL NOT NULL, affected INTEGER NOT NULL)')
        tag = 'tmdb_title_lookup_v1'
        if conn.execute('SELECT 1 FROM studio_tg_migrations WHERE name=?', (tag,)).fetchone():
            return 0
        rows = conn.execute("SELECT id,payload,share_key FROM studio_tg_items WHERE status='review' AND message=?", (MISSING_ID,)).fetchall()
        affected = 0
        for row in rows:
            try:
                data = json.loads(row['payload'])
            except (ValueError, TypeError):
                continue
            if not isinstance(data, dict) or data.get('tmdb_id') or data.get('source') != 'telegram' or data.get('identity_status') == 'ambiguous':
                continue
            if data.get('review_reason') not in (None, '', MISSING_ID):
                continue
            claimed = conn.execute("SELECT 1 FROM studio_tg_claims WHERE share_key=? AND status IN ('published','publishing','unknown')", (row['share_key'],)).fetchone()
            if claimed:
                continue
            conn.execute("UPDATE studio_tg_items SET status='pending',message='已启用按片名自动匹配 TMDB',attempts=0,next_attempt=0,updated_at=? WHERE id=?", (now, row['id']))
            affected += 1
        conn.execute('INSERT INTO studio_tg_migrations(name,applied_at,affected) VALUES(?,?,?)', (tag, now, affected))
        return affected
