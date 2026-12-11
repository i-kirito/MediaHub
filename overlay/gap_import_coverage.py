"""One transferred resource, independently tracked seasons; never enqueue downloads.

Coverage is retained inside the existing transfer record's response JSON.  A
season with [] episodes means the resource covers the season; the UI intersects
it with the current missing-episode inventory, not with already imported files.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Any

SUCCESS = frozenset({'transferred', 'already_owned', 'success', 'ok'})
KEY = '_gap_import_coverage'
NUM = r'(?:\d{1,2}|[零〇一二两三四五六七八九十]{1,3})'
TITLE_FIELDS = ('resource_title', 'resource_name', 'share_name', 'file_name', 'torrent_name', 'title', 'name', 'subtitle')


def integer(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    try:
        text = str(value).strip()
        return int(text) if re.fullmatch(r'\d+', text) else default
    except (ValueError, TypeError):
        return default


def chinese_num(value: str) -> int:
    if value.isdecimal():
        return integer(value)
    nums = dict(zip('零〇一二两三四五六七八九', (0,0,1,2,2,3,4,5,6,7,8,9)))
    if '十' in value:
        left, right = value.split('十', 1)
        return (nums.get(left, 1) if left else 1) * 10 + nums.get(right, 0)
    return nums.get(value, 0)


def episodes(values: Any) -> list[int]:
    return sorted({integer(v) for v in values if 0 < integer(v) <= 10000}) if isinstance(values, list) else []


def title_seasons(value: Any) -> list[int]:
    text = unicodedata.normalize('NFKC', str(value or '')).casefold()
    text = re.sub('[–—−﹣－～〜]', '-', text)
    # An explicit episode selection or cross-season episode range is NOT a
    # complete multi-season pack. Retain the caller's exact requested episodes.
    if re.search(r'(?<![a-z])(?:s\d{1,2}[ ._-]*)?(?:e|ep)\s*\d|第\s*'+NUM+r'\s*集', text):
        return []
    found: set[int] = set()
    sep = r'\s*(?:-|~|至|到|to)\s*'
    patterns = (
        r'(?<![a-z0-9])s(\d{1,2})'+sep+r's?(\d{1,2})(?!\d)',
        r'(?<![a-z0-9])seasons?[ ._-]*(\d{1,2})'+sep+r'(?:seasons?[ ._-]*)?(\d{1,2})(?!\d)',
        r'(?<![\d])第?\s*('+NUM+r')\s*季?'+sep+r'第?\s*('+NUM+r')\s*季',
    )
    for pattern in patterns:
        for left, right in re.findall(pattern, text):
            start, end = chinese_num(left), chinese_num(right)
            if 1 <= start <= end <= 99:
                found.update(range(start, end + 1))
    for value in re.findall(r'(?<![a-z0-9])s(\d{1,2})(?![\da-z])', text):
        found.add(integer(value))
    for value in re.findall(r'(?<![a-z0-9])seasons?[ ._-]*(\d{1,2})(?!\d)', text):
        found.add(integer(value))
    for value in re.findall(r'第\s*('+NUM+r')\s*季', text):
        found.add(chinese_num(value))
    for values in re.findall(r'('+NUM+r'(?:\s*[、,，/&+]\s*'+NUM+r')+)\s*季', text):
        found.update(chinese_num(v.strip()) for v in re.split(r'[、,，/&+]', values))
    for value in re.findall(r'(?:共|全)\s*('+NUM+r')\s*季', text):
        end = chinese_num(value)
        if 1 <= end <= 99:
            found.update(range(1, end + 1))
    return sorted(s for s in found if 1 <= s <= 99)


def infer_media_kind(payload: dict) -> str:
    for key in ('media_kind', 'media_type', 'type'):
        value = str(payload.get(key) or '').strip().lower()
        if value in {'movie', 'movies', '电影'}:
            return 'movie'
        if value in {'tv', 'series', 'tvshows', '电视剧', '剧集'}:
            return 'tv'
    sid = str(payload.get('series_id') or '')
    if sid.startswith('movie-collection:'):
        return 'movie'
    selections = payload.get('seasons') or [payload]
    if any(isinstance(item, dict) and (
            integer(item.get('season_number', item.get('season')), -1) > 0
            or bool(episodes(item.get('episodes')))) for item in selections):
        return 'tv'
    if sid.isdigit():
        return 'tv'
    return ''  # Ambiguous legacy S00 records must not be guessed to be movies.


def make_coverage(payload: dict | None, resource_title: str = '') -> dict:
    payload = payload if isinstance(payload, dict) else {}
    result = payload.get('result') if isinstance(payload.get('result'), dict) else {}
    clicked = integer(payload.get('season'))
    texts = [str(result.get(k) or '').strip() for k in TITLE_FIELDS]
    texts.append(str(resource_title or '').strip())
    title = next((t for t in texts if t), '')
    seasons = []
    source = 'selected_target'
    is_movie = (str(payload.get('type') or payload.get('media_type') or '').lower() == 'movie'
                or str(payload.get('series_id') or '').startswith('movie-collection:'))
    # Never infer all seasons from a generic "complete series" or TMDB's total
    # season count; require an explicit resource-level range/list covering click.
    if not is_movie and clicked > 0:
        for text in texts:
            explicit = title_seasons(text)
            if len(explicit) > 1 and clicked in explicit:
                seasons = [{'season_number': s, 'episodes': []} for s in explicit]
                source, title = 'resource_title', text
                break
    if not seasons:
        seasons = [{'season_number': clicked, 'episodes': episodes(payload.get('episodes'))}]
    return {'version': 1, 'media_kind': infer_media_kind(payload), 'series_id': str(payload.get('series_id') or ''),
            'tmdb_id': str(payload.get('tmdb_id') or ''),
            'series_name': str(payload.get('series_name') or ''),
            'resource_title': title, 'source': source, 'seasons': seasons}


def attach_coverage(response: dict, payload: dict) -> dict:
    if not isinstance(response, dict):
        return response
    data = response.get('data') if isinstance(response.get('data'), dict) else {}
    fallback = str(data.get('resource_title') or data.get('title') or response.get('title') or '')
    response[KEY] = make_coverage(payload, fallback)
    return response


def coverage_for_mark(mark: dict) -> dict:
    response = mark.get('response') if isinstance(mark.get('response'), dict) else {}
    saved = response.get(KEY)
    if isinstance(saved, dict) and saved.get('version') == 1 and isinstance(saved.get('seasons'), list):
        valid = []
        seen = set()
        for item in saved['seasons'][:100]:
            if not isinstance(item, dict):
                continue
            season = integer(item.get('season_number'), -1)
            if 0 <= season <= 99 and season not in seen:
                valid.append({'season_number': season, 'episodes': episodes(item.get('episodes'))})
                seen.add(season)
        if valid:
            return {**saved, 'media_kind': infer_media_kind(saved), 'seasons': valid}
    ctx = response.get('_official_context') if isinstance(response.get('_official_context'), dict) else {}
    payload = dict(ctx.get('payload') or {}) if isinstance(ctx.get('payload'), dict) else {}
    payload.setdefault('series_name', str(mark.get('series_name') or ''))
    payload.setdefault('season', integer(mark.get('season_number')))
    payload.setdefault('episodes', episodes(mark.get('episodes')))
    data = response.get('data') if isinstance(response.get('data'), dict) else {}
    return make_coverage(payload, str(mark.get('resource_title') or data.get('resource_title') or data.get('title') or ''))


def expand_transfer_mark(mark: dict) -> list[dict]:
    status = str(mark.get('status') or '').strip().lower()
    if status not in SUCCESS:
        return []
    coverage = coverage_for_mark(mark)
    response = mark.get('response') if isinstance(mark.get('response'), dict) else {}
    data = response.get('data') if isinstance(response.get('data'), dict) else {}
    inner = data.get('data') if isinstance(data.get('data'), dict) else {}
    receive_title = str(
        inner.get('receive_title') or data.get('receive_title') or ''
    ).strip()
    return [{'resource_key': str(mark.get('resource_key') or ''),
             'resource_title': str(coverage.get('resource_title') or mark.get('resource_title') or ''),
             'receive_title': receive_title,
             'series_name': str(coverage.get('series_name') or mark.get('series_name') or ''),
             'series_id': str(coverage.get('series_id') or ''),
             'tmdb_id': str(coverage.get('tmdb_id') or ''),
             'media_kind': infer_media_kind(coverage),
             'season_number': item['season_number'], 'episodes': item['episodes'],
             'coverage_source': str(coverage.get('source') or ''), 'status': status,
             'updated_at': str(mark.get('updated_at') or '')}
            for item in coverage['seasons']]
