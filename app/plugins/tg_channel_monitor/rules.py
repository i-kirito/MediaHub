"""Pure decision rules for TG channel monitor (no I/O, unit tested)."""
from __future__ import annotations

import re
import unicodedata

SEASON_RANGE = re.compile(r'(?<![A-Za-z])S(\d{1,2})\s*[-~至到]\s*S?(\d{1,2})(?![0-9])', re.I)
SEASON_SINGLE = re.compile(r'(?<![A-Za-z])S(\d{1,2})(?![\dEe])', re.I)
EPISODE = re.compile(r'(?<![A-Za-z])S(\d{1,2})\s*E(\d{1,4})(?!\d)', re.I)
CN_SEASON = re.compile(r'第\s*([0-9一二三四五六七八九十百]+)\s*季')
CN_EPISODE = re.compile(r'第\s*(\d{1,4})\s*[集话]')

CN_NUM = {'一': 1, '二': 2, '三': 3, '四': 4, '五': 5, '六': 6, '七': 7, '八': 8, '九': 9, '十': 10}

NEW_TV_WHOLE_SEASON_REASON = '库内无资源新剧仅整季从 S01E01 起入库，跳过单集/非整季'

RESOLUTION_TOKEN = re.compile(r'(?<![0-9])(2160|1080|720|480|576)\s*[pP](?![0-9])')
RESOLUTION_4K = re.compile(r'(?<![A-Za-z0-9])(?:2160[pP]?|4K|UHD)(?![A-Za-z0-9])', re.I)
REMUX_TOKEN = re.compile(r'(?i)(?<![A-Za-z])remux(?![A-Za-z])|bdremux')
BLURAY_TOKEN = re.compile(r'(?i)(?<![A-Za-z])(?:blu-?ray|bdrip|bd(?![a-z])|bd25|bd50)(?![A-Za-z])|蓝光')
WEBDL_TOKEN = re.compile(r'(?i:(?<![A-Za-z])web[-_. ]?dl(?![A-Za-z])|(?<![A-Za-z])webrip(?![A-Za-z]))'
                         r'|(?<![A-Za-z])WEB(?![A-Za-z])')
HDTV_TOKEN = re.compile(r'(?i)(?<![A-Za-z])hdtv(?:rip)?(?![A-Za-z])')
EFFECT_SUB_TOKEN = re.compile(r'特效字幕|双语特效|内封特效|特效|(?<![A-Za-z])ass(?![A-Za-z])|\.ass\b', re.I)

SOURCE_RANK = {'REMUX': 4, 'BluRay': 3, 'WEB-DL': 2, 'HDTV': 1, '': 0}
SOURCE_LABEL = {'REMUX': 'REMUX', 'BluRay': 'BluRay', 'WEB-DL': 'WEB-DL', 'HDTV': 'HDTV', '': '未知来源'}


def norm(value) -> str:
    return ''.join(c for c in unicodedata.normalize('NFKC', str(value or '')).casefold() if c.isalnum())


def cn_int(value: str) -> int:
    if value.isdigit():
        return int(value)
    if value in CN_NUM:
        return CN_NUM[value]
    if value.startswith('十') and len(value) == 2 and value[1] in CN_NUM:
        return 10 + CN_NUM[value[1]]
    if value.endswith('十') and len(value) == 2 and value[0] in CN_NUM:
        return CN_NUM[value[0]] * 10
    return 0


def parse_seasons(text: str) -> set[int]:
    text = str(text or '')
    result: set[int] = set()
    for match in SEASON_RANGE.finditer(text):
        start, end = int(match.group(1)), int(match.group(2))
        if 0 < start <= end <= 99 and end - start <= 30:
            result.update(range(start, end + 1))
    for match in SEASON_SINGLE.finditer(text):
        value = int(match.group(1))
        if 0 < value <= 99:
            result.add(value)
    for match in CN_SEASON.finditer(text):
        value = cn_int(match.group(1))
        if 0 < value <= 99:
            result.add(value)
    return result


def parse_episodes(text: str) -> set[tuple[int, int]]:
    text = str(text or '')
    result: set[tuple[int, int]] = set()
    for match in EPISODE.finditer(text):
        season, episode = int(match.group(1)), int(match.group(2))
        if 0 < season <= 99 and 0 < episode <= 2000:
            result.add((season, episode))
    for match in CN_EPISODE.finditer(text):
        episode = int(match.group(1))
        if 0 < episode <= 2000:
            result.add((0, episode))
    return result


def clean_title(raw: str) -> str:
    text = unicodedata.normalize('NFKC', str(raw or '')).strip()
    text = text.splitlines()[0] if text else ''
    text = re.sub(r'^[^\w\u4e00-\u9fff]+', '', text)
    text = re.sub(r'^(?:名称|片名|资源名称|电影|电视剧|剧集)\s*[:：\]】]\s*', '', text)
    text = re.sub(r'\s+(?:\d{1,3}|无|全)\s*$', '', text)
    text = re.sub(r'\s+', ' ', text).strip(' ._-')
    return text[:160]


def _year(row) -> str:
    return str(row.get('year') or row.get('release_year') or '')[:4]


def _gap_set(series: dict) -> set[tuple[int, int]]:
    result = set()
    for row in series.get('gaps') or []:
        try:
            season, episode = int(row.get('season') or 0), int(row.get('episode') or 0)
        except (TypeError, ValueError):
            continue
        if season > 0 and episode > 0:
            result.add((season, episode))
    for season, episodes in (series.get('gap_map') or {}).items():
        for episode in episodes:
            if int(season) > 0 and int(episode) > 0:
                result.add((int(season), int(episode)))
    return result


def _skip(code: str, message: str, **extra):
    return {'decision': 'skip', 'reason_code': code, 'reason': message, **extra}


def new_tv_whole_season_gate(share_seasons, share_episodes, share_files=None) -> tuple[bool, str]:
    """Strict gate for auto-ingesting a TV share when the library has no series.

    Only a whole-season (or multi-episode) S01 share that starts at S01E01 is
    accepted.  A single episode, a single positive video file, or a multi-episode
    share that starts at E02+ is rejected.
    """
    episodes = {(int(s), int(e)) for s, e in (share_episodes or set())
                if int(s) > 0 and int(e) > 0}
    seasons = {int(x) for x in (share_seasons or set()) if int(x) > 0}
    seasons.update(s for s, _ in episodes)
    if 1 not in seasons:
        return False, 'missing_s01'
    if share_files is not None and int(share_files) <= 1:
        return False, 'new_tv_single_episode'
    if len(episodes) == 1:
        return False, 'new_tv_single_episode'
    if len(episodes) < 2 or (1, 1) not in episodes:
        return False, 'new_tv_not_from_e01'
    return True, ''


def decide(item: dict, gaps: dict, requests: list[dict], emby: dict, *, auto_new: bool = True) -> dict:
    """Decide one parsed share. ``emby`` holds movie_exists/series_exists/episodes/seasons."""
    tmdb = str(item.get('tmdb_id') or '')
    kind = str(item.get('media_type') or '')
    share_seasons = {int(x) for x in (item.get('share_seasons') or set())}
    share_eps = {(int(s), int(e)) for s, e in (item.get('share_episodes') or set())}
    if share_eps:
        share_seasons.update(s for s, _ in share_eps if s > 0)
    title = clean_title(item.get('title'))
    if not tmdb.isdigit() or kind not in {'movie', 'tv'}:
        return _skip('parse_failed', '未取得唯一 TMDB 电影/剧集身份')
    if kind == 'tv' and not share_seasons:
        return _skip('parse_failed', '未解析出季号，无法精准匹配')

    if kind == 'movie':
        if emby.get('movie_exists'):
            return _skip('emby_exists', 'Emby 已有该电影')
    else:
        episodes = {(int(s), int(e)) for s, e in (emby.get('episodes') or set())}
        target = {(s, e) for s, e in share_eps if s in share_seasons}
        if target and target <= episodes:
            return _skip('emby_exists', 'Emby 已有分享内全部目标集')

    series = gaps.get(tmdb)
    if kind == 'tv' and series:
        missing = _gap_set(series)
        if missing:
            hit = missing & share_eps
            if hit:
                return _match('gap', series.get('series_name') or title, tmdb, kind,
                              sorted({s for s, _ in hit}), hit, series_id=str(series.get('series_id') or ''))
            seasons_with_gap = {s for s, _ in missing}
            if not share_eps and share_seasons & seasons_with_gap:
                seasons = sorted(share_seasons & seasons_with_gap)
                return _match('gap', series.get('series_name') or title, tmdb, kind,
                              seasons, set(), series_id=str(series.get('series_id') or ''))

    req_hits = []
    for row in requests:
        if str(row.get('tmdb_id') or '') != tmdb or str(row.get('media_type') or '') != kind:
            continue
        if kind == 'movie':
            req_hits.append(row)
            continue
        try:
            season = int(row.get('season') or 0)
        except (TypeError, ValueError):
            continue
        if season not in share_seasons:
            continue
        wanted = set()
        for part in re.split(r'[,\s]+', str(row.get('episodes') or '')):
            if part.isdigit() and int(part) > 0:
                wanted.add((season, int(part)))
        if wanted:
            hit = wanted & share_eps
            if hit:
                req_hits.append((row, hit))
        else:
            req_hits.append((row, {(season, e) for s, e in share_eps if s == season} or set()))
    if req_hits:
        if kind == 'movie':
            row = req_hits[0]
            return _match('request', row.get('title') or title, tmdb, kind, [], set(),
                          request_id=f"{tmdb}:0")
        row, hit = req_hits[0]
        season = int(row.get('season') or 0)
        return _match('request', row.get('title') or title, tmdb, kind, [season], hit,
                      request_id=f"{tmdb}:{season}")

    if not auto_new:
        return _skip('not_matched', '未命中缺失清单或未完成求片工单')

    if kind == 'movie':
        if not emby.get('movie_exists'):
            return _match('new', title, tmdb, kind, [], set())

    if kind == 'tv':
        emby_seasons = {int(x) for x in (emby.get('seasons') or set())}
        series_id = str((emby.get('item') or {}).get('Id') or '')
        has_s01 = 1 in emby_seasons
        target_seasons = sorted(share_seasons)
        if not series_id:
            if 1 in share_seasons:
                allowed, reason_code = new_tv_whole_season_gate(
                    share_seasons, share_eps, item.get('share_files'))
                if not allowed:
                    return _skip(reason_code, NEW_TV_WHOLE_SEASON_REASON, seasons=target_seasons)
                return _match('new', title, tmdb, kind, target_seasons, share_eps, series_id='')
            return _skip('missing_s01', '库内缺少 S01，跳过 S02+ 资源', seasons=target_seasons)
        if not emby_seasons:
            if 1 in share_seasons:
                return _match('new', title, tmdb, kind, target_seasons, share_eps, series_id=series_id)
            return _skip('missing_s01', '库内缺少 S01，跳过 S02+ 资源', seasons=target_seasons)
        if 1 not in emby_seasons and target_seasons and min(target_seasons) > 1:
            return _skip('missing_s01', '库内缺少 S01，跳过 S02+ 资源', seasons=target_seasons)
        missing_seasons = [s for s in target_seasons if s not in emby_seasons]
        if missing_seasons and has_s01:
            return _match('new', title, tmdb, kind, missing_seasons, share_eps, series_id=series_id)
        return _skip('emby_exists', 'Emby 已有目标季资源')

    return _skip('not_matched', '未命中缺失清单或未完成求片工单')


def _match(kind, label, tmdb, media_type, seasons, episodes, **extra):
    return {
        'decision': 'match',
        'match_kind': kind,
        'target_label': label,
        'tmdb_id': tmdb,
        'media_type': media_type,
        'seasons': sorted({int(s) for s in seasons if int(s) > 0}),
        'episodes': sorted({(int(s), int(e)) for s, e in episodes if int(s) > 0 and int(e) > 0}),
        **extra,
    }


# -- wash / dual quality rules ------------------------------------------

def quality_profile(text) -> dict:
    """Parse resolution/source/subtitle tier from a file or directory name."""
    raw = str(text or '')
    resolution = 0
    for match in RESOLUTION_TOKEN.finditer(raw):
        value = int(match.group(1))
        if value > resolution:
            resolution = value
    if RESOLUTION_4K.search(raw):
        resolution = max(resolution, 2160)
    if REMUX_TOKEN.search(raw):
        source = 'REMUX'
    elif BLURAY_TOKEN.search(raw):
        source = 'BluRay'
    elif WEBDL_TOKEN.search(raw):
        source = 'WEB-DL'
    elif HDTV_TOKEN.search(raw):
        source = 'HDTV'
    else:
        source = ''
    return {
        'text': raw,
        'resolution': resolution,
        'source': source,
        'source_rank': SOURCE_RANK[source],
        'effects': bool(EFFECT_SUB_TOKEN.search(raw)),
    }


def quality_label(profile: dict) -> str:
    if not profile:
        return '未知画质'
    resolution = int(profile.get('resolution') or 0)
    if resolution >= 2000:
        res_label = '4K'
    elif resolution >= 1000:
        res_label = '1080p'
    elif resolution >= 700:
        res_label = '720p'
    else:
        res_label = '未知分辨率'
    source = SOURCE_LABEL.get(str(profile.get('source') or ''), '未知来源')
    suffix = '·特效字幕' if profile.get('effects') else ''
    return f'{res_label} {source}{suffix}'


def _resolution_bucket(profile: dict) -> int:
    resolution = int(profile.get('resolution') or 0)
    if resolution >= 2000:
        return 2160
    if resolution >= 1000:
        return 1080
    if resolution >= 700:
        return 720
    return resolution


def _best_profile(profiles: list[dict]) -> dict:
    return max(profiles, key=lambda row: (
        int(row.get('source_rank') or 0) == 4,
        bool(row.get('effects')),
        int(row.get('source_rank') or 0),
        int(row.get('resolution') or 0),
    ))


def movie_quality_decision(incoming_texts, existing_texts) -> dict:
    """Decide whether an incoming movie file washes or fills the dual slot.

    ``existing_texts`` are the file names already present in the movie folder.
    Both lists may contain several versions; the best incoming profile is used.
    """
    incoming = [quality_profile(text) for text in incoming_texts or [] if str(text or '').strip()]
    existing = [quality_profile(text) for text in existing_texts or [] if str(text or '').strip()]
    incoming = [row for row in incoming if row['resolution']]
    if not incoming:
        return {'decision': 'skip', 'kind': '', 'reason': '无法识别新资源分辨率，跳过',
                'authoritative': False}
    if not existing:
        return {'decision': 'skip', 'kind': '', 'reason': '无法读取库内现有画质，跳过',
                'authoritative': False}
    new = _best_profile(incoming)
    buckets: dict[int, list[dict]] = {}
    for row in existing:
        buckets.setdefault(_resolution_bucket(row), []).append(row)
    new_bucket = _resolution_bucket(new)
    if new_bucket not in buckets:
        if new_bucket == 2160 and 1080 in buckets:
            return {'decision': 'dual', 'kind': 'dual',
                    'reason': f'库内仅 1080p，{quality_label(new)} 补 4K 槽（保留 1080p）',
                    'authoritative': True, 'replace_texts': [],
                    'incoming': quality_label(new)}
        if new_bucket == 1080 and 2160 in buckets:
            if int(new.get('source_rank') or 0) >= SOURCE_RANK['BluRay']:
                return {'decision': 'dual', 'kind': 'dual',
                        'reason': f'库内仅 4K，{quality_label(new)} 补 1080p 槽（保留 4K）',
                        'authoritative': True, 'replace_texts': [],
                        'incoming': quality_label(new)}
            return {'decision': 'skip', 'kind': '', 'authoritative': True,
                    'reason': f'库内仅 4K，{quality_label(new)} 不是 BluRay 来源，不补 1080p 槽',
                    'replace_texts': [], 'incoming': quality_label(new)}
        if new_bucket < min(buckets):
            return {'decision': 'skip', 'kind': '', 'authoritative': True,
                    'reason': f'新资源 {quality_label(new)} 低于库内分辨率，跳过',
                    'replace_texts': [], 'incoming': quality_label(new)}
        return {'decision': 'skip', 'kind': '', 'authoritative': True,
                'reason': f'库内画质版本不完整（现有 {", ".join(quality_label(r) for r in existing)}），跳过',
                'replace_texts': [], 'incoming': quality_label(new)}

    current = _best_profile(buckets[new_bucket])
    replace_texts = [current['text']]
    new_remux = int(new.get('source_rank') or 0) == SOURCE_RANK['REMUX']
    old_remux = int(current.get('source_rank') or 0) == SOURCE_RANK['REMUX']
    if old_remux and not new_remux:
        return {'decision': 'skip', 'kind': '', 'authoritative': True,
                'reason': f'已有 {quality_label(current)}，非 REMUX 永远不能洗已有 REMUX',
                'replace_texts': replace_texts, 'incoming': quality_label(new)}
    if new_remux and not old_remux:
        return {'decision': 'wash', 'kind': 'wash', 'authoritative': True,
                'reason': f'同分辨率 REMUX 洗普通版（{quality_label(current)} → {quality_label(new)}）',
                'replace_texts': replace_texts, 'incoming': quality_label(new)}
    if bool(new.get('effects')) and not bool(current.get('effects')):
        return {'decision': 'wash', 'kind': 'wash', 'authoritative': True,
                'reason': f'特效字幕洗无特效字幕版（{quality_label(current)} → {quality_label(new)}）',
                'replace_texts': replace_texts, 'incoming': quality_label(new)}
    if bool(current.get('effects')) and not bool(new.get('effects')):
        return {'decision': 'skip', 'kind': '', 'authoritative': True,
                'reason': f'新资源无特效字幕，不能反洗已有 {quality_label(current)}',
                'replace_texts': replace_texts, 'incoming': quality_label(new)}
    if int(current.get('source_rank') or 0) == 0:
        return {'decision': 'skip', 'kind': '', 'authoritative': True,
                'reason': f'现有版本来源未知（{quality_label(current)}），无法确认严格更高，不洗版',
                'replace_texts': replace_texts, 'incoming': quality_label(new)}
    if int(new.get('source_rank') or 0) > int(current.get('source_rank') or 0):
        return {'decision': 'wash', 'kind': 'wash', 'authoritative': True,
                'reason': f'来源升级洗版（{quality_label(current)} → {quality_label(new)}）',
                'replace_texts': replace_texts, 'incoming': quality_label(new)}
    return {'decision': 'skip', 'kind': '', 'authoritative': True,
            'reason': f'同分辨率同来源同字幕层级，不洗版（已有 {quality_label(current)}）',
            'replace_texts': replace_texts, 'incoming': quality_label(new)}


TV_TIER_LABELS = {
    1: '720p', 2: '1080p WEB-DL', 3: '1080p BluRay', 4: '1080p REMUX',
    5: '4K WEB-DL', 6: '4K BluRay', 7: '4K REMUX',
}


def tv_tier(profile: dict) -> int:
    resolution = int(profile.get('resolution') or 0)
    rank = int(profile.get('source_rank') or 0)
    if resolution >= 2000:
        return 7 if rank >= SOURCE_RANK['REMUX'] else 6 if rank >= SOURCE_RANK['BluRay'] else 5
    if resolution >= 1000:
        return 4 if rank >= SOURCE_RANK['REMUX'] else 3 if rank >= SOURCE_RANK['BluRay'] else 2
    return 1


def tv_tier_label(tier: int) -> str:
    return TV_TIER_LABELS.get(int(tier or 0), '未知画质')


def _mode(values: list[int]) -> int:
    counts: dict[int, int] = {}
    for value in values:
        counts[value] = counts.get(value, 0) + 1
    if not counts:
        return 0
    return max(counts, key=lambda value: (counts[value], value))


def season_complete(episodes, season: int, episode_count: int) -> bool:
    """A share covers a whole season only when every 1..N episode is present."""
    try:
        season = int(season)
        episode_count = int(episode_count or 0)
    except (TypeError, ValueError):
        return False
    if season <= 0 or episode_count <= 0:
        return False
    have = {int(e) for s, e in (episodes or set()) if int(s) == season}
    return set(range(1, episode_count + 1)) <= have


def season_quality_decision(incoming_texts, existing_texts, complete: bool,
                            episode_count: int = 0) -> dict:
    """Decide a whole-season wash.  Incomplete shares never wash."""
    if not complete:
        return {'decision': 'skip', 'kind': '', 'authoritative': False,
                'reason': '分享未覆盖整季全部集数，不触发剧集洗版'}
    incoming = [quality_profile(text) for text in incoming_texts or [] if str(text or '').strip()]
    existing = [quality_profile(text) for text in existing_texts or [] if str(text or '').strip()]
    incoming = [row for row in incoming if row['resolution']]
    existing = [row for row in existing if row['resolution']]
    if not incoming:
        return {'decision': 'skip', 'kind': '', 'authoritative': False,
                'reason': '无法识别整季新资源画质，跳过'}
    if not existing:
        return {'decision': 'skip', 'kind': '', 'authoritative': False,
                'reason': '无法读取该季现有画质，跳过'}
    new_profile = _best_profile(incoming)
    old_profile = _mode([tv_tier(row) for row in existing])
    new_tier = tv_tier(new_profile)
    new_label, old_label = tv_tier_label(new_tier), tv_tier_label(old_profile)
    unknown = sum(1 for row in existing if not row.get('source'))
    old_bucket = max((_resolution_bucket(row) for row in existing), default=0)
    if unknown * 2 > len(existing) and _resolution_bucket(new_profile) <= old_bucket:
        return {'decision': 'skip', 'kind': '', 'authoritative': True,
                'reason': f'该季现有集来源信息不完整（多数为 {old_label}），无法确认严格更高，不洗版',
                'replace_texts': [], 'incoming': new_label,
                'episode_count': int(episode_count or 0)}
    if new_tier > old_profile:
        return {'decision': 'wash', 'kind': 'wash', 'authoritative': True,
                'reason': f'整季 {new_label} 高于原 {old_label}',
                'replace_texts': [row['text'] for row in existing],
                'incoming': new_label, 'episode_count': int(episode_count or 0)}
    if new_tier == old_profile and bool(new_profile.get('effects')) \
            and not any(bool(row.get('effects')) for row in existing):
        return {'decision': 'wash', 'kind': 'wash', 'authoritative': True,
                'reason': f'整季 {new_label} 带特效字幕，洗无特效字幕版',
                'replace_texts': [row['text'] for row in existing],
                'incoming': new_label, 'episode_count': int(episode_count or 0)}
    return {'decision': 'skip', 'kind': '', 'authoritative': True,
            'reason': f'整季画质 {new_label} 未严格高于原 {old_label}，不洗版',
            'replace_texts': [], 'incoming': new_label,
            'episode_count': int(episode_count or 0)}


def resolve_dry_run(auto_ingest, requested=None) -> bool:
    """auto_ingest 关闭时任何请求都必须 dry-run。"""
    if not (auto_ingest is True or str(auto_ingest or '').strip().lower() in ('1', 'true', 'on', 'yes')):
        return True
    if requested is None:
        return False
    return requested is True or str(requested or '').strip().lower() in ('1', 'true', 'on', 'yes')
