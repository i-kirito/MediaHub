"""Verify actual episode coverage before either automatic request completion path.

No transfers, library refreshes, historical rewrites or administrator actions are
performed here. A season container is never evidence of season completion.
"""
from __future__ import annotations

import json
import logging
from pathlib import Path
import re
import sqlite3
import sys
import time
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

try:
    from .episode_coverage import episode_numbers
except ImportError:  # pragma: no cover - standalone test loading
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from episode_coverage import episode_numbers

logger = logging.getLogger(__name__)
ACTIVE = (0, 1, 4, 7)
SUBMISSIONS = ('submitted', 'update_submitted', 'quick_import_requested')
TRANSFER_EVENTS = ('quick_import_transferred', 'quick_import_transfer_accepted')


class Unverified(RuntimeError):
    """Only a fixed, non-sensitive reason code may be placed in this exception."""


def number(value, *, minimum=1, maximum=10000):
    if isinstance(value, bool) or not re.fullmatch(r'\d+', str(value)):
        raise Unverified('invalid_number')
    value = int(value)
    if not minimum <= value <= maximum:
        raise Unverified('invalid_number')
    return value


def object_json(raw):
    try:
        result = json.loads(raw or '{}') if isinstance(raw, str) else raw
    except (ValueError, TypeError):
        raise Unverified('invalid_submission') from None
    if not isinstance(result, dict):
        raise Unverified('invalid_submission')
    return result


@dataclass(frozen=True)
class Verdict:
    complete: bool
    reason: str
    expected: tuple[int, ...] = ()
    present: tuple[int, ...] = ()
    series_id: str = ''

    def evidence(self):
        return {'verification': 'emby_episode_coverage', 'reason': self.reason,
                'series_id': self.series_id, 'expected_episodes': list(self.expected),
                'present_episodes': list(self.present),
                'missing_episodes': sorted(set(self.expected) - set(self.present))}


def episode_coverage(items, season):
    return episode_numbers(items, season)


class LibraryReader:
    def __init__(self, cfg, http):
        self.cfg, self.http = cfg, http
        self._seasons = {}
        self._deadline = None

    def timeout(self):
        if self._deadline is None:
            return 4
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise Unverified('verification_budget_exhausted')
        return min(4, remaining)

    def items(self, **params):
        host = str(self.cfg.get('emby_host') or '').rstrip('/')
        key = self.cfg.get('emby_api_key')
        if not host or not key:
            raise Unverified('emby_not_configured')
        rows, seen, total = [], set(), None
        while len(rows) < 10000:
            response = self.http.get(host + '/emby/Items', params=dict(
                params, StartIndex=len(rows), Limit=200, SortBy='SortName',
                SortOrder='Ascending'), headers={'X-Emby-Token': key}, timeout=self.timeout())
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict) or not isinstance(data.get('Items'), list):
                raise Unverified('emby_response_invalid')
            count = number(data.get('TotalRecordCount'), minimum=0)
            if total is not None and count != total:
                raise Unverified('emby_inventory_changed')
            total = count
            page = data['Items']
            if len(rows) + len(page) > total or (not page and len(rows) < total):
                raise Unverified('emby_page_incomplete')
            for item in page:
                if not isinstance(item, dict) or not item.get('Id') or str(item['Id']) in seen:
                    raise Unverified('emby_page_invalid')
                seen.add(str(item['Id']))
                rows.append(item)
            if len(rows) == total:
                return rows
        raise Unverified('emby_inventory_too_large')

    def season_expected(self, tmdb_id, season):
        cache_key = (tmdb_id, season)
        if cache_key in self._seasons:
            return self._seasons[cache_key]
        key = self.cfg.get('tmdb_api_key')
        if not key:
            raise Unverified('expected_episodes_unknown')
        proxy = self.cfg.get('proxy_url')
        response = self.http.get(
            f'https://api.themoviedb.org/3/tv/{tmdb_id}/season/{season}',
            params={'api_key': key}, proxies={'https': proxy} if proxy else None,
            timeout=self.timeout())
        response.raise_for_status()
        data = response.json()
        if (not isinstance(data, dict)
                or number(data.get('season_number'), minimum=0) != season
                or not isinstance(data.get('episodes'), list) or not data['episodes']):
            raise Unverified('expected_episodes_unknown')
        expected = set()
        for episode in data['episodes']:
            if not isinstance(episode, dict):
                raise Unverified('expected_episodes_unknown')
            if number(episode.get('season_number'), minimum=0) != season:
                raise Unverified('expected_episodes_unknown')
            n = number(episode.get('episode_number'))
            if n in expected:
                raise Unverified('expected_episodes_duplicate')
            expected.add(n)
        # A complete-season request includes the full declared season, not just
        # currently aired episodes. Future episodes cannot make it complete.
        self._seasons[cache_key] = expected
        return expected

    def assess(self, row, submission=None):
        # Both callers already run in the daemon. Bound added network work.
        self._deadline = time.monotonic() + 8
        tmdb = number(row['tmdb_id'], maximum=100000000)
        season = number(row['season'], minimum=0)
        kind = row['media_type']
        if kind not in ('tv', 'movie'):
            raise Unverified('unknown_media_type')
        media = self.items(AnyProviderIdEquals=f'tmdb.{tmdb}',
                           IncludeItemTypes='Series' if kind == 'tv' else 'Movie',
                           Recursive='true', Fields='ProviderIds,Path')
        media = [i for i in media if i.get('Type') == ('Series' if kind == 'tv' else 'Movie')
                 and str((i.get('ProviderIds') or {}).get('Tmdb')) == str(tmdb)]
        if kind == 'movie':
            valid = [i for i in media if i.get('Path') and not i.get('IsVirtualItem')
                     and not i.get('IsMissing') and i.get('LocationType') != 'Virtual']
            return Verdict(bool(valid), 'movie_present' if valid else 'movie_missing')
        if submission and submission.get('scope') == 'episode':
            raw = submission.get('episodes')
            if not isinstance(raw, list) or not raw:
                raise Unverified('explicit_episodes_unknown')
            expected = {number(n) for n in raw}
        elif row.get('request_type') == 'update':
            raw = str(row.get('episodes') or '')
            if not re.fullmatch(r'\s*\d+(?:\s*,\s*\d+)*\s*', raw):
                raise Unverified('explicit_episodes_unknown')
            expected = {number(n.strip()) for n in raw.split(',')}
        else:
            expected = self.season_expected(tmdb, season)
        if row.get('series_id'):
            media = [i for i in media if str(i['Id']) == str(row['series_id'])]
        best = Verdict(False, 'episodes_missing', tuple(sorted(expected)))
        for series in media:
            sid = str(series['Id'])
            episodes = self.items(ParentId=sid, IncludeItemTypes='Episode', Recursive='true',
                                  Fields='Path,ParentIndexNumber,IndexNumber,IndexNumberEnd')
            present = episode_coverage(episodes, season)
            result = Verdict(expected <= present, 'coverage_complete' if expected <= present
                             else 'episodes_missing', tuple(sorted(expected)),
                             tuple(sorted(present)), sid)
            if result.complete:
                return result
            if len(expected & present) > len(set(best.present) & expected):
                best = result
        # Do not combine incompatible copies/editions across series IDs.
        return best


class CompletionService:
    def __init__(self, path, reader, record_event):
        self.path, self.reader, self.record_event = str(path), reader, record_event

    @contextmanager
    def connect(self, *, readonly=False):
        conn = sqlite3.connect('file:' + self.path + '?mode=' + ('ro' if readonly else 'rw'),
                               uri=True, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def candidates(self, tmdb_id=None, season=None):
        where, args = ['status IN (0,1,4,7)'], []
        if tmdb_id is not None:
            where.append('tmdb_id=?'); args.append(number(tmdb_id, maximum=100000000))
        if season is not None:
            where.append('season=?'); args.append(number(season, minimum=0))
        with self.connect(readonly=True) as c:
            return [dict(r) for r in c.execute('SELECT * FROM media_requests WHERE '
                                               + ' AND '.join(where), args)]

    @staticmethod
    def snapshot(c, tmdb, season):
        args = (tmdb, season)
        row = c.execute('SELECT * FROM media_requests WHERE tmdb_id=? AND season=?', args).fetchone()
        latest = c.execute('SELECT COALESCE(MAX(id),0) FROM media_request_events '
                           'WHERE tmdb_id=? AND season=?', args).fetchone()[0]
        submission = c.execute("SELECT * FROM media_request_events WHERE tmdb_id=? AND season=? "
                               "AND event_type IN ('submitted','update_submitted','quick_import_requested') "
                               'ORDER BY id DESC LIMIT 1', args).fetchone()
        return dict(row) if row else None, latest, dict(submission) if submission else None

    def verify(self, c, row, event):
        submission = None
        if event and event['event_type'] == 'quick_import_requested':
            submission = object_json(event['details'])
            seasons = submission.get('seasons')
            if not isinstance(seasons, list) or row['season'] not in seasons:
                raise Unverified('submission_season_mismatch')
            scope = submission.get('scope')
            if scope not in ({'movie'} if row['media_type'] == 'movie' else {'season', 'episode'}):
                raise Unverified('submission_scope_invalid')
            # A transfer acknowledgement is evidence about the submitted share,
            # not about the library. Existing complete episodes may already have
            # satisfied the request, including while an administrator handles a
            # manual-required transfer. The episode inventory below remains the
            # sole completion authority; incomplete libraries stay unchanged.
        # Custom episode groups must not be silently evaluated against standard
        # TMDB numbering. Leave these requests for explicit administrator review.
        custom = c.execute("SELECT 1 FROM gap_series_settings WHERE tmdb_id=? "
                           "AND (episode_source <> 'standard' OR episode_group_id <> '') LIMIT 1",
                           (str(row['tmdb_id']),)).fetchone()
        if custom and row['media_type'] == 'tv':
            return Verdict(False, 'custom_episode_order_requires_review')
        return self.reader.assess(row, submission)

    def complete_one(self, bot, tmdb, season, source):
        with self.connect(readonly=True) as c:
            row, last_id, event = self.snapshot(c, tmdb, season)
            if not row or row['status'] not in ACTIVE:
                return Verdict(False, 'request_not_active')
            verdict = self.verify(c, row, event)
        if not verdict.complete:
            logger.info('[REQUEST-COMPLETION] deferred tmdb=%s season=%s reason=%s',
                        tmdb, season, verdict.reason)
            return verdict
        # Network I/O is outside the write transaction. Reject stale evidence if
        # an administrator/new submission changed the request in the meantime.
        with self.connect() as c:
            c.execute('BEGIN IMMEDIATE')
            current, current_id, current_event = self.snapshot(c, tmdb, season)
            if current != row or current_id != last_id or current_event != event:
                return Verdict(False, 'request_changed')
            users = [dict(u) for u in c.execute('SELECT user_id,username FROM request_users '
                                               'WHERE tmdb_id=? AND season=?', (tmdb, season))]
            c.execute('UPDATE media_requests SET status=2,updated_at=CURRENT_TIMESTAMP '
                      'WHERE tmdb_id=? AND season=? AND status IN (0,1,4,7)', (tmdb, season))
            self.record_event(tmdb, season, 'auto_finish', from_status=row['status'],
                              to_status=2, source=source, actor_name='媒体库覆盖核验',
                              message='已逐集核验目标范围全部入库' if row['media_type'] == 'tv'
                              else '已核验电影入库', details=verdict.evidence(), conn=c)
        # Only the committed transition may emit a success notice, exactly once.
        try:
            bot._notify_request_status_change(tmdb, [row], users, 'finish')
        except Exception as exc:
            logger.warning('[REQUEST-COMPLETION] notify_failed type=%s', type(exc).__name__)
        return verdict

    def run(self, bot, source, tmdb_id=None, season=None):
        for row in self.candidates(tmdb_id, season):
            try:
                self.complete_one(bot, row['tmdb_id'], row['season'], source)
            except Exception as exc:
                logger.warning('[REQUEST-COMPLETION] unverified tmdb=%s season=%s reason=%s',
                               row['tmdb_id'], row['season'],
                               str(exc) if isinstance(exc, Unverified) else type(exc).__name__)


def install(app):
    from app.services import bot_service
    cls = bot_service.SystemDaemon
    if not getattr(cls, '_episode_completion_guard', False):
        def service():
            return CompletionService(bot_service.SYSTEM_DB_PATH,
                                     LibraryReader(bot_service.cfg, bot_service.requests),
                                     bot_service.record_request_event)

        def periodic(self):
            service().run(self, 'library_periodic_sync')

        def webhook(self, tmdb_id, season=None):
            service().run(self, 'emby_webhook', tmdb_id, season)

        cls._sync_pending_requests = periodic
        cls._auto_finish_request = webhook
        cls._episode_completion_guard = True
    app.state.request_completion_guard = 'episode_coverage'
    logger.info('[REQUEST-COMPLETION] installed periodic=true webhook=true')
