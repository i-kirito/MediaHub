"""Durable, per-week calendar batches; retain native TMDB/Emby readers and grouping."""
from __future__ import annotations
import datetime as dt
import json
import logging
import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from contextlib import contextmanager

log = logging.getLogger("uvicorn")
BATCH_SIZE = 48
WORKERS = 4
BATCH_SECONDS = 120
RETRY_DELAYS = (60, 300, 900, 3600)
IGNORED_NOT_FOUND = 'ignored'
_NOT_FOUND_ERROR_KINDS = frozenset({'TMDB 404', 'TMDB HTTP 404'})


class CalendarBatches:
    def __init__(self, service, database, config, start=True, clock=time.time):
        self.service, self.database, self.config, self.clock = service, str(database), config, clock
        self.wake = threading.Event()
        self.lock = threading.RLock()
        self.running = set()
        self.thread = None
        with self.db() as c:
            c.execute('''CREATE TABLE IF NOT EXISTS ep_calendar_weeks (
                week TEXT PRIMARY KEY, requested REAL NOT NULL, inventory_at REAL NOT NULL DEFAULT 0,
                inventory_retry REAL NOT NULL DEFAULT 0, inventory_error TEXT NOT NULL DEFAULT '',
                last_batch REAL NOT NULL DEFAULT 0, last_force REAL NOT NULL DEFAULT 0)''')
            c.execute('''CREATE TABLE IF NOT EXISTS ep_calendar_series (
                week TEXT NOT NULL, series_id TEXT NOT NULL, tmdb_id TEXT NOT NULL,
                payload TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                checked_at REAL NOT NULL DEFAULT 0, next_at REAL NOT NULL DEFAULT 0,
                error_kind TEXT NOT NULL DEFAULT '', PRIMARY KEY(week,series_id))''')
            c.execute('CREATE INDEX IF NOT EXISTS ep_calendar_due ON ep_calendar_series(week,state,next_at)')
            # An interrupted process never turns an uncommitted query into a success or error.
            c.execute("UPDATE ep_calendar_series SET state='pending' WHERE state='working'")
            # A real TMDB 404 is terminal for this Emby record.  Keep the
            # series name/ID and its old calendar rows, but stop counting it
            # as an active error and stop retrying it every day.
            placeholders = ','.join('?' for _ in _NOT_FOUND_ERROR_KINDS)
            c.execute(
                f"UPDATE ep_calendar_series SET state=?, next_at=0 "
                f"WHERE state='error' AND error_kind IN ({placeholders})",
                (IGNORED_NOT_FOUND, *_NOT_FOUND_ERROR_KINDS),
            )
        if start:
            self.thread = threading.Thread(target=self.loop, name='calendar-batches', daemon=True)
            self.thread.start()

    @contextmanager
    def db(self):
        c = sqlite3.connect(self.database, timeout=10)
        c.row_factory = sqlite3.Row
        try:
            with c:
                yield c
        finally:
            c.close()

    def ttl(self):
        try:
            return max(60, int(self.config.get('calendar_cache_ttl') or 86400))
        except (ValueError, TypeError):
            return 86400

    @staticmethod
    def week_key(offset=0):
        today = dt.date.today()
        return (today - dt.timedelta(days=today.weekday()) + dt.timedelta(weeks=int(offset))).isoformat()

    def request(self, force_refresh=False, week_offset=0):
        key, now = self.week_key(week_offset), self.clock()
        with self.lock, self.db() as c:
            c.execute('INSERT OR IGNORE INTO ep_calendar_weeks(week,requested) VALUES (?,?)', (key, now))
            row = c.execute('SELECT * FROM ep_calendar_weeks WHERE week=?', (key,)).fetchone()
            if now - row['requested'] > 60:
                c.execute('UPDATE ep_calendar_weeks SET requested=? WHERE week=?', (now, key))
            if force_refresh and now - row['last_force'] >= 30:
                pending = c.execute("SELECT count(*) FROM ep_calendar_series WHERE week=? AND state IN ('pending','working')", (key,)).fetchone()[0]
                # A manual refresh resumes an incomplete cycle; it cannot erase successful work.
                if not pending and key not in self.running:
                    errors = c.execute("SELECT count(*) FROM ep_calendar_series WHERE week=? AND state='error'", (key,)).fetchone()[0]
                    if not errors:
                        c.execute("UPDATE ep_calendar_series SET state='pending',next_at=0 WHERE week=?", (key,))
                        c.execute('UPDATE ep_calendar_weeks SET inventory_at=0 WHERE week=?', (key,))
                c.execute("UPDATE ep_calendar_series SET next_at=0 WHERE week=? AND state='error'", (key,))
                c.execute('UPDATE ep_calendar_weeks SET last_force=?,inventory_retry=0 WHERE week=?', (now, key))
        self.wake.set()
        return self.snapshot(key)

    def snapshot(self, key):
        start = dt.date.fromisoformat(key)
        end = start + dt.timedelta(days=6)
        today = dt.date.today()
        days = [{'date': (start + dt.timedelta(days=i)).isoformat(),
                 'weekday_cn': '周' + '一二三四五六日'[i], 'is_today': start + dt.timedelta(days=i) == today,
                 'items': []} for i in range(7)]
        with self.db() as c:
            week = c.execute('SELECT * FROM ep_calendar_weeks WHERE week=?', (key,)).fetchone()
            counts = dict(c.execute('SELECT state,count(*) FROM ep_calendar_series WHERE week=? GROUP BY state', (key,)).fetchall())
            reasons = dict(c.execute("SELECT error_kind,count(*) FROM ep_calendar_series WHERE week=? AND state='error' GROUP BY error_kind", (key,)).fetchall())
            ignored_reasons = dict(c.execute("SELECT error_kind,count(*) FROM ep_calendar_series WHERE week=? AND state=? GROUP BY error_kind", (key, IGNORED_NOT_FOUND)).fetchall())
            retry = c.execute("SELECT min(next_at) FROM ep_calendar_series WHERE week=? AND state='error'", (key,)).fetchone()[0]
            for row in c.execute('SELECT status,data_json FROM tv_calendar_cache WHERE air_date>=? AND air_date<=?', (key, end.isoformat())):
                try:
                    item = json.loads(row['data_json'])
                    idx = (dt.date.fromisoformat(item['air_date']) - start).days
                    item['status'] = row['status']
                    if 0 <= idx < 7:
                        days[idx]['items'].append(item)
                except (ValueError, KeyError, TypeError):
                    continue
        for day in days:
            day['items'] = self.service._merge_day_items(day['items'])
        pending = counts.get('pending', 0) + counts.get('working', 0)
        failed, done = counts.get('error', 0), counts.get('ok', 0)
        ignored = counts.get(IGNORED_NOT_FOUND, 0)
        total = max(0, sum(counts.values()) - ignored)
        inventory_error = week['inventory_error'] if week else ''
        discovering = not week or not week['inventory_at']
        updating = bool(pending or (discovering and not inventory_error))
        incomplete = updating or bool(failed or inventory_error)
        summary = f'已完成 {done}/{total} 部 · 未完成 {pending} 部 · 实际报错 {failed} 部'
        if discovering:
            summary = '正在读取媒体库，已有排期继续显示。' if not inventory_error else inventory_error
        elif total == 0:
            summary = '媒体库中没有带 TMDB ID 的剧集。'
        elif incomplete:
            summary += '。未完成部分会分批续查；报错项按间隔重试，保留可用旧排期。'
        if reasons:
            summary += ' 报错：' + '；'.join(f'{k} {v} 部' for k, v in sorted(reasons.items())) + '。'
        if ignored_reasons:
            not_found = sum(ignored_reasons.get(kind, 0) for kind in _NOT_FOUND_ERROR_KINDS)
            if not_found:
                summary += f' 已忽略 {not_found} 部（TMDB ID 失效，保留旧排期，不再重复重试）。'
        if inventory_error and not discovering:
            summary += ' ' + inventory_error
        result = {'days': days, 'date_range': f'{start:%m/%d} - {end:%m/%d}',
                  'server_id': self.service._server_id or '',
                  'emby_url': (self.config.get('emby_public_url') or self.config.get('emby_host') or '').rstrip('/'),
                  'current_ttl': self.ttl(), 'updating': updating, 'stale': incomplete,
                  'warning': summary if incomplete else '', 'progress_message': summary if incomplete else '',
                  'refresh_state': 'running' if updating else 'partial' if incomplete else 'done',
                  'refresh_phase': '分批续查排期', 'refresh_total': total, 'refresh_completed': done,
                  'refresh_pending': pending, 'refresh_failed': failed, 'failure_counts': reasons,
                  'ignored_count': ignored, 'ignored_counts': ignored_reasons,
                  'retry_after': retry or 0, 'notice_id': key + ':batch-v1',
                  'empty_reason': '' if incomplete else '当前媒体库剧集在该周暂无已公布排期。'}
        return result

    @staticmethod
    def classify(exc):
        # Queue saturation/cancellation/deadline means no reliable result, not a bad series.
        text = str(exc)
        if type(exc).__name__ in ('TaskCancelled', 'ServiceUnavailable') or any(s in text for s in ('时间上限', '已停止', '后台排队未完成', '故障冷却')):
            return None
        if '404' in text:
            return 'TMDB 404'
        if 'SSLError' in text:
            return 'SSL 连接异常'
        if '超时' in text or type(exc).__name__ in ('TimeoutError', 'Timeout', 'ReadTimeout', 'ConnectTimeout'):
            return '连接或读取超时'
        if 'ConnectionError' in text:
            return '连接异常'
        if 'Emby' in text:
            return 'Emby 库存查询异常'
        if 'HTTP ' in text:
            import re
            match = re.search(r'HTTP (\d{3})', text)
            if match:
                return 'TMDB HTTP ' + match.group(1)
        return '排期查询异常'

    def inventory(self, key):
        # Native reader validates the response; failure never deletes old jobs/cache.
        items = self.service._get_emby_continuing_series()
        if not isinstance(items, list):
            raise ValueError('invalid Emby series response')
        valid = {str(s['Id']): s for s in items if s.get('Id') and s.get('ProviderIds', {}).get('Tmdb')}
        now = self.clock()
        with self.db() as c:
            previous = c.execute('SELECT count(*) FROM ep_calendar_series WHERE week=?', (key,)).fetchone()[0]
            if previous and not valid:
                raise RuntimeError('Emby unexpectedly returned an empty series list')
            for sid, series in valid.items():
                tid = str(series['ProviderIds']['Tmdb'])
                old = c.execute('SELECT tmdb_id FROM ep_calendar_series WHERE week=? AND series_id=?', (key, sid)).fetchone()
                if old and old['tmdb_id'] != tid:
                    c.execute('DELETE FROM ep_calendar_series WHERE week=? AND series_id=?', (key, sid))
                c.execute('''INSERT INTO ep_calendar_series(week,series_id,tmdb_id,payload) VALUES (?,?,?,?)
                    ON CONFLICT(week,series_id) DO UPDATE SET payload=excluded.payload''',
                          (key, sid, tid, json.dumps(series, ensure_ascii=False)))
            # Only our work ledger is reconciled; never purge media or unrelated caches.
            for row in c.execute('SELECT series_id FROM ep_calendar_series WHERE week=?', (key,)).fetchall():
                if row['series_id'] not in valid:
                    c.execute('DELETE FROM ep_calendar_series WHERE week=? AND series_id=?', (key, row['series_id']))
            c.execute("UPDATE ep_calendar_weeks SET inventory_at=?,inventory_retry=0,inventory_error='' WHERE week=?", (now, key))
        if not self.service._server_id:
            try:
                host = (self.config.get('emby_host') or '').rstrip('/')
                response = self.service._calendar_get(host + '/emby/System/Info', params={'api_key': self.config.get('emby_api_key')}, timeout=5)
                if response.status_code == 200:
                    self.service._server_id = response.json().get('Id') or ''
            except Exception:
                pass
        return len(valid)

    def record(self, row, results=None, error=None):
        key, sid, now = row['week'], row['series_id'], self.clock()
        if error is not None:
            kind = self.classify(error)
            attempts = row['attempts'] + (1 if kind else 0)
            if kind in _NOT_FOUND_ERROR_KINDS:
                # Do not keep hammering a permanently missing TMDB record.
                with self.db() as c:
                    c.execute(
                        'UPDATE ep_calendar_series SET state=?, attempts=?, next_at=0, error_kind=? WHERE week=? AND series_id=?',
                        (IGNORED_NOT_FOUND, attempts, kind, key, sid),
                    )
                return
            delay = RETRY_DELAYS[min(max(attempts - 1, 0), len(RETRY_DELAYS)-1)] if kind else 30
            with self.db() as c:
                # Retrying a real error keeps its previous classification during a queue timeout.
                state = 'error' if kind or row['error_kind'] else 'pending'
                c.execute('UPDATE ep_calendar_series SET state=?,attempts=?,next_at=?,error_kind=? WHERE week=? AND series_id=?',
                          (state, attempts, now + delay, kind or row['error_kind'], key, sid))
            return
        if not isinstance(results, list):
            raise ValueError('invalid calendar result')
        end = (dt.date.fromisoformat(key) + dt.timedelta(days=6)).isoformat()
        prepared = []
        for result in results:
            item = dict(result['data'])
            if str(item['series_id']) != sid or not key <= item['air_date'] <= end:
                raise ValueError('calendar result outside requested series/week')
            ident = f"{sid}_{item['season']}_{item['episode']}"
            prepared.append((ident, sid, item['season'], item['episode'], item['air_date'], item['status'], json.dumps(item, ensure_ascii=False)))
        # Cache replacement and progress checkpoint commit together, after the network read.
        with self.db() as c:
            c.execute('DELETE FROM tv_calendar_cache WHERE series_id=? AND air_date>=? AND air_date<=?', (sid, key, end))
            c.executemany('INSERT OR REPLACE INTO tv_calendar_cache(id,series_id,season,episode,air_date,status,data_json) VALUES (?,?,?,?,?,?,?)', prepared)
            c.execute("UPDATE ep_calendar_series SET state='ok',attempts=0,checked_at=?,next_at=0,error_kind='' WHERE week=? AND series_id=?", (now, key, sid))

    def batch(self, key):
        self.service._refresh_deadline = time.monotonic() + BATCH_SECONDS
        with self.db() as c:
            week = c.execute('SELECT * FROM ep_calendar_weeks WHERE week=?', (key,)).fetchone()
        now = self.clock()
        if not week:
            return
        if (not week['inventory_at'] or now - week['inventory_at'] >= self.ttl()) and now >= week['inventory_retry']:
            try:
                self.inventory(key)
            except Exception:
                with self.db() as c:
                    c.execute('UPDATE ep_calendar_weeks SET inventory_error=?,inventory_retry=?,last_batch=? WHERE week=?',
                              ('媒体库读取未完成，保留旧排期，稍后自动重试。', now + 60, now, key))
                return
        with self.lock, self.db() as c:
            c.execute("UPDATE ep_calendar_series SET state='pending',next_at=0 WHERE week=? AND state='ok' AND checked_at<?", (key, now - self.ttl()))
            # Reserve a small portion of each batch for due errors.  Pending
            # jobs must keep moving, but a busy queue must not starve retries.
            error_slots = max(1, min(BATCH_SIZE // 4, BATCH_SIZE))
            error_rows = [dict(r) for r in c.execute(
                "SELECT * FROM ep_calendar_series WHERE week=? AND state='error' AND next_at<=? ORDER BY next_at,series_id LIMIT ?",
                (key, now, error_slots),
            )]
            pending_slots = max(0, BATCH_SIZE - len(error_rows))
            pending_rows = [dict(r) for r in c.execute(
                "SELECT * FROM ep_calendar_series WHERE week=? AND state='pending' AND next_at<=? ORDER BY next_at,series_id LIMIT ?",
                (key, now, pending_slots),
            )] if pending_slots else []
            rows = error_rows + pending_rows
            c.execute('UPDATE ep_calendar_weeks SET last_batch=? WHERE week=?', (now, key))
        start = dt.date.fromisoformat(key)
        end = start + dt.timedelta(days=6)
        api_key = self.config.get('tmdb_api_key')
        if not api_key:
            with self.db() as c:
                c.execute('UPDATE ep_calendar_weeks SET inventory_error=?,inventory_retry=? WHERE week=?', ('未配置 TMDB API Key，请在设置中配置。', now + 60, key))
            return
        proxies = self.service._get_proxies()
        remaining = iter(rows)
        completed = 0
        with ThreadPoolExecutor(max_workers=WORKERS, thread_name_prefix='calendar-series') as pool:
            active = {}
            def fill():
                while len(active) < WORKERS and not self.service._stop_event.is_set() and time.monotonic() < self.service._refresh_deadline:
                    row = next(remaining, None)
                    if row is None:
                        break
                    # Keep existing error visible while it is retried; normal jobs stay pending.
                    future = pool.submit(self.service._fetch_series_status, json.loads(row['payload']), api_key, start, end, proxies)
                    active[future] = row
            fill()
            while active:
                done, _ = wait(active, timeout=1, return_when=FIRST_COMPLETED)
                for future in done:
                    row = active.pop(future)
                    try:
                        self.record(row, results=future.result())
                    except Exception as exc:
                        self.record(row, error=exc)
                    completed += 1
                fill()
        log.info('[追剧日历分批] week=%s batch=%s completed=%s', key, len(rows), completed)

    def next_week(self):
        now = self.clock()
        with self.db() as c:
            weeks = c.execute('SELECT * FROM ep_calendar_weeks WHERE requested>? ORDER BY last_batch,week', (now - 7 * 86400,)).fetchall()
            for w in weeks:
                key = w['week']
                if key in self.running or now < w['inventory_retry']:
                    continue
                if not w['inventory_at'] or now - w['inventory_at'] >= self.ttl():
                    return key
                due = c.execute("SELECT 1 FROM ep_calendar_series WHERE week=? AND ((state IN ('pending','error') AND next_at<=?) OR (state='ok' AND checked_at<?)) LIMIT 1", (key, now, now-self.ttl())).fetchone()
                if due:
                    return key
        return None

    def loop(self):
        while not self.service._stop_event.is_set():
            try:
                with self.lock:
                    key = self.next_week()
                    if key:
                        self.running.add(key)
                if key:
                    try:
                        self.batch(key)
                    finally:
                        with self.lock:
                            self.running.discard(key)
                    # Fair rotation between weeks and the existing shared gateway.
                    self.service._stop_event.wait(1)
                    continue
            except Exception as exc:
                log.error('[追剧日历分批] 工作暂缓，进度保留: %s', type(exc).__name__)
            self.wake.wait(5)
            self.wake.clear()


def install(service, app=None):
    if hasattr(service, '_ep_batches'):
        return service._ep_batches
    from app.services import calendar_service as native
    # The native per-episode loop catches inventory exceptions. Do not let a
    # swallowed Emby error turn an incomplete season into a successful empty result.
    read_context = threading.local()
    original_check = service._check_emby_has_episode
    original_fetch = service._fetch_series_status
    def check_episode(*args, **kwargs):
        try:
            return original_check(*args, **kwargs)
        except Exception as exc:
            if getattr(read_context, 'active', False):
                read_context.error = exc
            raise
    def fetch_series(*args, **kwargs):
        read_context.active, read_context.error = True, None
        try:
            result = original_fetch(*args, **kwargs)
            if read_context.error is not None:
                raise RuntimeError('Emby 单集读取未完成，旧入库状态保留。') from read_context.error
            return result
        finally:
            read_context.active, read_context.error = False, None
    service._check_emby_has_episode = check_episode
    service._fetch_series_status = fetch_series
    manager = CalendarBatches(service, native.SYSTEM_DB_PATH, native.cfg)
    service._ep_batches = manager
    service.request_weekly_calendar = manager.request
    service.get_weekly_calendar = manager.request
    old_stop = service.stop
    def stop():
        old_stop()
        manager.wake.set()
    service.stop = stop
    # Continue durable jobs immediately after restart; seed current/next week as normal background work.
    manager.request(week_offset=0)
    manager.request(week_offset=1)
    if app is not None:
        app.state.ep_calendar_batch_patch = 'durable_batches_v1'
    log.info('[追剧日历分批] 已启用持久化续查，每批 %s 部，并发 %s', BATCH_SIZE, WORKERS)
    return manager
