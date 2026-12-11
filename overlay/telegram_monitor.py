"""Independent Telegram monitor: durable cursors, queue and publication claims."""
from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import re
import sqlite3
import time
from urllib.parse import urlparse

from .telegram_forward_source import DEFAULT_CHANNEL_TEXT, normalize_channels


def truth(value):
    return value is True or value in (1, '1', 'true', 'on')


def configuration(raw):
    def integer(name, default, lo, hi):
        value = raw.get(name, default)
        if isinstance(value, bool) or not re.fullmatch(r'[0-9]+', str(value)):
            raise ValueError(name + ' 必须是整数')
        value = int(value)
        if not lo <= value <= hi:
            raise ValueError(name + f' 必须介于 {lo}–{hi}')
        return value
    channels = normalize_channels(raw.get('rss_telegram_channels', DEFAULT_CHANNEL_TEXT))
    enabled = truth(raw.get('rss_telegram_enabled', True))
    if enabled and not channels:
        raise ValueError('启用 Telegram 来源前请填写公开频道')
    return {'enabled': enabled, 'channels': channels,
            'interval': integer('rss_telegram_poll_interval', 60, 30, 3600),
            'initial_limit': integer('rss_telegram_limit', 20, 1, 100),
            'price': integer('default_price_points', 10, 0, 100),
            'include': str(raw.get('rss_include_keywords') or ''),
            'exclude': str(raw.get('rss_exclude_keywords') or '')}


def share_identity(url):
    from .re0_to_fcloudpan_plugin import disk_info_of
    parsed = urlparse(str(url or ''))
    info = disk_info_of(str(url or ''))
    if (not info or parsed.scheme not in {'https', 'http'} or parsed.username or
            parsed.password or not parsed.path.strip('/')):
        raise ValueError('无可识别的网盘分享身份')
    # The currently supported providers use a path-based share ID. Aliased
    # 115/123 hosts and query access codes must not turn a share into a new one.
    identity = [info['source'], parsed.path.rstrip('/')]
    return hashlib.sha256(json.dumps(identity, ensure_ascii=False).encode()).hexdigest()


def utc_text(timestamp):
    return dt.datetime.fromtimestamp(timestamp, dt.timezone.utc).isoformat() if timestamp is not None else None


class Store:
    def __init__(self, path):
        self.path = str(path)
        self.lock_path = self.path + '.studio-tg.lock'
        with self.db() as conn:
            conn.executescript('''
                CREATE TABLE IF NOT EXISTS studio_tg_channels (
                    channel TEXT PRIMARY KEY, initialized INTEGER NOT NULL DEFAULT 0,
                    watermark INTEGER NOT NULL DEFAULT 0, scan_head INTEGER NOT NULL DEFAULT 0,
                    scan_floor INTEGER NOT NULL DEFAULT 0, before_id INTEGER,
                    next_poll REAL NOT NULL DEFAULT 0, last_check REAL,
                    failures INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '');
                CREATE TABLE IF NOT EXISTS studio_tg_items (
                    id TEXT PRIMARY KEY, channel TEXT NOT NULL, message_id INTEGER NOT NULL,
                    share_key TEXT, status TEXT NOT NULL DEFAULT 'pending', payload TEXT NOT NULL,
                    message TEXT NOT NULL DEFAULT '', resource_id TEXT, created_at REAL NOT NULL,
                    updated_at REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt REAL NOT NULL DEFAULT 0);
                CREATE INDEX IF NOT EXISTS studio_tg_pending ON studio_tg_items(status,next_attempt,created_at);
                CREATE TABLE IF NOT EXISTS studio_tg_claims (
                    share_key TEXT PRIMARY KEY, status TEXT NOT NULL,
                    resource_id TEXT, item_id TEXT, updated_at REAL NOT NULL);
            ''')

    @contextlib.contextmanager
    def db(self):
        conn = sqlite3.connect(self.path, timeout=30)
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                yield conn
        finally:
            conn.close()

    def channel(self, name):
        with self.db() as conn:
            conn.execute('INSERT OR IGNORE INTO studio_tg_channels(channel) VALUES(?)', (name,))
            return dict(conn.execute('SELECT * FROM studio_tg_channels WHERE channel=?', (name,)).fetchone())

    def enqueue(self, conn, channel, messages, extractor, now):
        for message in sorted(messages, key=lambda row: int(row['id'])):
            for item in extractor([message], channel):
                item = dict(item, channel=channel, source='telegram')
                identifier = channel + ':' + str(item['guid'])
                try:
                    key = share_identity(item.get('share_url'))
                except ValueError:
                    key = None
                conn.execute('''INSERT OR IGNORE INTO studio_tg_items
                    (id,channel,message_id,share_key,payload,created_at,updated_at)
                    VALUES(?,?,?,?,?,?,?)''',
                    (identifier, channel, int(message['id']), key,
                     json.dumps(item, ensure_ascii=False), now, now))

    def failed_poll(self, name, interval, now, exc):
        state = self.channel(name)
        delay = min(interval * (2 ** min(state['failures'] + 1, 6)), 3600)
        reason = str(exc)[:240] if isinstance(exc, ValueError) else type(exc).__name__
        with self.db() as conn:
            conn.execute('''UPDATE studio_tg_channels SET failures=failures+1,
                next_poll=?,last_check=?,error=? WHERE channel=?''', (now + delay, now, reason, name))

    def update_item(self, identifier, status, message, now, resource_id=None):
        with self.db() as conn:
            conn.execute('''UPDATE studio_tg_items SET status=?,message=?,resource_id=?,updated_at=?
                WHERE id=?''', (status, message[:300], resource_id, now, identifier))

    def legacy_keys(self):
        """Import comparable old RSS successes; old publisher fingerprints remain in force too."""
        keys = set()
        with self.db() as conn:
            table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='studio_rss_items'").fetchone()
            if table:
                for row in conn.execute("SELECT data FROM studio_rss_items WHERE stage='published'"):
                    try:
                        data = json.loads(row[0] or '{}')
                        transfer = data.get('transfer') or {}
                        keys.add(share_identity(transfer.get('full_url') or transfer.get('url')))
                    except (ValueError, TypeError, AttributeError):
                        continue
        return keys

    def claim(self, row, key, now):
        with self.db() as conn:
            conn.execute('BEGIN IMMEDIATE')
            prior = conn.execute('SELECT * FROM studio_tg_claims WHERE share_key=?', (key,)).fetchone()
            if prior and prior['status'] in {'published', 'publishing', 'unknown'}:
                status = 'duplicate' if prior['status'] == 'published' else 'unknown'
                note = '相同分享已发布，未重复提交' if status == 'duplicate' else '相同分享的发布结果待确认，未重复提交'
                conn.execute('''UPDATE studio_tg_items SET status=?,message=?,resource_id=?,updated_at=?
                    WHERE id=?''', (status, note, prior['resource_id'], now, row['id']))
                return False
            conn.execute('''INSERT INTO studio_tg_claims(share_key,status,resource_id,item_id,updated_at)
                VALUES(?,'publishing',NULL,?,?) ON CONFLICT(share_key) DO UPDATE SET
                status='publishing',resource_id=NULL,item_id=excluded.item_id,updated_at=excluded.updated_at''',
                (key, row['id'], now))
            conn.execute("UPDATE studio_tg_items SET status='publishing',updated_at=? WHERE id=?", (now, row['id']))
            return True

    def finish(self, row, key, status, message, now, resource_id=None):
        claim_status = 'published' if status in {'published', 'duplicate'} else status
        with self.db() as conn:
            conn.execute('''UPDATE studio_tg_claims SET status=?,resource_id=?,updated_at=? WHERE share_key=?''',
                         (claim_status, resource_id, now, key))
            conn.execute('''UPDATE studio_tg_items SET status=?,message=?,resource_id=?,updated_at=? WHERE id=?''',
                         (status, message[:300], resource_id, now, row['id']))

    def recover_uncertain(self, now):
        # No process may enter here without the cross-process worker lock. A
        # surviving 'publishing' row therefore belongs to an interrupted worker.
        with self.db() as conn:
            conn.execute("UPDATE studio_tg_claims SET status='unknown',updated_at=? WHERE status='publishing'", (now,))
            conn.execute("UPDATE studio_tg_items SET status='unknown',message='服务中断时发布结果未确认，未自动重发',updated_at=? WHERE status='publishing'", (now,))


class Worker:
    def __init__(self, store, publisher, adapter, fetch_page, config_fn,
                 clock=time.time, publish_delay=1.0, extractor=None, page_budget=5, work_budget=5.0):
        self.store = store
        self.publisher = publisher
        self.adapter = adapter
        self.fetch_page = fetch_page
        self.config_fn = config_fn
        self.clock = clock
        self.publish_delay = publish_delay
        if extractor is None:
            from .telegram_forward_source import resource_items
            extractor = resource_items
        self.extractor = extractor
        self.page_budget = page_budget
        self.work_budget = work_budget
        self._lock = asyncio.Lock()
        self.runtime = None

    def active(self, channel=None):
        cfg = self.config_fn()
        return bool(cfg['enabled'] and self.publisher.enabled and
                    (channel is None or channel in cfg['channels']))

    async def expand(self, messages):
        if not any(message.get('buttons') for message in messages):
            return messages
        from .telegram_telegraph import enrich_messages
        from app.core.config import cfg
        return await enrich_messages(messages, proxy=str(cfg.get('proxy_url') or '').strip())

    async def poll(self, channel, cfg):
        state = self.store.channel(channel)
        now = self.clock()
        if state['next_poll'] > now:
            return
        try:
            if not state['initialized']:
                messages = {}
                before = None
                for _ in range(5):
                    page = await self.fetch_page(channel, before)
                    if not page:
                        if not messages:
                            raise ValueError('未读到公开频道消息')
                        break
                    messages.update({int(row['id']): row for row in page})
                    low = min(int(row['id']) for row in page)
                    if len(messages) >= cfg['initial_limit'] or low <= 1:
                        break
                    if before is not None and low >= before:
                        break
                    before = low
                chosen = sorted(messages.values(), key=lambda row: int(row['id']), reverse=True)[:cfg['initial_limit']]
                if not chosen:
                    raise ValueError('未读到公开频道消息')
                chosen = await self.expand(chosen)
                with self.store.db() as conn:
                    self.store.enqueue(conn, channel, chosen, self.extractor, now)
                    conn.execute('''UPDATE studio_tg_channels SET initialized=1,watermark=?,
                        scan_head=0,scan_floor=0,before_id=NULL,next_poll=?,last_check=?,failures=0,error=''
                        WHERE channel=?''', (max(int(row['id']) for row in chosen), now + cfg['interval'], now, channel))
                return

            head, floor, before = state['scan_head'], state['scan_floor'], state['before_id']
            for _ in range(self.page_budget):
                if not self.active(channel):
                    return
                page = await self.fetch_page(channel, before)
                if not page:
                    raise ValueError('增量分页为空，保留游标等待下次检查')
                ids = [int(row['id']) for row in page]
                low, high = min(ids), max(ids)
                if before is not None and low >= before:
                    raise ValueError('频道分页没有前进，保留游标等待重试')
                if not head:
                    floor = state['watermark']
                    head = max(high, floor)
                selected = [row for row in page if floor < int(row['id']) <= head]
                complete = low <= floor or low <= 1
                selected = await self.expand(selected)
                with self.store.db() as conn:
                    self.store.enqueue(conn, channel, selected, self.extractor, now)
                    if complete:
                        conn.execute('''UPDATE studio_tg_channels SET watermark=?,scan_head=0,
                            scan_floor=0,before_id=NULL,next_poll=?,last_check=?,failures=0,error=''
                            WHERE channel=?''', (head, now + cfg['interval'], now, channel))
                    else:
                        conn.execute('''UPDATE studio_tg_channels SET scan_head=?,scan_floor=?,before_id=?,
                            next_poll=?,last_check=?,failures=0,error='' WHERE channel=?''',
                            (head, floor, low, now + 5, now, channel))
                if complete:
                    return
                before = low
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.store.failed_poll(channel, cfg['interval'], self.clock(), exc)

    async def process(self, row, cfg, legacy):
        if not self.active(row['channel']):
            return
        data = json.loads(row['payload'])
        try:
            title = str(data.get('title') or '').casefold()
            include = [x.strip().casefold() for x in re.split('[,，\n]', cfg.get('include', '')) if x.strip()]
            exclude = [x.strip().casefold() for x in re.split('[,，\n]', cfg.get('exclude', '')) if x.strip()]
            if (include and not any(x in title for x in include)) or any(x in title for x in exclude):
                self.store.update_item(row['id'], 'skipped', '未命中关键词规则', self.clock())
                return
            key = row['share_key'] or share_identity(data.get('share_url'))
            if key in legacy:
                self.store.update_item(row['id'], 'duplicate', '相同分享已由原 RSS 任务发布', self.clock())
                return
            # Resolve/validate before claiming a share. An ambiguous post must
            # not prevent another channel's unambiguous copy from being used.
            data = await self.adapter.resolve(data)
            data = await self.adapter.preview(data, cfg)
            data['price'] = cfg['price']
            data['transfer'] = {'full_url': data['share_url'], 'access_code': data.get('access_code', '')}
            # Persist the independently verified identity before claiming/sending.
            with self.store.db() as conn:
                conn.execute("UPDATE studio_tg_items SET payload=?,updated_at=? WHERE id=? AND status='pending'",
                             (json.dumps(data, ensure_ascii=False), self.clock(), row['id']))
        except asyncio.CancelledError:
            raise
        except ValueError as exc:
            self.store.update_item(row['id'], 'review', str(exc), self.clock())
            return
        except Exception as exc:
            now = self.clock()
            delay = min(60 * (2 ** min(row['attempts'], 6)), 3600)
            with self.store.db() as conn:
                conn.execute('''UPDATE studio_tg_items SET attempts=attempts+1,next_attempt=?,
                    message=?,updated_at=? WHERE id=?''', (now + delay, type(exc).__name__, now, row['id']))
            return
        if not self.active(row['channel']) or not self.store.claim(row, key, self.clock()):
            return
        try:
            result = await self.adapter.publish(data)
            if not isinstance(result, dict):
                raise ValueError('发布接口返回非对象')
            message = str(result.get('message') or '')
            resource_id = str(result.get('resource_id') or '') or None
            if result.get('success') and result.get('already_published'):
                status = 'duplicate'
            elif result.get('success') and resource_id:
                status = 'published'
            elif (result.get('success') or int(result.get('http_status') or 0) >= 500 or
                  any(token in message for token in ('未确认', '尚待确认', '待核验'))):
                status = 'unknown'
            elif any(token in message.casefold() for token in ('已存在', '重复', 'duplicate', 'already exists')):
                status = 'duplicate'
            else:
                status = 'failed'
            self.store.finish(row, key, status, message or status, self.clock(), resource_id)
        except asyncio.CancelledError:
            self.store.finish(row, key, 'unknown', '发布被中断，结果未确认，未自动重发', self.clock())
            raise
        except Exception as exc:
            self.store.finish(row, key, 'unknown', '发布结果未确认：' + type(exc).__name__, self.clock())
        if self.publish_delay:
            await asyncio.sleep(self.publish_delay)

    async def tick(self):
        if self._lock.locked():
            return
        async with self._lock:
            cfg = self.config_fn()
            if not self.active():
                return
            with open(self.store.lock_path, 'a') as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return
                try:
                    self.store.recover_uncertain(self.clock())
                    for channel in cfg['channels']:
                        if not self.active(channel):
                            continue
                        await self.poll(channel, cfg)
                    legacy = self.store.legacy_keys()
                    deadline = time.monotonic() + self.work_budget
                    # A bounded scheduler time slice is not a batch/day quota:
                    # all pending rows remain and continue on subsequent ticks.
                    while time.monotonic() < deadline and self.active():
                        current = self.config_fn()
                        channels = current['channels']
                        if not channels:
                            break
                        placeholders = ','.join('?' for _ in channels)
                        with self.store.db() as conn:
                            row = conn.execute(f'''SELECT * FROM studio_tg_items WHERE status='pending'
                                AND next_attempt<=? AND channel IN ({placeholders})
                                ORDER BY created_at,message_id,id LIMIT 1''', (self.clock(), *channels)).fetchone()
                        if not row:
                            break
                        await self.process(dict(row), current, legacy)
                finally:
                    fcntl.flock(lock, fcntl.LOCK_UN)

    def status(self):
        cfg = self.config_fn()
        with self.store.db() as conn:
            channels = [dict(row) for row in conn.execute('SELECT * FROM studio_tg_channels ORDER BY channel')
                        if row['channel'] in cfg['channels']]
            counts = {row['status']: row['n'] for row in conn.execute('SELECT status,count(*) n FROM studio_tg_items GROUP BY status')}
        for name in cfg['channels']:
            if not any(row['channel'] == name for row in channels):
                channels.append({'channel': name, 'watermark': 0, 'scan_head': 0, 'before_id': None,
                                 'next_poll': 0, 'last_check': None, 'error': ''})
        enabled = self.active()
        checked = [row['last_check'] for row in channels if row.get('last_check') is not None]
        due = [row['next_poll'] for row in channels if row.get('next_poll') is not None]
        runtime = self.runtime.state() if self.runtime else {'running': False}
        return {'enabled': enabled, 'interval': cfg['interval'], 'unlimited': True,
                'initial_limit': cfg['initial_limit'], 'worker': runtime,
                'last_check': utc_text(max(checked)) if checked else None,
                'next_check': utc_text(max(self.clock(), min(due))) if due and enabled else None,
                'channels': channels, 'counts': counts}


def install(app, publisher):
    if getattr(app.state, 'studio_telegram_monitor', None):
        return
    from app.core.config import SYSTEM_DB_PATH, cfg
    from app.core.deps import require_admin
    from fastapi import APIRouter, Depends
    from .studio_rss_executor import OfficialAdapter
    from .studio_scheduler_runtime import attach
    from .telegram_forward_source import read_public_page, parse_messages

    async def fetch_page(channel, before=None):
        url = 'https://t.me/s/' + channel + ('?before=' + str(before) if before is not None else '')
        body = await asyncio.to_thread(read_public_page, url, str(cfg.get('proxy_url') or '').strip())
        return parse_messages(body, channel)

    from .telegram_tmdb_matcher import requeue_missing_identity
    store = Store(SYSTEM_DB_PATH)
    requeue_missing_identity(store)
    from .telegram_telegraph import requeue_telegraph_channel
    requeue_telegraph_channel(store, configuration(publisher._get_config()))
    worker = Worker(store, publisher, OfficialAdapter(publisher), fetch_page,
                    lambda: configuration(publisher._get_config()))
    app.state.studio_telegram_monitor = worker
    router = APIRouter(prefix='/api/plugins/re0-forwarder/rss/telegram', dependencies=[Depends(require_admin)])

    @router.get('/monitor')
    def monitor_status():
        return {'status': 'success', 'data': worker.status()}

    app.include_router(router)
    worker.runtime = attach(app, 'studio-telegram', worker.tick, 5)
