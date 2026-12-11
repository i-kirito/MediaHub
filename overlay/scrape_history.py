"""Durable, read-only Emby metadata observations and explicit single-item refresh.

No media writes, image downloads, file deletion, whole-library refresh or MP calls.
An accepted refresh is never recorded as completed without a subsequent read.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import threading
import time

import requests
from .scrape_history_source import confirm_strm, walk as source_walk

STATES = {
    'pending': '待核验', 'working': '等待回查', 'ok': '核验通过',
    'incomplete': '资料不全', 'mismatch': '识别待纠正', 'unindexed': '尚未入库',
    'error': '请求失败', 'manual': '需人工核实', 'removed': '本轮未检出',
}
FIELDS = 'Path,ProviderIds,Overview,DateCreated,DateLastSaved,SeriesInfo,ProductionYear'
NORMAL_ROOT = '/media/115/115影视/'
PAGE_SIZE = 200
GRACE = 20 * 60
RETRY_WINDOW = 20 * 60
SCOPE_VERSION = 'tmdb-libraries-v1'
ID_RE = re.compile(r'^[A-Za-z0-9_-]{1,128}$')


class AuditError(Exception):
    """Only fixed, non-secret messages may cross the API boundary."""


def compact(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def epoch(value):
    try:
        return datetime.fromisoformat(str(value).replace('Z', '+00:00')).timestamp()
    except (TypeError, ValueError):
        return 0


def iso(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat().replace('+00:00', 'Z')


def in_roots(path, roots):
    return bool(path and any(path == r.rstrip('/') or path.startswith(r.rstrip('/') + '/') for r in roots))


def normal_library(library):
    return any(str(p).startswith(NORMAL_ROOT) for p in library.get('Locations', []))


def assess(item, library, series=None):
    """Check observable evidence, not presumed provider/job success."""
    kind, path = item.get('Type', ''), item.get('Path', '')
    reasons, mismatch = [], []
    if not in_roots(path, library.get('Locations', [])):
        return 'manual', ['条目路径不属于当前媒体库'], ''
    if not normal_library(library) or kind not in {'Movie', 'Series', 'Episode'}:
        return 'manual', ['自定义、成人或音乐资料：仅记录入库状态，不套用影视 TMDB 完整性规则'], ''
    providers = (series or {}).get('ProviderIds', {}) if kind == 'Episode' else item.get('ProviderIds', {})
    tmdb = str(providers.get('Tmdb') or providers.get('tmdb') or '')
    expected = re.search(r'(?:tmdbid|tmdb)\s*[=:]\s*(\d+)', path, re.I)
    if kind == 'Episode' and series is None:
        reasons.append('尚未取得所属剧集资料')
    elif expected and tmdb and expected.group(1) != tmdb:
        mismatch.append('目录 TMDB ' + expected.group(1) + ' 与 Emby ' + tmdb + ' 不一致')
    elif not tmdb:
        reasons.append('所属剧集缺少 TMDB 标识' if kind == 'Episode' else '缺少 TMDB 标识')
    if kind == 'Episode':
        match = re.search(r'(?i)S(\d{1,3})[ ._-]*E(\d{1,4})(?:[ ._-]*E(\d{1,4}))?', Path(path).name)
        if match:
            season, first, last = int(match[1]), int(match[2]), int(match[3] or match[2])
            actual = (item.get('ParentIndexNumber'), item.get('IndexNumber'), item.get('IndexNumberEnd') or item.get('IndexNumber'))
            if actual != (season, first, last):
                mismatch.append('文件季集与 Emby 季集不一致')
        elif item.get('ParentIndexNumber') is None or item.get('IndexNumber') is None:
            reasons.append('缺少季集编号')
    if not str(item.get('Overview') or '').strip():
        reasons.append('缺少简介（可能是资料源未提供）')
    options = next((v for v in library.get('LibraryOptions', {}).get('TypeOptions', []) if v.get('Type') == kind), {})
    image_options = options.get('ImageOptions') or []
    primary = next((v for v in image_options if v.get('Type') == 'Primary'), None)
    wants_image = bool(options.get('ImageFetchers')) and not (primary and primary.get('Limit') == 0)
    if wants_image and not (item.get('ImageTags') or {}).get('Primary'):
        reasons.append('缺少分集图' if kind == 'Episode' else '缺少封面')
    if mismatch:
        return 'mismatch', mismatch + reasons, tmdb
    if not item.get('Name'):
        reasons.append('缺少标题')
    if not expected and not reasons:
        return 'manual', ['资料字段齐全，但目录没有 TMDB 标识，无法自动交叉核验作品身份'], tmdb
    return ('incomplete', reasons, tmdb) if reasons else ('ok', ['TMDB、季集及已启用的资料字段核验通过；未验证播放'], tmdb)


class EmbyClient:
    def __init__(self, config):
        self.config = config

    def call(self, method, route, **kwargs):
        host = str(self.config.get('emby_host') or '').rstrip('/')
        key = self.config.get('emby_api_key')
        if not host or not key:
            raise AuditError('未配置 Emby 连接')
        base = host if host.endswith('/emby') else host + '/emby'
        try:
            response = requests.request(method, base + route,
                headers={'X-Emby-Token': key}, timeout=(5, 20), allow_redirects=False, **kwargs)
            if response.status_code == 404:
                raise AuditError('Emby 条目不存在')
            if not 200 <= response.status_code < 300:
                raise AuditError('Emby HTTP ' + str(response.status_code))
            return response.json() if response.content else {}
        except (requests.RequestException, ValueError):
            raise AuditError('Emby 连接超时或响应无效') from None

    def server_id(self):
        value = str(self.call('GET', '/System/Info/Public').get('Id') or '')
        if not ID_RE.fullmatch(value):
            raise AuditError('无法确认 Emby 服务器标识')
        return value

    def libraries(self):
        data = self.call('GET', '/Library/VirtualFolders/Query', params={'Limit': 1000})
        return data.get('Items', []) if isinstance(data, dict) else data

    def page(self, library_id, start, since='', phase='Other'):
        params = {'ParentId': library_id, 'Recursive': 'true', 'IncludeItemTypes': 'Series' if phase=='Series' else 'Movie,Episode,MusicAlbum,MusicVideo',
                  'Fields': FIELDS, 'StartIndex': start, 'Limit': PAGE_SIZE, 'SortBy': 'SortName', 'SortOrder': 'Ascending', 'EnableUserData': 'false'}
        if since:
            params['MinDateLastSaved'] = since
        return self.call('GET', '/Items', params=params)

    def item(self, item_id):
        if not ID_RE.fullmatch(str(item_id)):
            raise AuditError('无效条目标识')
        data = self.call('GET', '/Items', params={'Ids': item_id, 'Fields': FIELDS, 'EnableUserData': 'false'})
        items = data.get('Items', [])
        if len(items) != 1:
            raise AuditError('Emby 条目不存在')
        return items[0]

    def refresh(self, item_id):
        return self.call('POST', '/Items/' + item_id + '/Refresh', params={
            'Recursive': 'false', 'MetadataRefreshMode': 'FullRefresh', 'ImageRefreshMode': 'Default',
            'ReplaceAllMetadata': 'false', 'ReplaceAllImages': 'false'}, json={'ReplaceThumbnailImages':False})

    def by_path(self,path,library_id):
        data=self.call('GET','/Items',params={'Path':path,'ParentId':library_id,'Recursive':'true','Fields':FIELDS,'Limit':5,'EnableUserData':'false'})
        items=[x for x in data.get('Items',[]) if x.get('Path')==path]
        if len(items)>1:
            raise AuditError('同一路径有多个 Emby 条目，需先核实')
        return items[0] if items else None

    def notify_added(self,path):
        return self.call('POST','/Library/Media/Updated',json={'Updates':[{'Path':path,'UpdateType':'Created'}]})


class History:
    def __init__(self, database, client, clock=time.time):
        self.database, self.client, self.clock = str(database), client, clock
        self.stop_event = threading.Event()
        self._server = ''
        self._libraries = []
        self._files = None
        Path(database).parent.mkdir(parents=True, exist_ok=True)
        with self.db() as c:
            c.executescript('''
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS observations (
              key TEXT PRIMARY KEY, server TEXT NOT NULL, item_id TEXT NOT NULL DEFAULT '',
              library_id TEXT NOT NULL, library_name TEXT NOT NULL, path TEXT NOT NULL,
              name TEXT NOT NULL, kind TEXT NOT NULL, tmdb TEXT NOT NULL DEFAULT '',
              season INTEGER, episode INTEGER, state TEXT NOT NULL, reasons TEXT NOT NULL,
              fingerprint TEXT NOT NULL, snapshot TEXT NOT NULL, first_seen REAL NOT NULL,
              checked_at REAL NOT NULL, source_seen REAL NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS observation_items ON observations(server,item_id);
            CREATE INDEX IF NOT EXISTS observation_filter ON observations(server,library_id,state,checked_at);
            CREATE TABLE IF NOT EXISTS events (
              id INTEGER PRIMARY KEY, key TEXT NOT NULL, at REAL NOT NULL, event TEXT NOT NULL, detail TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS events_key ON events(key,id);
            CREATE TABLE IF NOT EXISTS jobs (
              key TEXT PRIMARY KEY, state TEXT NOT NULL, created REAL NOT NULL, updated REAL NOT NULL,
              next_check REAL NOT NULL, deadline REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, error TEXT NOT NULL DEFAULT '');
            CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            ''')

    @contextmanager
    def db(self):
        c = sqlite3.connect(self.database, timeout=10)
        c.row_factory = sqlite3.Row
        try:
            with c:
                yield c
        finally:
            c.close()

    def get_meta(self, key, default=None):
        with self.db() as c:
            r = c.execute('SELECT value FROM meta WHERE key=?', (key,)).fetchone()
        return json.loads(r[0]) if r else default

    def set_meta(self, key, value):
        with self.db() as c:
            c.execute('INSERT OR REPLACE INTO meta VALUES (?,?)', (key, compact(value)))

    def event(self, c, key, kind, detail):
        c.execute('INSERT INTO events(key,at,event,detail) VALUES (?,?,?,?)', (key, self.clock(), kind, detail))

    def visible_libraries(self):
        # Shared persisted classification also works in web workers that have not
        # run setup(). Missing classification is not permission to scan a library.
        return [x for x in self.get_meta('libraries', []) if x.get('normal') is True]

    def scope_sql(self, alias=''):
        ids = [str(x['id']) for x in self.visible_libraries()]
        column = (alias + '.' if alias else '') + 'library_id'
        return (column + ' IN (' + ','.join('?' for _ in ids) + ')', ids) if ids else ('0', [])

    def record(self, key):
        with self.db() as c:
            row = c.execute('SELECT * FROM observations WHERE key=?', (key,)).fetchone()
        if not row:
            raise AuditError('记录不存在')
        if row['library_id'] not in {str(x['id']) for x in self.visible_libraries()}:
            raise AuditError('该媒体库不参与 TMDB 刮削核验，未执行')
        return dict(row)

    def setup(self):
        server = self.client.server_id()
        libraries = self.client.libraries()
        signature=hashlib.sha256(compact([SCOPE_VERSION, [{k:x.get(k) for k in ['ItemId','Name','Locations','LibraryOptions']} for x in libraries]]).encode()).hexdigest()
        previous=self.get_meta('library_signature:'+server,'')
        if previous and previous!=signature:
            self.set_meta('inventory:'+server,{})
            self.set_meta('files:'+server,{})
            self._files=None
        self.set_meta('library_signature:'+server,signature)
        self._server, self._libraries = server, libraries
        self.set_meta('server', server)
        self.set_meta('libraries', [{'id': str(l.get('ItemId', '')), 'name': l.get('Name', ''), 'normal': normal_library(l)} for l in libraries])
        self.set_meta('connection_error', '')

    def library(self, library_id):
        found = next((x for x in self._libraries if str(x.get('ItemId')) == library_id), None)
        if not found:
            raise AuditError('媒体库已变更，请等待下一次连接核对')
        return found

    def observe(self, item, library, series=None):
        if not normal_library(library):
            raise AuditError('该媒体库不参与 TMDB 刮削核验，未执行')
        now = self.clock()
        path = item.get('Path') or ''
        item_id = str(item.get('Id') or '')
        if not ID_RE.fullmatch(item_id):
            raise AuditError('条目缺少有效 ID')
        key = hashlib.sha256((self._server + '\0' + (path or '@' + item_id)).encode()).hexdigest()
        state, reasons, tmdb = assess(item, library, series)
        if state == 'incomplete' and now - epoch(item.get('DateCreated')) < GRACE:
            state = 'pending'
            reasons.insert(0, '新入库条目，等待刮削完成后回查')
        snapshot = {k: item.get(k) for k in ['Id', 'Name', 'Path', 'Type', 'ProviderIds', 'SeriesId', 'SeriesName', 'ParentIndexNumber', 'IndexNumber', 'IndexNumberEnd', 'DateCreated', 'ImageTags']}
        snapshot['has_overview'] = bool(str(item.get('Overview') or '').strip())
        fingerprint = hashlib.sha256(compact([state, reasons, snapshot, tmdb]).encode()).hexdigest()
        with self.db() as c:
            old = c.execute('SELECT fingerprint FROM observations WHERE key=?', (key,)).fetchone()
            c.execute('''INSERT INTO observations
              (key,server,item_id,library_id,library_name,path,name,kind,tmdb,season,episode,state,reasons,fingerprint,snapshot,first_seen,checked_at)
              VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(key) DO UPDATE SET
              item_id=excluded.item_id,library_id=excluded.library_id,library_name=excluded.library_name,
              name=excluded.name,kind=excluded.kind,tmdb=excluded.tmdb,season=excluded.season,episode=excluded.episode,
              state=excluded.state,reasons=excluded.reasons,fingerprint=excluded.fingerprint,snapshot=excluded.snapshot,checked_at=excluded.checked_at''',
              (key,self._server,item_id,str(library.get('ItemId')),library['Name'],path,
               ((item.get('SeriesName')+' · ') if item.get('SeriesName') else '')+(item.get('Name') or Path(path).stem),item.get('Type',''),tmdb,
               item.get('ParentIndexNumber'),item.get('IndexNumber'),state,compact(reasons),fingerprint,compact(snapshot),now,now))
            if not old or old[0] != fingerprint:
                self.event(c, key, '首次盘点' if not old else '状态变化', STATES[state] + '：' + '；'.join(reasons))
        return key

    def series_for(self, item):
        sid = str(item.get('SeriesId') or '')
        if item.get('Type') != 'Episode' or not sid:
            return None
        # No per-episode network fanout: the Series pass precedes Episodes.
        with self.db() as c:
            row = c.execute("SELECT snapshot FROM observations WHERE server=? AND item_id=? AND kind='Series' AND state!='removed' ORDER BY checked_at DESC LIMIT 1", (self._server,sid)).fetchone()
        if row:
            return json.loads(row[0])
        return None

    def check_one(self, key):
        row = self.record(key)
        if row['server'] != self._server:
            raise AuditError('记录属于另一台 Emby，未执行')
        item = self.client.item(row['item_id']) if row['item_id'] else self.client.by_path(row['path'],row['library_id'])
        if item is None:
            with self.db() as c:
                c.execute('UPDATE observations SET checked_at=? WHERE key=?',(self.clock(),key))
            return key
        if item.get('Path') != row['path']:
            raise AuditError('条目路径已改变，请等待重新盘点')
        series = self.series_for(item)
        if item.get('Type') == 'Episode' and item.get('SeriesId'):
            series = self.client.item(str(item['SeriesId']))
        return self.observe(item, self.library(row['library_id']), series)

    def enqueue(self, key):
        now = self.clock()
        row = self.record(key)
        if row['server'] != self._server:
            raise AuditError('记录属于另一台 Emby，未执行')
        if not row['item_id'] and row['state']!='unindexed':
            raise AuditError('源文件仍在入库宽限期，请稍后回查')
        if row['state'] in {'mismatch','manual','removed'}:
            raise AuditError('需先在 Emby 核实识别信息，此操作不会强行匹配作品')
        with self.db() as c:
            c.execute('BEGIN IMMEDIATE')
            job = c.execute('SELECT * FROM jobs WHERE key=?', (key,)).fetchone()
            if job and (job['state'] in {'queued','sending','waiting'} or now-job['created'] < RETRY_WINDOW):
                raise AuditError('已有补刮任务或仍在冷却期，请查看处理历史')
            attempts = (job['attempts'] if job else 0) + 1
            c.execute('INSERT OR REPLACE INTO jobs VALUES (?,?,?,?,?,?,?,?)',
                      (key,'queued',now,now,now,now+RETRY_WINDOW,attempts,''))
            self.event(c,key,'补刮排队','管理员提交单项补刮 / 补入库；保留现有资料和图片')
        return {'status': 'queued', 'message': '已排队，等待 Emby 接收及回查'}

    def pending_step(self):
        # Grace-period items need a read even if their DateLastSaved never changes.
        scope, scope_args = self.scope_sql()
        with self.db() as c:
            row=c.execute("SELECT key FROM observations WHERE server=? AND "+scope+" AND state='pending' AND item_id!='' AND checked_at<? ORDER BY checked_at LIMIT 1",
                          [self._server]+scope_args+[self.clock()-60]).fetchone()
        if row:
            try:
                self.check_one(row['key'])
            except AuditError as e:
                with self.db() as c:
                    c.execute("UPDATE observations SET state='error',reasons=?,checked_at=? WHERE key=?",(compact([str(e)]),self.clock(),row['key']))
                    self.event(c,row['key'],'回查失败',str(e))

    def job_step(self):
        now = self.clock()
        with self.db() as c:
            job = c.execute('''SELECT j.*,o.library_id FROM jobs j JOIN observations o ON o.key=j.key
                WHERE o.server=? AND j.state IN ('queued','sending','waiting') AND j.next_check<=?
                ORDER BY j.next_check LIMIT 1''', (self._server,now)).fetchone()
        if not job:
            return
        job = dict(job); key=job['key']
        if job['library_id'] not in {str(x['id']) for x in self.visible_libraries()}:
            with self.db() as c:
                c.execute("UPDATE jobs SET state='cancelled',updated=?,error=? WHERE key=? AND attempts=? AND state=?",
                          (now,'媒体库已排除，停止后续补刮与回查',key,job['attempts'],job['state']))
            return
        try:
            if job['state'] == 'queued':
                self.check_one(key)
                row = self.record(key)
                if row['state'] in {'mismatch','manual','removed'}:
                    raise AuditError('回查发现识别或路径异常，未提交补刮')
                if row['state'] == 'ok':
                    with self.db() as c:
                        c.execute("UPDATE jobs SET state='done',updated=? WHERE key=? AND state='queued' AND attempts=?",(now,key,job['attempts']))
                        self.event(c,key,'无需补刮','回查资料已齐全，未向 Emby 提交刷新')
                    return
                if not row['item_id']:
                    library=self.library(row['library_id'])
                    if (not normal_library(library) or not in_roots(row['path'],library.get('Locations',[]))
                            or not row['path'].lower().endswith('.strm')):
                        raise AuditError('源 STRM 路径不可确认，未提交补入库')
                    try:
                        source_exists = confirm_strm(row['path'])
                    except (OSError, ValueError):
                        source_exists = False
                    if not source_exists:
                        raise AuditError('源 STRM 路径不可确认，未提交补入库')
                # Persist BEFORE POST. A crash/timeout here must never replay the POST.
                with self.db() as c:
                    c.execute('BEGIN IMMEDIATE')
                    saved = c.execute("SELECT value FROM meta WHERE key='libraries'").fetchone()
                    allowed = {str(x['id']) for x in json.loads(saved[0]) if x.get('normal') is True} if saved else set()
                    if row['library_id'] not in allowed:
                        raise AuditError('媒体库已排除，未提交补刮')
                    claimed = c.execute("UPDATE jobs SET state='sending',updated=?,next_check=? WHERE key=? AND state='queued' AND attempts=?",(now,now+30,key,job['attempts']))
                    if not claimed.rowcount:
                        return
                try:
                    if row['item_id']:
                        self.client.refresh(row['item_id'])
                    else:
                        self.client.notify_added(row['path'])
                    message = 'Emby 已受理；等待独立回查，尚不能确认完成'
                except AuditError as e:
                    message = str(e) + '；受理结果不明，仅回查，不自动重发'
                with self.db() as c:
                    c.execute("UPDATE jobs SET state='waiting',updated=?,next_check=?,error=? WHERE key=?",(now,now+30,message,key))
                    self.event(c,key,'等待回查',message)
                return
            self.check_one(key)
            row = self.record(key)
            done = row['state'] == 'ok'
            if done or now >= job['deadline']:
                with self.db() as c:
                    c.execute('UPDATE jobs SET state=?,updated=?,error=? WHERE key=?',
                              ('done' if done else 'unresolved',now,'' if done else '回查仍不完整，保留待处理',key))
                    self.event(c,key,'补刮核验通过' if done else '补刮未完成', '；'.join(json.loads(row['reasons'])))
            else:
                with self.db() as c:
                    c.execute("UPDATE jobs SET state='waiting',updated=?,next_check=? WHERE key=?",(now,now+60,key))
        except AuditError as e:
            with self.db() as c:
                end = job['state']=='queued' or now >= job['deadline']
                c.execute('UPDATE jobs SET state=?,updated=?,next_check=?,error=? WHERE key=? AND attempts=? AND state=?',
                          ('error' if end else 'waiting',now,now+60,str(e),key,job['attempts'],job['state']))
                self.event(c,key,'请求失败',str(e))

    def inventory_step(self):
        """One bounded page per turn; persisted cursor survives restart."""
        now = self.clock()
        progress = self.get_meta('inventory:'+self._server, {})
        if not progress or (progress.get('done') and now >= progress.get('next',0)):
            full = not progress or now-progress.get('last_full',0) >= 86400
            progress = {'index':0,'start':0,'began':now,'since':'' if full else iso(max(0,progress.get('watermark',now)-300)),
                        'last_full':now if full else progress.get('last_full',0),'done':False,'watermark':progress.get('watermark',0),'checked':0,'phase':'Series'}
        if progress.get('done'):
            return
        libs = [x for x in self._libraries if normal_library(x)]
        if progress['index'] >= len(libs):
            if not progress['since']:
                scope, scope_args = self.scope_sql()
                with self.db() as c:
                    missing=c.execute("SELECT key FROM observations WHERE server=? AND "+scope+" AND item_id!='' AND checked_at<? AND state!='removed'",[self._server]+scope_args+[progress['began']]).fetchall()
                    for row in missing:
                        c.execute("UPDATE observations SET state='removed',reasons=? WHERE key=?",(compact(['本轮完整盘点未检出；可能移库或正在扫描，保留历史，不执行删除']),row['key']))
                        self.event(c,row['key'],'本轮未检出','保留历史，未删除任何文件或条目')
            progress.update(done=True,next=now+300,watermark=progress['began'])
            self.set_meta('inventory:'+self._server,progress)
            return
        library = libs[progress['index']]
        progress['library'] = library['Name']
        # SortName is stable enough with overlap + daily reconciliation. ID/path upserts are idempotent.
        data = self.client.page(str(library['ItemId']),progress['start'],progress['since'],progress['phase'])
        items = data.get('Items')
        if not isinstance(items,list) or 'TotalRecordCount' not in data:
            raise AuditError('Emby 分页响应不完整')
        # Two passes avoid mistaking episodes without their own TMDB IDs for recognition failures.
        for item in items:
            if (item.get('Type')=='Series') != (progress['phase']=='Series'):
                continue
            self.observe(item,library,self.series_for(item))
        progress['start'] += len(items)
        progress['checked'] += len(items)
        if not items and progress['start'] < int(data['TotalRecordCount']):
            raise AuditError('Emby 分页提前返回空页，保留检查点')
        if progress['start'] >= int(data['TotalRecordCount']):
            progress['start']=0
            if progress['phase']=='Series':
                progress['phase']='Other'
            else:
                progress['index']+=1;progress['phase']='Series'
        self.set_meta('inventory:'+self._server,progress)

    def file_entries(self):
        for library in self._libraries:
            if not normal_library(library):
                continue
            for root in library.get('Locations',[]):
                if not root.startswith(NORMAL_ROOT):
                    continue
                try:
                    for entry in source_walk(root):
                        yield library, entry
                except (OSError, ValueError):
                    raise AuditError('CMS 本地目录不可核验：' + root) from None

    def files_step(self):
        """Stat local CMS output only; never reads STRM URLs or cloud media."""
        now = self.clock()
        inv = self.get_meta('inventory:'+self._server,{})
        if not inv.get('watermark'):
            return
        state = self.get_meta('files:'+self._server,{})
        if self._files is None:
            if now < state.get('next',0):
                return
            self._files=iter(self.file_entries());state={'count':0,'began':now,'done':False}
        for _ in range(PAGE_SIZE):
            try:
                library,entry=next(self._files)
            except StopIteration:
                self._files=None;state.update(done=True,next=now+21600)
                break
            if entry is None:
                continue
            path,modified=entry
            key=hashlib.sha256((self._server+'\0'+path).encode()).hexdigest()
            state['count']+=1
            with self.db() as c:
                row=c.execute('SELECT item_id,state FROM observations WHERE key=?',(key,)).fetchone()
                if row and row['item_id'] and row['state']!='removed':
                    c.execute('UPDATE observations SET source_seen=? WHERE key=?',(now,key))
                    continue
            status='pending' if now-modified<GRACE else 'unindexed'
            reasons=['CMS 本地 STRM 存在，Emby 当前盘点尚无对应条目；未验证播放']
            with self.db() as c:
                c.execute('''INSERT INTO observations
                    (key,server,library_id,library_name,path,name,kind,state,reasons,fingerprint,snapshot,first_seen,checked_at,source_seen)
                    VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(key) DO UPDATE SET
                    item_id='',state=excluded.state,checked_at=excluded.checked_at,source_seen=excluded.source_seen''',
                    (key,self._server,str(library['ItemId']),library['Name'],path,Path(path).stem,'STRM',status,compact(reasons),'','{}',now,now,now))
                if not row:
                    self.event(c,key,'源文件盘点','发现尚未入库的 CMS STRM；未发起扫描')
        self.set_meta('files:'+self._server,state)

    def run_forever(self):
        # A single monitor across web workers; no simultaneous duplicate refresh submission.
        with open(self.database+'.lock','a') as lock:
            try:
                fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError:
                return
            last_setup=0
            while not self.stop_event.wait(3):
                try:
                    if self.clock()-last_setup>300 or not self._server:
                        self.setup();last_setup=self.clock()
                    self.job_step()
                    self.pending_step()
                    self.inventory_step()
                    self.files_step()
                    self.set_meta('heartbeat',self.clock())
                    self.set_meta('connection_error','')
                except AuditError as e:
                    self.set_meta('connection_error',str(e))
                    self._files=None
                    self.stop_event.wait(30)
                except Exception:
                    self.set_meta('connection_error','核验任务异常，检查点已保留；请查看服务日志')
                    self.stop_event.wait(30)

    def listing(self, library='', state='', query='', page=1):
        server=self.get_meta('server','')
        scope, scope_args = self.scope_sql('o')
        where=['o.server=?',scope];args=[server]+scope_args
        if library:
            where.append('o.library_id=?');args.append(library)
        if state=='working':
            where.append("j.state IN ('queued','sending','waiting')")
        elif state=='error':
            where.append("(o.state='error' OR j.state='error')")
        elif state:
            where.append('o.state=?');args.append(state)
        if query:
            where.append('(o.name LIKE ? ESCAPE \'\\\' OR o.path LIKE ? ESCAPE \'\\\')')
            escaped=query.replace('\\','\\\\').replace('%','\\%').replace('_','\\_')
            args.extend(['%'+escaped+'%']*2)
        clause=' AND '.join(where)
        source='observations o LEFT JOIN jobs j ON j.key=o.key'
        with self.db() as c:
            count=c.execute('SELECT count(*) FROM '+source+' WHERE '+clause,args).fetchone()[0]
            rows=[dict(x) for x in c.execute('''SELECT o.*,j.state AS job_state,j.attempts,j.error AS job_error
                FROM '''+source+' WHERE '+clause+' ORDER BY o.checked_at DESC,o.key LIMIT 50 OFFSET ?',args+[(page-1)*50])]
            counts=dict(c.execute('SELECT state,count(*) FROM observations o WHERE o.server=? AND '+scope+' GROUP BY state',[server]+scope_args))
        for r in rows:
            r['reasons']=json.loads(r['reasons']);r.pop('snapshot');r.pop('fingerprint')
        return {'items':rows,'total':count,'page':page,'counts':counts,'states':STATES,
                'libraries':self.visible_libraries(),'inventory':self.get_meta('inventory:'+server,{}),
                'files':self.get_meta('files:'+server,{}),'heartbeat':self.get_meta('heartbeat',0),
                'error':self.get_meta('connection_error','')}

    def detail(self,key):
        row=self.record(key)
        with self.db() as c:
            events=[dict(r) for r in c.execute('SELECT at,event,detail FROM events WHERE key=? ORDER BY id DESC LIMIT 100',(key,))]
        return {'item':row,'events':events}
