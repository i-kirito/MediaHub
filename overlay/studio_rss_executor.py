"""Persistent Studio RSS execution: TMDB priority, recent-resource fallback.

Only the official HDHive queue and FCloudPan publisher perform writes. No MP.
"""
from __future__ import annotations
import asyncio
import contextlib
import datetime as dt
import fcntl
from email.utils import parsedate_to_datetime
import hashlib
import json
import logging
import re
import sqlite3
import time
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode, urlparse
from urllib.request import Request as URLRequest
from zoneinfo import ZoneInfo
from .telegram_forward_source import DEFAULT_CHANNEL_TEXT, normalize_channels

log = logging.getLogger(__name__)
ZONE = ZoneInfo('Asia/Shanghai')
TERMINAL = {'published', 'duplicate', 'skipped', 'failed', 'review'}
ACTIVE = {'queued', 'running', 'stopping', 'blocked'}
VIDEO = {'.mkv', '.mp4', '.avi', '.ts', '.m2ts', '.mov', '.wmv', '.webm', '.iso'}


def truth(value):
    return value in (True, 1, '1', 'true', 'on')


def canonical_share_url(value):
    """Compare the complete 115 share URL, including its access code."""
    return str(value or '').split('#', 1)[0].strip().rstrip('/')


def settings(raw):
    def integer(key, default, lo, hi):
        try: n = int(raw.get(key, default))
        except (ValueError, TypeError): raise ValueError(key + ' 必须是整数')
        if not lo <= n <= hi: raise ValueError(key + f' 必须介于 {lo}–{hi}')
        return n
    clock = str(raw.get('rss_schedule_time') or '09:00')
    if not re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d', clock): raise ValueError('每日执行时间格式必须是 HH:MM')
    channels = normalize_channels(raw.get('rss_telegram_channels', DEFAULT_CHANNEL_TEXT))
    telegram = truth(raw.get('rss_telegram_enabled', True))
    if telegram and not channels:
        raise ValueError('启用 Telegram 来源前请填写至少一个公开频道')
    value = raw.get('rss_telegram_limit', 20)
    if isinstance(value, bool) or not re.fullmatch(r'[0-9]+', str(value)):
        raise ValueError('单频道读取数量必须是 1–100 的整数')
    return {'telegram': telegram, 'telegram_channels': channels,
            'telegram_limit': integer('rss_telegram_limit', 20, 1, 100),
            'telegram_poll_interval': integer('rss_telegram_poll_interval', 60, 30, 3600),
            'tmdb': truth(raw.get('rss_tmdb_trending')), 'recent': truth(raw.get('rss_new_resources')),
            'automatic': truth(raw.get('auto_publish')), 'time': clock,
            'daily_limit': integer('rss_daily_limit', 10, 1, 100),
            'points_limit': integer('rss_unlock_points_limit', 0, 0, 100),
            'price': integer('default_price_points', 10, 0, 100),
            'include': str(raw.get('rss_include_keywords') or ''),
            'exclude': str(raw.get('rss_exclude_keywords') or '')}


def sources_enabled(config):
    return bool(config.get('tmdb') or config.get('recent'))


def feed_items(body, source):
    if len(body) > 4_000_000 or b'<!DOCTYPE' in body.upper() or b'<!ENTITY' in body.upper():
        raise ValueError('RSS 内容无效')
    tree = ET.fromstring(body)
    out, seen = [], set()
    for node in tree.findall('./channel/item')[:100]:
        title, link = (node.findtext('title') or '').strip(), (node.findtext('link') or '').strip()
        guid = (node.findtext('guid') or link).strip()
        u = urlparse(link)
        if not guid or guid in seen or not title or u.scheme != 'https' or u.hostname not in {'re0.me', 'www.re0.me', 'www.themoviedb.org', 'www.tmdb.org', 'themoviedb.org'}:
            continue
        seen.add(guid)
        try: published_at=parsedate_to_datetime(node.findtext('pubDate') or '').timestamp()
        except (ValueError,TypeError): published_at=0
        item = {'source': source, 'guid': guid, 'published_at':published_at, 'title': re.sub(r'^#\d+\s*', '', title), 'link': link}
        match = re.search(r'/resource/(?:115/)?([A-Za-z0-9_-]+)$', u.path)
        if match: item['slug'] = match.group(1)
        match = re.search(r'(movie|tv)[/:](\d+)', guid + ' ' + link)
        if match: item.update(media_type=match.group(1), tmdb_id=int(match.group(2)))
        out.append(item)
    return out


class Store:
    def __init__(self, path):
        self.path = str(path)
        with self.db() as c:
            c.executescript('''CREATE TABLE IF NOT EXISTS studio_rss_runs (
              id TEXT PRIMARY KEY, day TEXT NOT NULL, trigger TEXT, status TEXT,
              limit_n INTEGER, config TEXT, feeds_loaded INTEGER DEFAULT 0,
              stop_requested INTEGER DEFAULT 0, message TEXT DEFAULT '',
              created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT DEFAULT CURRENT_TIMESTAMP);
            CREATE TABLE IF NOT EXISTS studio_rss_items (
              run_id TEXT, item_key TEXT, rank INTEGER, source TEXT, title TEXT,
              stage TEXT DEFAULT 'pending', data TEXT, message TEXT DEFAULT '',
              remote_id TEXT, resource_url TEXT, updated_at TEXT DEFAULT CURRENT_TIMESTAMP,
              PRIMARY KEY(run_id,item_key));
            CREATE TABLE IF NOT EXISTS studio_rss_schedule (day TEXT PRIMARY KEY, run_id TEXT);
            CREATE INDEX IF NOT EXISTS studio_rss_media ON studio_rss_items(remote_id,stage);
            ''')
            if c.execute('SELECT count(*) FROM studio_rss_schedule').fetchone()[0] == 0:
                c.execute('INSERT INTO studio_rss_schedule(day,run_id) VALUES(?,?)',(dt.datetime.now(ZONE).date().isoformat(),'installed'))
    @contextlib.contextmanager
    def db(self):
        c = sqlite3.connect(self.path, timeout=30); c.row_factory = sqlite3.Row
        try:
            with c: yield c
        finally: c.close()
    def successes(self, day):
        with self.db() as c:
            return c.execute("SELECT count(*) FROM studio_rss_items i JOIN studio_rss_runs r ON r.id=i.run_id WHERE r.day=? AND i.stage='published'", (day,)).fetchone()[0]
    def start(self, config, limit=None, trigger='manual', now=None):
        now = now or dt.datetime.now(ZONE); day = now.date().isoformat()
        limit = config['daily_limit'] if limit is None else int(limit)
        if not 1 <= limit <= 100: raise ValueError('执行数量必须介于 1–100')
        if not config['automatic']: raise ValueError('请先启用自动发布')
        if not sources_enabled(config): raise ValueError('请启用至少一个影巢 RSS 分类；Telegram 已改为独立持续监控')
        with self.db() as c:
            c.execute('BEGIN IMMEDIATE')
            old = c.execute("SELECT id,status FROM studio_rss_runs WHERE status IN ('queued','running','stopping','blocked') ORDER BY created_at LIMIT 1").fetchone()
            if old:
                if old['status']=='blocked': raise ValueError('上次写入结果待核验，已暂停重复执行')
                return old['id']
            used = c.execute("SELECT count(*) FROM studio_rss_items i JOIN studio_rss_runs r ON r.id=i.run_id WHERE r.day=? AND i.stage='published'",(day,)).fetchone()[0]
            budget = min(limit, config['daily_limit'] - used)
            if budget <= 0: raise ValueError('今日已达到发布上限')
            run = uuid.uuid4().hex
            if trigger == 'daily':
                row = c.execute('SELECT run_id FROM studio_rss_schedule WHERE day=?',(day,)).fetchone()
                if row: return row['run_id']
            c.execute('INSERT INTO studio_rss_runs(id,day,trigger,status,limit_n,config) VALUES(?,?,?,?,?,?)',
                      (run,day,trigger,'queued',budget,json.dumps(config)))
            c.execute('INSERT OR IGNORE INTO studio_rss_schedule(day,run_id) VALUES(?,?)',(day,run))
            return run
    def run(self, rid):
        with self.db() as c:
            r=c.execute('SELECT * FROM studio_rss_runs WHERE id=?',(rid,)).fetchone()
            return dict(r) if r else None
    def set_run(self,rid,status=None,message=None,loaded=None):
        with self.db() as c:
            if status is not None: c.execute('UPDATE studio_rss_runs SET status=? WHERE id=?',(status,rid))
            if message is not None: c.execute('UPDATE studio_rss_runs SET message=? WHERE id=?',(message,rid))
            if loaded is not None: c.execute('UPDATE studio_rss_runs SET feeds_loaded=? WHERE id=?',(loaded,rid))
            c.execute('UPDATE studio_rss_runs SET updated_at=CURRENT_TIMESTAMP WHERE id=?',(rid,))
    def add(self,rid,item,rank):
        key=item['source']+':'+item['guid']
        with self.db() as c:
            c.execute('INSERT OR IGNORE INTO studio_rss_items(run_id,item_key,rank,source,title,data) VALUES(?,?,?,?,?,?)',
                      (rid,key,rank,item['source'],item['title'],json.dumps(item,ensure_ascii=False)))
    def update(self,rid,key,stage,data,message='',remote_id=None,resource_url=None):
        with self.db() as c:
            c.execute('UPDATE studio_rss_items SET stage=?,data=?,message=?,remote_id=coalesce(?,remote_id),resource_url=coalesce(?,resource_url),updated_at=CURRENT_TIMESTAMP WHERE run_id=? AND item_key=?',
                      (stage,json.dumps(data,ensure_ascii=False),message,remote_id,resource_url,rid,key))
    def items(self,rid):
        with self.db() as c: return [dict(r) for r in c.execute('SELECT * FROM studio_rss_items WHERE run_id=? ORDER BY rank',(rid,))]
    def published_media(self,kind,tid):
        with self.db() as c:
            for r in c.execute("SELECT data FROM studio_rss_items WHERE stage='published'"):
                d=json.loads(r[0]); m=d.get('media',{})
                if m.get('media_type')==kind and m.get('tmdb_id')==tid: return True
        return False
    def published_share_matches(self, share_url):
        target = canonical_share_url(share_url)
        if not target:
            return False
        with self.db() as c:
            for (raw,) in c.execute("SELECT data FROM studio_rss_items WHERE stage='published'"):
                try: data=json.loads(raw or '{}')
                except (TypeError, json.JSONDecodeError): continue
                transfer=data.get('transfer') or {}
                if canonical_share_url(transfer.get('full_url') or transfer.get('url')) == target:
                    return True
        return False
    def snapshot(self):
        with self.db() as c: runs=[dict(r) for r in c.execute('SELECT * FROM studio_rss_runs ORDER BY created_at DESC,rowid DESC LIMIT 10')]
        for r in runs:
            rows=self.items(r['id']); r.pop('config',None)
            r['published']=sum(x['stage']=='published' for x in rows)
            r['processed']=sum(x['stage'] in TERMINAL for x in rows)
            r['items']=[dict({k:x[k] for k in ['title','source','stage','message','remote_id','resource_url']}, channel=json.loads(x['data']).get('channel','')) for x in rows if x['stage']!='pending']
        return runs


class OfficialAdapter:
    def __init__(self, publisher): self.publisher=publisher
    def hdhive(self):
        from app.plugins import get_plugin
        h=get_plugin('hdhive')
        if h is None or not h.is_available(): raise ValueError('官方影巢插件未启用或不可用')
        return h
    def log(self,text,level='info'):
        log.log(logging.WARNING if level=='warning' else logging.INFO,'[STUDIO-RSS] %s',text)
        from app.plugins import get_plugin
        for p in [self.publisher,get_plugin('fcloudpan')]:
            if p:
                try: p.log(text,level=level,notify=False)
                except Exception: pass
    async def fetch(self,url,token=None):
        def read():
            from .request_quick_import_patch import _project_urlopen
            headers={'User-Agent':'Mozilla/5.0 EmbyPulse-Studio/1.0','Accept':'application/json, application/rss+xml'}
            if token: headers['Authorization']='Bearer '+token
            with _project_urlopen(URLRequest(url,headers=headers),timeout=25) as r:
                return r.read(4_000_001)
        for attempt in range(2):
            try: return await asyncio.to_thread(read)
            except HTTPError as e:
                if e.code not in {429,502,503,504} or attempt: raise ValueError('读取失败 HTTP '+str(e.code)) from None
                await asyncio.sleep(1)
        raise ValueError('读取失败')
    async def feeds(self,config):
        items=[]
        feeds=[]
        if config['tmdb']:
            feeds += [('tmdb_movie','tmdb-trending?media_type=movie&time_window=week&limit=20'),('tmdb_tv','tmdb-trending?media_type=tv&time_window=week&limit=20')]
        if config['recent']:
            feeds += [('recent','site-recent-updated?website=115'),('recent','site-recent-updated?website=115&media_type=movie'),('recent','site-recent-updated?website=115&media_type=tv')]
        for source,path in feeds:
            try:
                found=feed_items(await self.fetch('https://re0.me/api/public/rss/'+path),source)
                items.extend(found); self.log(f'{source} 拉取 {len(found)} 条')
            except Exception as e: self.log(f'{source} 拉取失败：{e}；继续处理后续分类','warning')
        latest={x['guid']:x for x in items if x['source']=='recent'}
        fallback = list(latest.values())
        return [x for x in items if x['source'] != 'recent'] + sorted(fallback, key=lambda x: x.get('published_at', 0), reverse=True)
    async def telegram_candidates(self, channel, limit):
        from app.core.config import cfg
        from .telegram_forward_source import read_channel
        return await read_channel(channel, limit, proxy=str(cfg.get('proxy_url') or '').strip())
    async def quote(self,slug):
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}',slug): raise ValueError('资源标识无效')
        h=self.hdhive(); a=h.store.get_account(account_id=None,public=False)
        if not a: raise ValueError('官方影巢主账号未绑定')
        r=await asyncio.to_thread(h._request_with_refresh,'GET','/shares/'+slug,account_id=a['id'])
        q=r.get('data') or {}
        if not isinstance(q,dict) or not q.get('media'): raise ValueError('RE0 详情未提供影视身份')
        return q
    async def media_info(self,kind,tid):
        from app.core.config import cfg
        if kind not in {'movie','tv'} or not str(tid).isdigit() or int(tid)<=0: raise ValueError('TMDB 身份未唯一确定')
        key=cfg.get('tmdb_api_key')
        if not key: raise ValueError('未配置 TMDB API Key')
        d=json.loads(await self.fetch(f'https://api.themoviedb.org/3/{kind}/{int(tid)}?'+urlencode({'language':'zh-CN','api_key':key})))
        if int(d.get('id',0))!=int(tid): raise ValueError('TMDB 身份核验失败')
        return {'media_type':kind,'tmdb_id':int(tid),'title':d.get('title') or d.get('name'), 'overview':d.get('overview') or '',
                'year':str(d.get('release_date') or d.get('first_air_date') or '')[:4]}
    async def resolve(self,item):
        if item.get('source') == 'telegram':
            from .telegram_tmdb_matcher import TelegramTMDBMatcher, MISSING_ID
            reason = item.get('review_reason')
            if item.get('identity_status') == 'ambiguous' or reason not in (None, '', MISSING_ID):
                raise ValueError(reason or '消息存在多个影视身份，需人工确认')
            if item.get('tmdb_id'):
                return dict(item, media=await self.media_info(item.get('media_type'), item.get('tmdb_id')))
            if not getattr(self, '_telegram_name_matcher', None):
                self._telegram_name_matcher = TelegramTMDBMatcher(self)
            matched = await self._telegram_name_matcher.match(item)
            resolved = dict(item, **matched, identity_status='resolved')
            resolved.pop('review_reason', None)
            return resolved
        slug=item.get('slug')
        if slug:
            q=await self.quote(slug); identity=q['media']
            kind,tid=identity.get('type'),identity.get('tmdb_id')
        else:
            kind,tid=item.get('media_type'),item.get('tmdb_id')
            if not tid: raise ValueError('RSS 未提供唯一 TMDB ID')
            # Check availability before any unlock. Selection is deterministic.
            h=self.hdhive()
            r=await asyncio.to_thread(h._search_by_tmdb,tid,kind,1,100)
            resources=r.get('data') or []
            if not isinstance(resources,list) or not resources: raise ValueError('热门影视没有 115 资源')
            resources.sort(key=lambda q:(float(q.get('actual_unlock_points',q.get('unlock_points',99999)) or 0),str(q.get('slug') or '')))
            slug=resources[0].get('slug'); q=await self.quote(slug)
            if str(q['media'].get('tmdb_id'))!=str(tid) or q['media'].get('type')!=kind: raise ValueError('资源与热门影视身份不一致')
        if q.get('pan_type')!='115': raise ValueError('资源不是 115 分享')
        return dict(item,slug=slug,quote=q,media=await self.media_info(kind,tid))
    async def duplicate(self,media):
        # A TMDB match alone is never a duplicate: the same title may have
        # several independent 115 shares. The publish API performs its own
        # exact share URL uniqueness check after the unlocked URL is known.
        return False
    async def preview(self,data,config):
        if data.get('source') == 'telegram':
            # Telegram sources forward the existing public URL, without an
            # HDHive unlock or a claim that a 115 transfer/file preview happened.
            self.publisher.build_publish_payload(dict(data['media'],
                parsed=data['parsed'], resource_name=data['resource_name'],
                share_url=data['share_url'], access_code=data.get('access_code'),
                price_points=config['price']))
            return data
        q=data['quote']
        points=q.get('actual_unlock_points')
        if q.get('is_unlocked') or q.get('is_free_for_user'): points=0
        if points is None: points=q.get('unlock_points')
        if points is None or int(points)>config['points_limit']: raise ValueError('资源解锁费用超过订阅上限或无法确认')
        h=self.hdhive(); a=h.store.get_account(account_id=None,public=False)
        r=await asyncio.to_thread(h._request_with_refresh,'GET','/resources/file-list/'+data['slug'],account_id=a['id'])
        preview=r.get('data') or {}; files=preview.get('files') or []
        if preview.get('resource_validate_status')=='invalid' or preview.get('share_state') not in (None,1,'1'): raise ValueError('源分享已失效')
        videos=[f for f in files if Path(str(f.get('name') or '')).suffix.lower() in VIDEO]
        if not videos: raise ValueError('分享文件预览中没有可验证的视频')
        for f in videos:
            ids=re.findall(r'tmdb(?:id)?[-= ](\d+)',str(f.get('path') or ''),re.I)
            if ids and any(int(x)!=data['media']['tmdb_id'] for x in ids): raise ValueError('文件 TMDB 标识与影视不一致')
        from .re0_to_fcloudpan_plugin import ResourceParser
        name=Path(videos[0]['name']).stem if len(videos)==1 else str(preview.get('share_title') or q.get('title'))
        parsed=ResourceParser.parse(videos[0]['name'])
        if not parsed.get('resolution'): parsed['resolution']=' / '.join(q.get('video_resolution') or [])
        if not parsed.get('source'): parsed['source']=' / '.join(q.get('source') or [])
        parsed['lang']=list(dict.fromkeys((q.get('subtitle_language') or [])+(q.get('subtitle_type') or [])+parsed.get('lang',[])))
        # A complete provider file preview supplies actual bytes; do not sum partial lists.
        if int(preview.get('file_count',len(files)))==len(files) and all(isinstance(f.get('size'),(int,float)) for f in files):
            parsed['size_gb']=f"{sum(f['size'] for f in files)/1024**3:.2f}"
        data.update(resource_name=name,parsed=parsed,preview_count=len(videos)); return data
    async def enqueue(self,data,rid,item_key):
        h=self.hdhive()
        # Recover a queue handoff even if the service stopped between enqueue and checkpoint.
        from app.core.config import SYSTEM_DB_PATH
        with sqlite3.connect(SYSTEM_DB_PATH) as c:
            rows=c.execute("SELECT id,request_data FROM hdhive_unlock_jobs WHERE origin='studio_rss' AND slug=? ORDER BY id DESC",(data['slug'],)).fetchall()
            for jid,raw in rows:
                if json.loads(raw or '{}').get('rss_item_key')==item_key: return jid
        from app.plugins import get_plugin
        cloud=get_plugin('cloud115')
        if cloud is None or not cloud.enabled: raise ValueError('115 转存插件未启用')
        from .hdhive_transfer_folders import resolve_hdhive_category_folder
        folder_info=await resolve_hdhive_category_folder(
            data.get('media',{}).get('media_type') or data.get('media_type'))
        folder=str(folder_info.get('folder_id') or '').strip()
        if not folder: raise ValueError('未解析到 115 转存目录')
        q=data['quote']; h._remember_resource_quotes([q])
        r=await asyncio.to_thread(h.enqueue_unlock,data['slug'],origin='studio_rss',title=data['media']['title'],
                    resource_quote=q,folder_id=folder,request_data={'rss_run_id':rid,'rss_item_key':item_key})
        if r.get('status')!='queued': raise ValueError(r.get('message') or '加入官方队列失败')
        return r['data']['job_id']
    async def transferred(self,jid):
        h=self.hdhive()
        for _ in range(240):
            job=await asyncio.to_thread(h.store.get_unlock_job,int(jid))
            if job and job['status'] in {'success','failed'}:
                d=job.get('result_data') or {}
                if isinstance(d,str): d=json.loads(d)
                if job['status']!='success' or d.get('transfer',{}).get('status')!='success':
                    raise ValueError('官方转存未确认成功：'+str(job.get('error_message') or d.get('transfer',{}).get('message') or job['status'])[:150])
                return d
            await asyncio.sleep(3)
        raise TimeoutError('官方解锁转存仍在队列中，稍后自动续接')
    async def publish(self,data):
        result=data['transfer']; m=data['media']
        # Only a synopsis is accepted here, never RSS/source descriptions.
        return await self.publisher.publish_to_fcloudpan(dict(m,parsed=data['parsed'],resource_name=data['resource_name'],
            share_url=result.get('full_url') or result.get('url'),access_code=result.get('access_code'),price_points=data['price']))


class Executor:
    def __init__(self,store,adapter): self.store=store; self.adapter=adapter
    async def execute(self,rid):
        lock=open(self.store.path+'.studio-rss.lock','a')
        try:
            try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError: return
            run=self.store.run(rid)
            if not run or run['status'] not in {'queued','running','stopping'}: return
            self.store.set_run(rid,'running'); config=json.loads(run['config'])
            if not run['feeds_loaded']:
                candidates=await self.adapter.feeds(config)
                for rank,item in enumerate(candidates): self.store.add(rid,item,rank)
                self.store.set_run(rid,loaded=1)
            for row in self.store.items(rid):
                done=sum(x['stage']=='published' for x in self.store.items(rid))
                if done>=run['limit_n'] or self.store.successes(run['day'])>=config['daily_limit']: break
                if self.store.run(rid)['stop_requested'] or (hasattr(self.adapter,'publisher') and not self.adapter.publisher.enabled):
                    self.store.set_run(rid,'cancelled','已停止，保留已完成结果'); return
                if row['stage'] in TERMINAL: continue
                d=json.loads(row['data']); key=row['item_key']; stage=row['stage']; recovering=stage=='publishing'
                try:
                    if stage=='pending':
                        include=[x.strip().casefold() for x in re.split(r'[,，\n]',config.get('include','')) if x.strip()]
                        exclude=[x.strip().casefold() for x in re.split(r'[,，\n]',config.get('exclude','')) if x.strip()]
                        title=row['title'].casefold()
                        if (include and not any(x in title for x in include)) or any(x in title for x in exclude):
                            self.store.update(rid,key,'skipped',d,'未命中关键词规则'); continue
                        d=await self.adapter.resolve(d)
                        d=await self.adapter.preview(d,config); d['price']=config['price']
                        self.store.update(rid,key,'prepared',d,'TMDB 身份与频道分享格式已核验（未转存）' if d.get('source') == 'telegram' else '身份、查重和文件预览已通过'); stage='prepared'
                    if stage=='prepared':
                        if d.get('source') == 'telegram':
                            d['transfer'] = {'full_url': d['share_url'], 'access_code': d.get('access_code', '')}
                            self.store.update(rid,key,'ready',d,'使用频道原分享链接，未执行解锁或转存'); stage='ready'
                        else:
                            d['job_id']=await self.adapter.enqueue(d,rid,key)
                            self.store.update(rid,key,'transferring',d,'等待官方影巢解锁和 115 转存'); stage='transferring'
                    if stage=='transferring':
                        d['transfer']=await self.adapter.transferred(d['job_id'])
                        self.store.update(rid,key,'ready',d,'官方 115 转存已确认'); stage='ready'
                    if stage=='publishing':
                        # Publisher's durable ledger returns a previously confirmed ID,
                        # or blocks an unknown result. Never retry an uncertain write.
                        result=await self.adapter.publish(d)
                    else:
                        share_url=(d.get('transfer') or {}).get('full_url') or (d.get('transfer') or {}).get('url')
                        if self.store.published_share_matches(share_url):
                            self.store.update(rid,key,'duplicate',d,'同一分享链接已发布，不占额度'); continue
                        if self.store.run(rid)['stop_requested']:
                            self.store.set_run(rid,'cancelled','已停止，尚未发布的处理结果保留'); return
                        self.store.update(rid,key,'publishing',d,'已提交发布，等待 FCloudPan 确认')
                        stage='publishing'; result=await self.adapter.publish(d)
                    if result.get('already_published') and not recovering:
                        self.store.update(rid,key,'duplicate',d,'插件已发布过该分享，不占额度'); continue
                    if result.get('success') and result.get('resource_id'):
                        self.store.update(rid,key,'published',d,'FCloudPan 已确认发布',result['resource_id'],result.get('resource_url'))
                        self.adapter.log('RSS 发布成功：'+d['media']['title'])
                    elif '尚待确认' in str(result.get('message')) or '未确认' in str(result.get('message')) or int(result.get('http_status',0))>=500 or result.get('success'):
                        self.store.update(rid,key,'unknown',d,result.get('message') or '发布结果缺少资源 ID')
                        self.store.set_run(rid,'blocked','发布结果待核验，已暂停以免超出额度或重复发布'); return
                    else: raise ValueError(result.get('message') or 'FCloudPan 发布失败')
                except TimeoutError:
                    self.store.set_run(rid,'queued','官方任务仍在执行，将自动续接'); return
                except asyncio.CancelledError: raise
                except Exception as e:
                    # Local exceptions after sending a write cannot prove failure.
                    if stage=='publishing' and not isinstance(e,ValueError):
                        self.store.update(rid,key,'unknown',d,type(e).__name__)
                        self.store.set_run(rid,'blocked','发布结果异常，等待核验'); return
                    message=str(e)[:240] if isinstance(e,ValueError) else type(e).__name__
                    if isinstance(e, ValueError) and any(token in message.casefold() for token in ('已存在', '重复', 'duplicate', 'already')):
                        self.store.update(rid,key,'duplicate',d,'FCloudPan 判定同一分享链接已存在'); continue
                    self.store.update(rid,key,'review' if stage=='pending' else 'failed',d,message)
                    self.adapter.log('RSS 跳过 '+row['title']+'：'+message,'warning')
            n=sum(x['stage']=='published' for x in self.store.items(rid))
            self.store.set_run(rid,'completed' if n>=run['limit_n'] else 'exhausted',f'已发布 {n}/{run["limit_n"]} 条'+('；可用候选已处理完' if n<run['limit_n'] else ''))
        finally:
            fcntl.flock(lock,fcntl.LOCK_UN); lock.close()


def install(app,publisher):
    from app.core.config import SYSTEM_DB_PATH
    from fastapi import APIRouter,Depends,HTTPException
    from app.core.deps import require_admin
    if getattr(app.state,'studio_rss_executor',None): return
    store=Store(SYSTEM_DB_PATH); adapter=OfficialAdapter(publisher); executor=Executor(store,adapter)
    app.state.studio_rss_executor=executor
    router=APIRouter(prefix='/api/plugins/re0-forwarder/rss',dependencies=[Depends(require_admin)])
    @router.post('/run')
    async def run_once(data:dict):
        try:
            if not publisher.enabled: raise ValueError('Studio 转发插件未启用')
            cfg=settings(publisher._get_config()); rid=store.start(cfg,data.get('limit'))
            return {'status':'success','run_id':rid,'message':'已加入来源订阅发布队列'}
        except (ValueError,TypeError) as e: raise HTTPException(400,str(e))
    @router.get('/runs')
    def runs(): return {'status':'success','data':store.snapshot()}
    @router.post('/stop')
    def stop(data:dict):
        with store.db() as c: c.execute("UPDATE studio_rss_runs SET stop_requested=1 WHERE id=? AND status IN ('queued','running','stopping')",(str(data.get('run_id')),))
        return {'status':'success'}
    @router.post('/telegram/preview')
    async def telegram_preview(data: dict):
        # Read-only: no settings changes, unlock, transfer, or publication.
        try:
            channels = normalize_channels(data.get('channels', ''))
            if not channels:
                raise ValueError('请先填写至少一个 Telegram 公开频道')
            value = data.get('limit', 20)
            if isinstance(value, bool) or not re.fullmatch(r'[0-9]+', str(value)):
                raise ValueError('单频道读取数量必须是 1–100 的整数')
            limit = int(value)
            if not 1 <= limit <= 100:
                raise ValueError('单频道读取数量必须是 1–100 的整数')
        except (ValueError, TypeError) as exc:
            raise HTTPException(400, str(exc))
        semaphore = asyncio.Semaphore(3)
        async def inspect_channel(channel):
            async with semaphore:
                try:
                    result = await adapter.telegram_candidates(channel, limit)
                    items = result['items']
                    return {'channel': channel, 'ok': True, 'scanned': result['scanned'],
                            'telegraph_pages': result.get('telegraph_pages', 0),
                            'unsupported_messages': result.get('unsupported_messages', 0),
                            'resources': len(items), 'ready': sum(bool(x.get('tmdb_id')) and not x.get('review_reason') for x in items),
                            'searchable': sum(x.get('identity_status') == 'needs_search' for x in items),
                            'review': sum(bool(x.get('review_reason')) and x.get('identity_status') != 'needs_search' for x in items),
                            'examples': [{'title': x['title'], 'message': '将按片名自动搜索 TMDB；尚未核验匹配' if x.get('identity_status') == 'needs_search' else x.get('review_reason') or '含明确 TMDB 身份；正式执行时还会核验'} for x in items[:3]]}
                except Exception as exc:
                    return {'channel': channel, 'ok': False,
                            'message': str(exc)[:240] if isinstance(exc, ValueError) else type(exc).__name__}
        return {'status': 'success', 'data': await asyncio.gather(*(inspect_channel(c) for c in channels))}
    app.include_router(router)
    from .studio_scheduler_runtime import attach
    from .studio_checkin_scheduler import next_time
    scheduler = {'waiting_for': ''}
    async def tick():
        with store.db() as c:
            r=c.execute("SELECT id FROM studio_rss_runs WHERE status IN ('queued','running','stopping') ORDER BY created_at LIMIT 1").fetchone()
        if r:
            await executor.execute(r['id'])
            return
        cfg=settings(publisher._get_config()); now=dt.datetime.now(ZONE)
        if not (publisher.enabled and cfg['automatic'] and sources_enabled(cfg)):return
        with store.db() as c:seen=c.execute('SELECT 1 FROM studio_rss_schedule WHERE day=?',(now.date().isoformat(),)).fetchone()
        if seen or now.strftime('%H:%M')<cfg['time']:return
        try:
            if cfg['tmdb'] or cfg['recent']:
                adapter.hdhive()
        except ValueError as e:
            scheduler['waiting_for']=str(e);return
        scheduler['waiting_for']=''
        rid=store.start(cfg,trigger='daily',now=now)
        adapter.log('定时发布已触发：'+now.date().isoformat()+'，按每日总额度执行')
        await executor.execute(rid)
    worker=attach(app,'studio-rss',tick,15)
    @router.get('/schedule')
    def schedule():
        cfg=settings(publisher._get_config());now=dt.datetime.now(ZONE)
        with store.db() as c:done=c.execute('SELECT run_id FROM studio_rss_schedule WHERE day=?',(now.date().isoformat(),)).fetchone()
        enabled=publisher.enabled and cfg['automatic'] and sources_enabled(cfg)
        return {'status':'success','data':{'enabled':enabled,'time':cfg['time'],'timezone':'Asia/Shanghai',
            'worker':worker.state(),'waiting_for':scheduler['waiting_for'],
            'next_run_at':next_time(cfg['time'],bool(done),now) if enabled else None,
            'published_today':store.successes(now.date().isoformat()),'daily_limit':cfg['daily_limit']}}
    # The schedule route is added after the execution routes were included.
    app.add_api_route('/api/plugins/re0-forwarder/rss/schedule',schedule,methods=['GET'],dependencies=[Depends(require_admin)])
    from .telegram_monitor import install as install_tg
    install_tg(app,publisher)
