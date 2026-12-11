"""Administrator approval for user-provided 115 shares, including single episodes."""
from __future__ import annotations
import asyncio
import contextlib
import fcntl
import json
import re
import sqlite3
from pathlib import PurePosixPath

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel, Field
from app.core.config import SYSTEM_DB_PATH
from app.core.deps import require_admin

ACTIVE = {'queued', 'processing'}
TABLE = 'request_quick_approvals'

@contextlib.contextmanager
def connect(path=SYSTEM_DB_PATH):
    c=sqlite3.connect(path,timeout=20);c.row_factory=sqlite3.Row
    try:
        with c: yield c
    finally: c.close()

def init_db(path=SYSTEM_DB_PATH):
    with connect(path) as c:
        c.execute('''CREATE TABLE IF NOT EXISTS request_quick_approvals (
            id INTEGER PRIMARY KEY, source TEXT UNIQUE NOT NULL,
            event_id INTEGER NOT NULL, tmdb_id INTEGER NOT NULL, season INTEGER NOT NULL,
            status TEXT NOT NULL DEFAULT 'queued', submission TEXT NOT NULL,
            actor_id TEXT, actor_name TEXT, message TEXT DEFAULT '',
            transfer_started INTEGER NOT NULL DEFAULT 0,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT DEFAULT CURRENT_TIMESTAMP)''')

def latest_submission(c,tmdb_id,season):
    return c.execute("SELECT * FROM media_request_events WHERE tmdb_id=? AND season=? AND event_type IN ('submitted','update_submitted','quick_import_requested') ORDER BY id DESC LIMIT 1",(tmdb_id,season)).fetchone()


def exact_submission(c, event_id, tmdb_id=None, season=None, source=None):
    """Load one durable quick-import submission instead of the latest season row."""
    event = c.execute(
        "SELECT * FROM media_request_events WHERE id=? AND event_type='quick_import_requested'",
        (int(event_id),),
    ).fetchone()
    if not event:
        return None
    if tmdb_id is not None and int(event['tmdb_id']) != int(tmdb_id):
        return None
    if season is not None and int(event['season']) != int(season):
        return None
    if source is not None and str(event['source'] or '') != str(source):
        return None
    return event


def source_submission(c, source, tmdb_id, season):
    """Return the submission that owns a multi-season transfer source."""
    return c.execute(
        "SELECT * FROM media_request_events "
        "WHERE tmdb_id=? AND season=? AND source=? AND event_type='quick_import_requested' "
        "ORDER BY id DESC LIMIT 1",
        (int(tmdb_id), int(season), str(source)),
    ).fetchone()


def parse_submission(event, item):
    from .request_quick_import_patch import parse_share
    if not event or event['event_type']!='quick_import_requested' or not str(event['source']).startswith('user_quick_import:'):
        raise ValueError('当前工单没有有效的用户上传分享')
    raw=json.loads(event['details'] or '{}')
    share=parse_share(raw.get('share_url'),raw.get('receive_code') or '')
    kind=str(item['media_type']); scope=raw.get('scope')
    if scope not in ({'movie'} if kind=='movie' else {'season','episode'}): raise ValueError('分享转存范围无效')
    seasons=[0] if kind=='movie' else sorted({int(n) for n in (raw.get('seasons') or [item['season']])})
    if not seasons or (kind=='tv' and any(n<1 or n>100 for n in seasons)): raise ValueError('季数无效')
    if int(item['season']) not in seasons: raise ValueError('工单季数与用户上传范围不符')
    episodes=[int(n) for n in (raw.get('episodes') or [])]
    if scope=='episode' and (len(seasons)!=1 or len(episodes)!=1 or not 1<=episodes[0]<=1000): raise ValueError('单集申请范围无效')
    if scope!='episode' and episodes: raise ValueError('完整资源申请不应含单集参数')
    return dict(share,scope=scope,seasons=seasons,episodes=episodes,tmdb_id=int(item['tmdb_id']),media_type=kind,title=item['title'])

def approve(path,tmdb_id,season,event_id,actor_id,actor_name,record):
    """Reserve all seasons atomically; no network calls inside this transaction."""
    with connect(path) as c:
        c.execute('BEGIN IMMEDIATE')
        item=c.execute('SELECT * FROM media_requests WHERE tmdb_id=? AND season=?',(tmdb_id,season)).fetchone()
        if not item: raise ValueError('工单不存在')
        event=exact_submission(c,event_id,tmdb_id,season)
        if not event: raise ValueError('本条用户提交不存在或与工单不一致，请刷新后重新审核')
        sub=parse_submission(event,item); source=event['source']
        old=c.execute(f'SELECT * FROM {TABLE} WHERE source=?',(source,)).fetchone()
        if old and (old['status'] in ACTIVE or old['status']=='waiting_library'):
            return {'job_id':old['id'],'status':old['status'],'created':False,'message':old['message'] or '该分享已在处理，请勿重复提交'}
        if old and old['transfer_started']: raise ValueError('上次转存已发出，结果需要人工核验，禁止重复转存')
        for target in sub['seasons']:
            target_item=c.execute('SELECT status,media_type FROM media_requests WHERE tmdb_id=? AND season=?',(tmdb_id,target)).fetchone()
            target_event=source_submission(c,source,tmdb_id,target)
            allowed_statuses=(0,4,7) if sub['scope']=='episode' else (0,4)
            if not target_item or target_item['media_type']!=sub['media_type'] or int(target_item['status']) not in allowed_statuses: raise ValueError('工单已处理或状态发生变化，请刷新')
            if not target_event or target_event['source']!=source: raise ValueError('多季工单的上传链接已变化，请重新审核')
            if sub['scope']!='episode':
                latest=c.execute("SELECT source FROM media_request_events WHERE tmdb_id=? AND season=? AND event_type='quick_import_requested' ORDER BY id DESC LIMIT 1",(tmdb_id,target)).fetchone()
                if not latest or latest['source']!=source: raise ValueError('工单的上传链接已变化，请重新审核')
            jobs=c.execute('SELECT status,details FROM request_auto_jobs WHERE tmdb_id=? AND season=?',(tmdb_id,target)).fetchall()
            for job in jobs:
                if job['status'] in {'queued','processing','waiting_library','mp_subscribed','hdhive_queued'}: raise ValueError('该工单已有执行任务，请等待当前任务完成')
                details=json.loads(job['details'] or '{}')
                previous=details.get('submission') or {}
                same=details.get('source')==source or previous.get('share_code')==sub['share_code']
                if details.get('transfer_started') and same: raise ValueError('该链接已发出过转存，需先核验结果')
        if old:
            jid=old['id'];c.execute(f"UPDATE {TABLE} SET status='queued',actor_id=?,actor_name=?,message='人工审核通过，等待转存',updated_at=CURRENT_TIMESTAMP WHERE id=?",(actor_id,actor_name,jid))
        else:
            jid=c.execute(f"INSERT INTO {TABLE}(source,event_id,tmdb_id,season,submission,actor_id,actor_name,message) VALUES(?,?,?,?,?,?,?,?)",(source,event_id,tmdb_id,season,json.dumps(sub,ensure_ascii=False),actor_id,actor_name,'人工审核通过，等待转存')).lastrowid
        for target in sub['seasons']:
            before=c.execute('SELECT status FROM media_requests WHERE tmdb_id=? AND season=?',(tmdb_id,target)).fetchone()['status']
            statuses=(0,4,7) if sub['scope']=='episode' else (0,4)
            placeholders=','.join('?' for _ in statuses)
            c.execute(
                f"UPDATE media_requests SET status=4,updated_at=datetime('now') "
                f"WHERE tmdb_id=? AND season=? AND status IN ({placeholders})",
                (tmdb_id,target,*statuses),
            )
            record(tmdb_id,target,'quick_import_admin_approved',from_status=before,to_status=4,source=source,actor_id=actor_id,actor_name=actor_name,message='管理员通过审核，使用用户提供的 115 分享转存',details={'approval_id':jid,'submission_event_id':event_id,'seasons':sub['seasons'],'episodes':sub['episodes']},conn=c)
        return {'job_id':jid,'status':'queued','created':True,'message':'审核已通过，已加入 115 转存队列'}

def verify_approved_files(paths, sub, *, allow_extra_seasons=False):
    from .season_preview import VIDEO, unsupported_verification_entries
    from .refiner_engine.routers.gaps import _explicit_title_seasons, _season_episode_from_text
    videos=[p for p in paths if PurePosixPath(p).suffix.lower() in VIDEO]
    if not videos or unsupported_verification_entries(paths): raise ValueError('分享没有可核验的视频或包含无法确认的压缩包、光盘、链接文件')
    foreign_tmdb_ids = set()
    for path in videos:
        ids=re.findall(r'tmdb(?:id)?[-= ](\d+)',path,re.I)
        foreign_tmdb_ids.update(int(n) for n in ids if int(n) != int(sub['tmdb_id']))
    sequel_alias = None
    if foreign_tmdb_ids:
        sequel_alias = _verified_sequel_alias(videos, sub, foreign_tmdb_ids)
        if not sequel_alias:
            raise ValueError('文件影视编号与工单不一致')
    if sub['scope']=='movie':
        if len(videos)!=1 or _explicit_title_seasons(videos[0]): raise ValueError('电影分享包含多部影片或剧集，请核验范围')
        return '管理员审核通过，电影文件核验通过'
    seasons=set(sub['seasons'])
    covered_seasons=set()
    for path in videos:
        parsed=_explicit_title_seasons(path)
        if not parsed:
            raise ValueError('分享包含其他季或季号无法确认')
        covered_seasons.update(parsed)
        if not parsed.issubset(seasons):
            if allow_extra_seasons:
                continue
            raise ValueError('分享包含其他季或季号无法确认')
    if not seasons.issubset(covered_seasons):
        missing='、'.join(f'S{s:02d}' for s in sorted(seasons-covered_seasons))
        raise ValueError(f'分享没有覆盖所选季：{missing}')
    if sub['scope']=='episode':
        s=sub['seasons'][0];e=sub['episodes'][0]
        if len(videos)!=1 or len(set(re.findall(r'(?i)(?:e|ep)(\d+)',PurePosixPath(videos[0]).name)))>1 or re.search(r'(?:e|ep)\d+\s*[-~至到]\s*(?:e|ep)?\d+|第\s*\d+\s*[-~至到]\s*\d+\s*集',videos[0],re.I): raise ValueError('单集分享含其他视频或合并集，请核验范围')
        fs,fe=_season_episode_from_text(PurePosixPath(videos[0]).name,s)
        if (fs,fe)!=(s,e): raise ValueError('分享文件与所选单集不一致')
        return f'管理员审核通过，单集 S{s:02d}E{e:02d} 文件核验通过'
    if sequel_alias:
        season = sequel_alias['season']
        return f"管理员审核通过，续作 TMDB {sequel_alias['tmdb_id']} 已映射到 S{season:02d} 的 {sequel_alias['episode_count']} 集"
    extras=sorted(covered_seasons-seasons)
    if extras:
        labels='、'.join(f'S{s:02d}' for s in extras)
        return f'管理员审核通过，所选季文件核验通过；分享同时含 {labels}，整包转存后仅登记所选季'
    return '管理员审核通过，所选季的文件范围已核验（不再执行自动画质门槛）'


def _verified_sequel_alias(videos, sub, foreign_tmdb_ids):
    """Validate the narrow case where TMDb lists a sequel season as its own show."""
    from .refiner_engine.routers.gaps import _season_episode_from_text

    if str(sub.get('media_type') or '').lower() != 'tv' or sub.get('scope') != 'season':
        return None
    seasons = sorted({int(value) for value in (sub.get('seasons') or [])})
    if len(seasons) != 1 or seasons[0] <= 1 or len(foreign_tmdb_ids) != 1:
        return None
    season = seasons[0]
    title = str(sub.get('title') or '').strip()
    if not title:
        return None

    roots = {
        next((part for part in PurePosixPath(path).parts if part not in {'', '/'}), '')
        for path in videos
    }
    if not roots or not all(_sequel_root_matches(root, title, season) for root in roots):
        return None

    episodes = set()
    for path in videos:
        file_season, episode = _season_episode_from_text(PurePosixPath(path).name, season)
        if file_season != season or episode <= 0 or episode in episodes:
            return None
        episodes.add(episode)
    if episodes != set(range(1, len(episodes) + 1)):
        return None
    return {
        'tmdb_id': next(iter(foreign_tmdb_ids)),
        'season': season,
        'episode_count': len(episodes),
        'episodes': episodes,
    }


def _sequel_root_matches(root, title, season):
    """Match ``Show2`` / ``Show 第二季`` without accepting arbitrary title suffixes."""
    value = re.sub(r'\[[^\]]*tmdb[^\]]*\]', ' ', str(root or ''), flags=re.I)
    value = re.sub(r'[\(\[]\s*(?:19|20)\d{2}\s*[\)\]]', ' ', value)
    value = re.sub(r'(?:^|[._ -]+)(?:19|20)\d{2}(?=$|[._ -]+)', ' ', value)
    value = re.sub(r'[^0-9a-z\u4e00-\u9fff]+', '', value.casefold())
    base = re.sub(r'[^0-9a-z\u4e00-\u9fff]+', '', str(title or '').casefold())
    if not value or not base or not value.startswith(base):
        return False
    suffix = value[len(base):]
    numerals = (
        str(season),
        f'0{season}',
        'ii' if season == 2 else '',
        f'第{season}季',
        f'第{"二" if season == 2 else season}季',
        f'season{season}',
        f'season0{season}',
    )
    return suffix in {value for value in numerals if value}


def _share_item_name(item):
    return str(item.get('n') or item.get('name') or item.get('file_name') or '').strip()


def _share_item_id(item):
    return str(item.get('fid') or item.get('file_id') or item.get('cid') or '').strip()


def _show_folder_matches(item, sub):
    from .refiner_engine.routers.gaps import _normalise_title

    if str(item.get('fc')) != '0':
        return False
    name = _share_item_name(item)
    ids = {int(value) for value in re.findall(r'tmdb(?:id)?[-= ](\d+)', name, re.I)}
    if int(sub['tmdb_id']) not in ids:
        return False
    return _normalise_title(sub.get('title') or '') in _normalise_title(name)


def _season_folder_name(season):
    return f'Season {int(season)}'


async def _list_all_files(client, folder_id):
    rows = []
    offset = 0
    while True:
        response = await client.list_files(str(folder_id), limit=115, offset=offset)
        if not isinstance(response, dict) or not response.get('state'):
            raise ValueError('115 目录读取失败')
        batch = response.get('data') or []
        if not isinstance(batch, list):
            raise ValueError('115 目录返回格式异常')
        rows.extend(item for item in batch if isinstance(item, dict))
        if len(batch) < 115:
            return rows
        offset += len(batch)
        if offset >= 10_000:
            raise ValueError('115 目录项过多，停止自动核验')


async def _ensure_season_folder(client, show_id, season):
    rows = await _list_all_files(client, show_id)
    expected = _season_folder_name(season)
    for item in rows:
        if str(item.get('fc')) == '0' and _share_item_name(item).casefold() == expected.casefold():
            return _share_item_id(item)
    created = await client.create_folder(expected, str(show_id))
    folder_id = _share_item_id(created or {})
    if folder_id:
        return folder_id
    for item in await _list_all_files(client, show_id):
        if str(item.get('fc')) == '0' and _share_item_name(item).casefold() == expected.casefold():
            return _share_item_id(item)
    raise ValueError(f'无法创建 115 {expected} 目录')


def _episode_set(items, season):
    from .refiner_engine.routers.gaps import _season_episode_from_text

    episodes = set()
    for item in items:
        if str(item.get('fc')) == '0':
            continue
        file_season, episode = _season_episode_from_text(_share_item_name(item), season)
        if file_season == season and episode > 0:
            episodes.add(episode)
    return episodes


async def _transfer_sequel_into_target(
    client,
    sub,
    alias,
    *,
    progress=None,
    on_before_transfer=None,
):
    """Receive only missing sequel episodes into the existing Emby-target season."""
    season = int(alias['season'])
    search = await client.search_files(str(sub.get('title') or ''), limit=50)
    if not isinstance(search, dict) or not search.get('state'):
        raise ValueError('无法查询 115 账号中的目标剧集目录')
    shows = [item for item in (search.get('data') or []) if _show_folder_matches(item, sub)]
    if len(shows) != 1:
        raise ValueError('未唯一找到 Emby 对应的目标剧集目录，已停止转存')
    show_id = _share_item_id(shows[0])
    if not show_id:
        raise ValueError('目标剧集目录缺少 115 标识')
    season_id = await _ensure_season_folder(client, show_id, season)

    share = await client.list_share_files(
        sub['share_code'],
        sub['receive_code'],
        recursive=True,
        max_depth=4,
    )
    if not isinstance(share, dict) or not share.get('state'):
        raise ValueError('115 分享目录读取失败')
    share_items = [item for item in (share.get('data') or []) if isinstance(item, dict)]
    share_episodes = _episode_set(share_items, season)
    expected = set(range(1, int(alias['episode_count']) + 1))
    if share_episodes != expected:
        raise ValueError('续作分享集号不完整，已停止转存')

    before = await _list_all_files(client, season_id)
    existing = _episode_set(before, season)
    missing = sorted(expected - existing)
    if not missing:
        return {
            'ok': True,
            'verified': True,
            'transfer_started': False,
            'folder_id': season_id,
            'folder_path': f'{_share_item_name(shows[0])}/{_season_folder_name(season)}',
            'transferred_episodes': [],
            'existing_episodes': len(existing & expected),
            'message': '目标季文件已经完整，未重复转存',
        }

    by_episode = {}
    from .refiner_engine.routers.gaps import _season_episode_from_text

    for item in share_items:
        file_season, episode = _season_episode_from_text(_share_item_name(item), season)
        if file_season == season and episode in missing and _share_item_id(item):
            by_episode.setdefault(episode, _share_item_id(item))
    file_ids = [by_episode[episode] for episode in missing if episode in by_episode]
    if len(file_ids) != len(missing):
        raise ValueError('115 分享缺少可转存的文件标识')
    if on_before_transfer:
        await on_before_transfer()

    received = 0
    for offset in range(0, len(file_ids), 50):
        chunk = file_ids[offset:offset + 50]
        response = await client.transfer_from_share(
            sub['share_code'],
            sub['receive_code'],
            season_id,
            file_id=','.join(chunk),
        )
        if isinstance(response, dict) and response.get('state'):
            data = response.get('data') if isinstance(response.get('data'), dict) else {}
            received += int(data.get('recv_file_count') or len(chunk))
        if progress:
            progress(min(len(missing), offset + len(chunk)), len(missing))

    verified = False
    after = []
    for attempt in range(5):
        after = await _list_all_files(client, season_id)
        if expected.issubset(_episode_set(after, season)):
            verified = True
            break
        if attempt < 4:
            await asyncio.sleep(2)
    if not verified:
        raise ValueError('115 已接收续作文件，但目标 Season 目录尚未核验完整；禁止重复转存')
    return {
        'ok': True,
        'verified': True,
        'transfer_started': True,
        'folder_id': season_id,
        'folder_path': f'{_share_item_name(shows[0])}/{_season_folder_name(season)}',
        'transferred_episodes': missing,
        'received_count': received,
        'existing_episodes': len(existing & expected),
        'message': f'续作文件已按集落地，补入 {len(missing)} 集',
    }

def verify_approved_submission(paths, sub):
    """Allow a whole-show share for season approval without weakening TMDB checks."""
    return verify_approved_files(paths, sub, allow_extra_seasons=sub.get('scope')=='season')

def current(c,job,sub):
    for s in sub['seasons']:
        row=c.execute('SELECT status FROM media_requests WHERE tmdb_id=? AND season=?',(job['tmdb_id'],s)).fetchone()
        event=source_submission(c,job['source'],job['tmdb_id'],s)
        if not row or int(row['status']) not in (4,7) or not event: return False
        if sub.get('scope')!='episode':
            latest=c.execute("SELECT source FROM media_request_events WHERE tmdb_id=? AND season=? AND event_type='quick_import_requested' ORDER BY id DESC LIMIT 1",(job['tmdb_id'],s)).fetchone()
            if not latest or latest['source']!=job['source']: return False
        event_id=job.get('event_id')
        if event_id and int(s)==int(job.get('season') or 0):
            exact=exact_submission(c,event_id,job['tmdb_id'],s,job['source'])
            if not exact: return False
    return True

def _submission_seasons(row,sub):
    seasons=sub.get('seasons') if isinstance(sub,dict) else None
    try:
        values=sorted({int(s) for s in seasons}) if seasons else [int(row['season'])]
    except (TypeError,ValueError):
        values=[int(row['season'])]
    return values

def mark_failed_before_transfer(path,job,sub,jid,message,record):
    with connect(path) as c:
        c.execute('BEGIN IMMEDIATE')
        approval=c.execute(f'SELECT status,transfer_started FROM {TABLE} WHERE id=?',(jid,)).fetchone()
        restorable=bool(approval and approval['status'] in {'queued','processing'} and not approval['transfer_started'] and current(c,job,sub))
        restored=[]
        if restorable:
            for season in _submission_seasons(job,sub):
                changed=c.execute("UPDATE media_requests SET status=0,updated_at=datetime('now') WHERE tmdb_id=? AND season=? AND status=4",(job['tmdb_id'],season)).rowcount
                if not changed: continue
                restored.append(season)
                record(job['tmdb_id'],season,'quick_import_admin_reopened',from_status=4,to_status=0,source=job['source'],
                    actor_id=job['actor_id'],actor_name=job['actor_name'],
                    message='审核在转存前失败，工单已退回待审批',
                    details={'approval_id':jid,'reason':message},conn=c)
        c.execute(f"UPDATE {TABLE} SET status='failed',message=?,updated_at=CURRENT_TIMESTAMP WHERE id=?",(message,jid))
        record(job['tmdb_id'],job['season'],'quick_import_admin_failed',from_status=4 if restorable else None,
            to_status=0 if restorable else None,source=job['source'],actor_id=job['actor_id'],actor_name=job['actor_name'],
            message=message,details={'approval_id':jid,'transfer_started':False,'request_status_restored':restorable,
                'restored_seasons':restored},conn=c)
        return restored

def repair_failed_before_transfer(c,record):
    rows=c.execute(f"SELECT * FROM {TABLE} WHERE status='failed' AND transfer_started=0 ORDER BY id").fetchall()
    repaired=[]
    for approval in rows:
        try: sub=json.loads(approval['submission'] or '{}')
        except (TypeError,ValueError): continue
        if not isinstance(sub,dict): continue
        seasons=_submission_seasons(approval,sub)
        sub=dict(sub,seasons=seasons)
        job={'tmdb_id':int(approval['tmdb_id']),'season':int(approval['season']),'source':approval['source'],
             'event_id':int(approval['event_id']),'actor_id':approval['actor_id'],'actor_name':approval['actor_name']}
        if not current(c,job,sub): continue
        for season in seasons:
            changed=c.execute("UPDATE media_requests SET status=0,updated_at=datetime('now') WHERE tmdb_id=? AND season=? AND status=4",
                (job['tmdb_id'],season)).rowcount
            if not changed: continue
            repaired.append((job['tmdb_id'],season))
            record(job['tmdb_id'],season,'quick_import_admin_reopened',from_status=4,to_status=0,source=job['source'],
                actor_id=job['actor_id'],actor_name=job['actor_name'],
                message='审核在转存前失败，工单已恢复为待审批',
                details={'approval_id':approval['id'],'reason':approval['message'],'legacy_repair':True},conn=c)
    return repaired

class Worker:
    def __init__(self,path,record): self.path=path;self.record=record
    def update(self,jid,status,message):
        with connect(self.path) as c: c.execute(f'UPDATE {TABLE} SET status=?,message=?,updated_at=CURRENT_TIMESTAMP WHERE id=?',(status,message,jid))
    async def process(self,job):
        from .hdhive_transfer_folders import resolve_hdhive_category_folder
        from .refiner_engine.services.cloud115 import Cloud115Client
        from .refiner_engine.services.transfer_verify import verify_hdhive_transfer_visible
        from .season_preview import read_inventory
        sub=json.loads(job['submission']); jid=job['id']; started=bool(job['transfer_started'])
        if started:
            self.update(jid,'uncertain','服务曾在转存阶段中断，请核验 115 目录；禁止重复转存'); return
        client=Cloud115Client()
        try:
            with connect(self.path) as c:
                if not current(c,job,sub): raise ValueError('工单或上传链接已变化，本次未转存')
            self.update(jid,'processing','正在核对用户分享文件')
            paths=await asyncio.wait_for(read_inventory(client,sub['share_code'],sub['receive_code']),60)
            reason=verify_approved_submission(paths,sub)
            foreign_tmdb_ids = {
                int(value)
                for path in paths
                for value in re.findall(r'tmdb(?:id)?[-= ](\d+)', path, re.I)
                if int(value) != int(sub['tmdb_id'])
            }
            alias = _verified_sequel_alias(paths, sub, foreign_tmdb_ids) if foreign_tmdb_ids else None

            async def mark_transfer_started(message='文件范围核验通过，正在转存'):
                nonlocal started
                with connect(self.path) as c:
                    c.execute('BEGIN IMMEDIATE')
                    if not current(c,job,sub):
                        raise ValueError('工单或上传链接已变化，本次未转存')
                    cursor=c.execute(
                        f"UPDATE {TABLE} SET transfer_started=1,message=?,updated_at=CURRENT_TIMESTAMP "
                        "WHERE id=? AND status='processing' AND transfer_started=0",
                        (message,jid),
                    )
                    if cursor.rowcount!=1:
                        raise ValueError('任务状态已变化，已阻止重复转存')
                started=True

            if alias:
                self.update(jid,'processing','已识别分季续作，正在定位 Emby 目标季')
                mapped=await _transfer_sequel_into_target(
                    client,
                    sub,
                    alias,
                    progress=lambda done,total:self.update(
                        jid,'processing',f'正在按集转存续作文件 {done}/{total}'
                    ),
                    on_before_transfer=lambda:mark_transfer_started('续作映射核验通过，正在按集补入目标季'),
                )
                folder=str(mapped['folder_id'])
                folder_path=str(mapped['folder_path'])
                verified=bool(mapped.get('verified'))
                stage=('续作已补入 Emby 对应季，等待媒体入库' if verified
                       else '续作已提交，等待入库确认；请勿重复转存')
                transfer_details={
                    'tmdb_alias_id':alias['tmdb_id'],
                    'mapped_season':alias['season'],
                    'transfer_started':bool(mapped.get('transfer_started')),
                    'transferred_episodes':mapped.get('transferred_episodes') or [],
                }
            else:
                folder_info=await resolve_hdhive_category_folder(sub.get('media_type'))
                folder=str(folder_info['folder_id'])
                folder_path=str(folder_info['path'])
                await mark_transfer_started()
                response=await client.transfer_from_share(sub['share_code'],sub['receive_code'],folder_id=folder)
                response=dict(response or {});response['data']=dict(response.get('data') or {})
                response['data'].update(_target_folder=folder,_target_folder_path=folder_path,_share_code=sub['share_code'],_receive_code=sub['receive_code'])
                self.update(jid,'processing','115 转存请求已发送，正在核验文件落地')
                try:
                    verification=await verify_hdhive_transfer_visible({'title':sub['title']},response,attempts=3,delay_seconds=2)
                except Exception:
                    if not response.get('state'): raise
                    verification={'ok':False}
                verified=bool(verification.get('ok'))
                if not verified and not response.get('state'): raise ValueError('转存结果未确认，请核验 115 目录；禁止重复转存')
                stage=('115 文件落地已确认，等待媒体入库' if verified else
                       '115 已接受转存，等待入库确认；文件落地待核验，请勿重复转存')
                transfer_details={}
            with connect(self.path) as c:
                c.execute('BEGIN IMMEDIATE')
                unchanged=current(c,job,sub)
                for s in sub['seasons']:
                    if unchanged: c.execute("UPDATE media_requests SET status=7,updated_at=datetime('now') WHERE tmdb_id=? AND season=? AND status=4",(job['tmdb_id'],s))
                    self.record(job['tmdb_id'],s,'quick_import_transferred' if verified else 'quick_import_transfer_accepted',from_status=4,to_status=7 if unchanged else None,
                        source=job['source'],actor_id=job['actor_id'],actor_name=job['actor_name'],message=stage+'；'+reason,
                        details={'approval_id':jid,'folder_id':folder,'seasons':sub['seasons'],'episodes':sub['episodes'],
                                 'folder_path':folder_path,'transfer_accepted':True,'transfer_verified':verified,**transfer_details},conn=c)
                status='waiting_library' if unchanged else 'conflict'
                message=stage if unchanged else '115 已接受转存，但工单状态已变化；请管理员核验'
                c.execute(f'UPDATE {TABLE} SET status=?,message=?,updated_at=CURRENT_TIMESTAMP WHERE id=?',(status,message,jid))
        except asyncio.CancelledError: raise
        except Exception as exc:
            message=str(exc)[:260] if isinstance(exc,ValueError) else ('115 处理异常：'+type(exc).__name__)
            if started:
                self.update(jid,'uncertain','115 转存已开始，结果待人工核验')
                with connect(self.path) as c:
                    self.record(job['tmdb_id'],job['season'],'quick_import_admin_failed',source=job['source'],actor_id=job['actor_id'],actor_name=job['actor_name'],
                        message=message,details={'approval_id':jid,'transfer_started':True},conn=c)
            else:
                mark_failed_before_transfer(self.path,job,sub,jid,message,self.record)
        finally: await client.close()
    async def once(self):
        lock=open(self.path+'.admin-quick.lock','a')
        try:
            try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError: return
            with connect(self.path) as c:
                job=c.execute(f"SELECT * FROM {TABLE} WHERE status IN ('queued','processing') ORDER BY id LIMIT 1").fetchone()
            if job: await self.process(dict(job))
        finally: lock.close()

class ApprovalPayload(BaseModel):
    event_id:int=Field(gt=0)

def annotate(data,path=SYSTEM_DB_PATH):
    with connect(path) as c:
        for row in data.get('data',[]):
            if not row.get('is_quick_import'): continue
            event_id=row.get('quick_submission_id')
            event=(exact_submission(c,event_id,row['tmdb_id'],row['season'],row.get('quick_source'))
                   if event_id else latest_submission(c,row['tmdb_id'],row['season']))
            if not event or event['event_type']!='quick_import_requested': continue
            row['quick_submission_id']=event['id']
            row['quick_source']=event['source']
            raw=json.loads(event['details'] or '{}');row['quick_scope']=raw.get('scope')
            job=c.execute(f'SELECT id,status,message,transfer_started FROM {TABLE} WHERE source=?',(event['source'],)).fetchone()
            row['quick_approval']=dict(job) if job else None
    return data


def approval_state(path,event_id,tmdb_id,season):
    with connect(path) as c:
        event=exact_submission(c,event_id,tmdb_id,season)
        if not event:
            return None
        job=c.execute(
            f'SELECT id,status,message,transfer_started,created_at,updated_at FROM {TABLE} WHERE source=?',
            (event['source'],),
        ).fetchone()
        return dict(job) if job else None


def install(app):
    if getattr(app.state,'admin_quick_approval',False): return
    from app.routers import media_request as m
    init_db(); worker=Worker(SYSTEM_DB_PATH,m.record_request_event); task=None
    router=APIRouter(prefix='/api/manage/requests',dependencies=[Depends(require_admin)])
    @router.post('/{tmdb_id}/{season}/quick-import-approve')
    async def approve_route(tmdb_id:int,season:int,payload:ApprovalPayload,user=Depends(require_admin)):
        if tmdb_id<=0 or season<0: raise HTTPException(400,'工单参数无效')
        try: result=approve(SYSTEM_DB_PATH,tmdb_id,season,payload.event_id,user.user_id,user.username,m.record_request_event)
        except (ValueError,TypeError,json.JSONDecodeError) as e: raise HTTPException(409,str(e))
        approval_status=result.pop('status','queued')
        start(); return {'status':'success','approval_status':approval_status,**result}
    @router.get('/{tmdb_id}/{season}/quick-approval-status')
    async def approval_status_route(tmdb_id:int,season:int,event_id:int=Query(gt=0)):
        if tmdb_id<=0 or season<0: raise HTTPException(400,'工单参数无效')
        state=approval_state(SYSTEM_DB_PATH,event_id,tmdb_id,season)
        if state is None: raise HTTPException(404,'没有找到这条审核任务')
        return {'status':'success','quick_approval':state}
    app.include_router(router)
    async def loop():
        while True:
            try: await worker.once()
            except asyncio.CancelledError: raise
            except Exception:
                import logging
                logging.getLogger(__name__).exception('人工审核转存任务异常')
            await asyncio.sleep(3)
    def start():
        nonlocal task
        if task is None or task.done(): task=asyncio.create_task(loop())
    async def stop():
        if task:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError): await task
    previous_lifespan=app.router.lifespan_context
    @contextlib.asynccontextmanager
    async def lifespan(application):
        async with previous_lifespan(application) as state:
            start()
            try:
                yield state
            finally:
                await stop()
    app.router.lifespan_context=lifespan
    app.state.admin_quick_approval=True
