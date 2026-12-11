"""User-supplied 115 links: reuse work orders and the durable dispatcher, never search."""
from __future__ import annotations

import asyncio
import html
import hashlib
import time
import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import PurePosixPath
from urllib.parse import parse_qs, quote_plus, urlencode, urljoin, urlparse, urlsplit
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request as UrlRequest, build_opener, urlopen
from uuid import uuid4
from typing import Any

from fastapi import BackgroundTasks, Depends, HTTPException, Request
from fastapi.routing import APIRoute
from app.core.deps import require_admin
from overlay.subaccount_read_permissions import require_requests_read
from app.core.config import SYSTEM_DB_PATH
from app.plugins.base import PluginBase
from app.routers.media_request import AdminActionModel, BulkAdminActionModel
from .request_counts import recount_request_rows

logger = logging.getLogger(__name__)
SOURCE = 'user_quick_import'
_PLAYBACK_PROBE_LIMIT = 80


def _send_quick_import_notify(tmdb_id, poster_path, msg, keyboard, title, uname):
    """Send quick-import notifications without labelling them as requests."""
    from app.routers import media_request as m
    from app.routers.notify_admin import get_notify_rule

    try:
        rule = get_notify_rule('request_new')
        if not rule or not rule.get('enabled'):
            return None
        channels = rule.get('channels') or []
        platform = 'none'
        if 'tg_bot' in channels and 'wecom' in channels:
            platform = 'all'
        elif 'tg_bot' in channels:
            platform = 'tg'
        elif 'wecom' in channels:
            platform = 'wecom'
        if platform != 'none':
            cover = (f'https://image.tmdb.org/t/p/w500{poster_path}'
                     if poster_path else m.REPORT_COVER_URL)
            sent_msgs = m.bot.send_photo(
                'sys_notify', cover, msg, reply_markup=keyboard, platform=platform
            )
            m.bot._save_notify_links(f'req_{tmdb_id}', sent_msgs)
        if 'web' in channels:
            m.add_sys_notification(
                'request',
                f'收到快速入库: {title}',
                f'用户 {uname} 提交了快速入库申请',
                '/requests_admin',
            )
    except Exception as exc:
        m.logger.error('[快速入库通知] 发送失败: %s', exc)


def parse_share(text, receive_code=''):
    if not isinstance(text, str) or not text.strip() or len(text) > 2048 or not isinstance(receive_code, str):
        raise ValueError('请填写有效的 115 分享链接')
    urls = re.findall(r'https?://[^\s<>"，。]+', text.strip())
    if len(urls) != 1:
        raise ValueError('每次只能提交一个 115 分享链接')
    url = urlsplit(urls[0])
    if url.hostname not in {'115.com', 'www.115.com', '115cdn.com', 'www.115cdn.com'} or url.username or url.password or url.port:
        raise ValueError('只接受 115 官方分享链接')
    query = parse_qs(url.query)
    match = re.fullmatch(r'/(?:s|sharing)/([a-zA-Z0-9]+)/*', url.path)
    share = match.group(1) if match else (query.get('share_code') or [''])[0]
    if not re.fullmatch(r'[a-zA-Z0-9]{3,64}', share):
        raise ValueError('115 分享码无效')
    code = receive_code.strip() or (query.get('password') or query.get('receive_code') or [''])[0]
    if not code:
        pasted = re.search(r'(?:提取码|访问码|密码)\s*[:：]?\s*([a-zA-Z0-9]{1,16})', text)
        code = pasted.group(1) if pasted else ''
    if code and not re.fullmatch(r'[a-zA-Z0-9]{1,16}', code):
        raise ValueError('115 提取码格式不正确')
    return {'share_url': 'https://115.com/s/' + share, 'share_code': share, 'receive_code': code}


def _details(job):
    try:
        value = job.get('details') or {}
    except AttributeError:
        try:
            value = job['details'] or {}
        except (KeyError, TypeError):
            value = {}
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            value = {}
    return value if isinstance(value, dict) else {}


def _is_quick(job):
    source = str(_details(job).get('source') or '')
    if source.split(':')[0] == SOURCE:
        return True
    # A user supplied share is the exclusive ingestion route for this request.
    # Even if another layer rewrites the job source (for example admin_retry),
    # never fall back to MoviePilot while the durable submission event exists.
    try:
        from app.routers import media_request as m
        with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
            return bool(conn.execute(
                "SELECT 1 FROM media_request_events WHERE tmdb_id=? AND season=? "
                "AND event_type='quick_import_requested' ORDER BY id DESC LIMIT 1",
                (job.get('tmdb_id'), job.get('season'))).fetchone())
    except Exception:
        return False


async def quick_transfer(request: Request, background_tasks: BackgroundTasks) -> dict[str, Any]:
    from app.routers import media_request as m
    from app.services.request_auto_service import enqueue_request_auto
    try:
        payload = await request.json()
        if not isinstance(payload, dict):
            raise ValueError('提交内容无效')
        share = parse_share(payload.get('share_url'), payload.get('receive_code', ''))
        media_type = payload.get('media_type')
        tmdb_id = int(payload.get('tmdb_id') or 0)
        if tmdb_id <= 0 or media_type not in {'movie', 'tv'}:
            raise ValueError('请选择有效的电影或剧集')
        raw = payload.get('seasons', [payload.get('season', 0)])
        seasons = [0] if media_type == 'movie' else sorted(set(int(s) for s in raw))
        # Movies use season 0; only TV requests require positive season numbers.
        if media_type == 'tv' and (not seasons or any(not 0 < s <= 100 for s in seasons)):
            raise ValueError('请选择有效季数')
        scope = payload.get('quick_scope', 'movie' if media_type == 'movie' else 'season')
        if scope not in ({'movie'} if media_type == 'movie' else {'season', 'episode'}):
            raise ValueError('转存范围与影片类型不匹配')
        episodes = payload.get('episodes') or []
        if scope == 'episode':
            if not isinstance(episodes, list) or len(episodes) != 1 or not 0 < int(episodes[0]) <= 1000:
                raise ValueError('请填写有效的单集集数')
            episodes = [int(episodes[0])]
        elif episodes:
            raise ValueError('电影或整季转存不能包含单集参数')
    except (TypeError, ValueError) as exc:
        return {'status': 'error', 'message': str(exc) or '提交参数无效'}

    pending = BackgroundTasks()
    payload.update(tmdb_id=tmdb_id, seasons=seasons, season=seasons[0])
    result = await m.submit_media_request(request, pending)
    if not isinstance(result, dict) or result.get('status') != 'success':
        return result
    # Keep existing auth, points and ticket creation; suppress its generic search tasks.
    for task in pending.tasks:
        if task.func not in {m.enqueue_request_auto, m._send_request_notify} and getattr(task.func, '__name__', '') not in {'enqueue_request_auto', '_send_request_notify'}:
            background_tasks.tasks.append(task)
    user = request.session.get('req_user') or {}
    source = SOURCE + ':' + uuid4().hex
    submission = dict(share, scope=scope, episodes=episodes, seasons=seasons)
    scope_label = '电影' if media_type == 'movie' else ', '.join(f'S{s:02d}' for s in seasons) + (f' E{episodes[0]:02d} 单集' if episodes else ' 完整单季')
    message = f'用户提供 115 分享（{scope_label}）：{share["share_url"]}' + (f' 提取码：{share["receive_code"]}' if share['receive_code'] else '')
    queued_count = 0
    with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
        rows = []
        for season in seasons:
            row = conn.execute('SELECT status, media_type FROM media_requests WHERE tmdb_id=? AND season=?', (tmdb_id, season)).fetchone()
            if not row or row['media_type'] != media_type:
                continue
            status = int(row['status'])
            if status == 2:
                conn.execute("""UPDATE media_requests SET status=0, request_type='new', episodes='',
                reject_reason=NULL, assignee_id='', assignee_name='', accepted_at=NULL,
                sla_due_at=NULL, sla_reminded_at=NULL, updated_at=datetime('now')
                WHERE tmdb_id=? AND season=? AND status=2""", (tmdb_id, season))
                status = 0
            # A user supplied share is handled only by the quick-import review
            # path.  Keep it out of the generic update/追新 queue; the exact
            # season and episode remain in the durable submission event.
            if status == 0 and scope in {'movie', 'season', 'episode'}:
                conn.execute("""UPDATE media_requests SET request_type='new', episodes=''
                WHERE tmdb_id=? AND season=?""", (tmdb_id, season))
            m.record_request_event(tmdb_id, season, 'quick_import_requested', from_status=int(row['status']), to_status=status,
                source=source, actor_id=user.get('Id', ''), actor_name=user.get('Name', ''),
                message=message, details=submission, conn=conn)
            rows.append((season, status))
    if not rows:
        return {'status': 'error', 'message': '所选季暂无可用工单，请刷新后重试'}
    if scope != 'episode':
        # A multi-season share is one transfer and one visible work order.
        # Queue only its first season as the dispatcher owner; the completed
        # transfer below updates every season in the grouped submission.
        owner_season = seasons[0]
        queued_count = sum(bool(enqueue_request_auto(tmdb_id, season, source=source).get('created'))
                           for season, status in rows if status == 0 and season == owner_season)
    queued = queued_count > 0
    result_message = ('115 分享已提交审核；不符合画质或完整性要求会转人工。' if queued
                      else '115 分享已记录到工单，等待管理员处理。')
    title = html.escape(str(payload.get('title') or '未知影片'))
    name = html.escape(str(user.get('Name') or '用户'))
    text = (f'⚡ <b>115 快速入库申请</b>\n\n👤 用户：{name}\n🎬 内容：{title}\n📀 类型：{scope_label}'
            f'\n🔗 分享：{html.escape(share["share_url"])}\n🔑 提取码：{html.escape(share["receive_code"] or "无")}'
            f'\n\n{result_message}')
    admin_url = str(m.cfg.get('pulse_url') or m.get_main_public_url() or '').rstrip('/')
    keyboard = {'inline_keyboard': [[{'text': '查看工单', 'url': admin_url + '/requests_admin'}]]} if admin_url else None
    poster = str(payload.get('poster_path') or '')
    if poster.startswith(('https://', 'http://')):
        try:
            image = urlsplit(poster)
            poster = '/' + image.path.rsplit('/', 1)[-1] if image.hostname == 'image.tmdb.org' else ''
        except ValueError:
            poster = ''
    background_tasks.add_task(_send_quick_import_notify, tmdb_id, poster,
                              text, keyboard, payload.get('title') or '', user.get('Name') or '')
    return dict(result, message=result_message, quick_import=queued, seasons=seasons)


def _row_video_height(row: dict) -> int:
    streams = list(row.get('MediaStreams') or [])
    for source in row.get('MediaSources') or []:
        streams.extend(source.get('MediaStreams') or [])
    return max([int(stream.get('Height') or 0) for stream in streams
                if stream.get('Type') == 'Video'] or [0])


def _row_is_strm(row: dict) -> bool:
    paths = [str(row.get('Path') or '')]
    paths.extend(str(source.get('Path') or '') for source in row.get('MediaSources') or [])
    containers = [str(row.get('Container') or '').lower()]
    containers.extend(str(source.get('Container') or '').lower()
                      for source in row.get('MediaSources') or [])
    return 'strm' in containers or any(path.split('?', 1)[0].lower().endswith('.strm')
                                       for path in paths)


def _probe_playback_height(m, host: str, row: dict) -> tuple[dict, int]:
    item_id = str(row.get('Id') or '').strip()
    if not item_id:
        return row, 0
    try:
        response = m.requests.get(
            host + '/emby/Items/' + item_id + '/PlaybackInfo',
            headers=m.get_emby_auth_headers(),
            timeout=20,
        )
        response.raise_for_status()
        source = next(iter(response.json().get('MediaSources') or []), {})
        heights = [
            int(stream.get('Height') or 0)
            for stream in source.get('MediaStreams') or []
            if stream.get('Type') == 'Video'
        ]
        return row, max(heights or [0])
    except Exception:
        return row, 0


def _library_baseline(job: dict) -> tuple[tuple, int]:
    from app.routers import media_request as m
    from overlay.refiner_engine.routers.gaps import (
        _gap_auto_fill_resolution_height as height,
        _gap_auto_fill_source_rank as source,
        _gap_auto_fill_hdr_rank as hdr,
    )
    host = str(m.cfg.get('emby_host') or '').rstrip('/')
    admin = m.get_emby_admin(host, m.cfg.get('emby_api_key'))
    if not host or not admin:
        raise ValueError('无法读取现有媒体画质，等待管理员核验')
    def items(params):
        response = m.requests.get(host + '/emby/Users/' + admin + '/Items',
            params=params, headers=m.get_emby_auth_headers(), timeout=10)
        response.raise_for_status()
        data = response.json()
        if not isinstance(data.get('Items'), list):
            raise ValueError('媒体库返回不完整，等待管理员核验')
        if int(data.get('TotalRecordCount') or 0) > len(data['Items']):
            raise ValueError('现有媒体列表分页不完整，等待管理员核验')
        return data['Items']
    media_type = job.get('media_type')
    rows = items({'AnyProviderIdEquals': 'tmdb.' + str(job['tmdb_id']),
                  'IncludeItemTypes': 'Movie' if media_type == 'movie' else 'Series',
                  'Recursive': 'true', 'Fields': 'MediaStreams,MediaSources,Path,Container'})
    expected = 0
    if media_type == 'tv':
        details = m.get_tv_details(int(job['tmdb_id']))
        if details.get('status') != 'success':
            raise ValueError('目标季总集数未知，等待管理员核验')
        season = int(job.get('season') or 0)
        expected = next((int(s.get('episode_count') or 0) for s in details.get('seasons', [])
                         if int(s.get('season_number') or 0) == season), 0)
        episodes = []
        for series in rows:
            episodes.extend(item for item in items({'ParentId': series['Id'],
                'IncludeItemTypes': 'Episode', 'Recursive': 'true',
                'Fields': 'MediaStreams,MediaSources,Path,Container,ParentIndexNumber'})
                if int(item.get('ParentIndexNumber') or 0) == season)
        rows = episodes
    probe_rows = [row for row in rows
                  if not _row_video_height(row) and _row_is_strm(row)]
    if probe_rows and len(probe_rows) <= _PLAYBACK_PROBE_LIMIT:
        with ThreadPoolExecutor(max_workers=min(4, len(probe_rows))) as pool:
            futures = [pool.submit(_probe_playback_height, m, host, row)
                       for row in probe_rows]
            for future in as_completed(futures):
                row, probed_height = future.result()
                if probed_height:
                    row['_resolved_video_height'] = probed_height
    qualities = []
    for row in rows:
        resource = {'title': row.get('Path') or row.get('Name') or ''}
        h = (int(row.get('_resolved_video_height') or 0)
             or _row_video_height(row) or height(resource))
        if not h:
            raise ValueError('现有媒体画质未知，等待管理员核验')
        qualities.append((h, source(resource), hdr(resource)))
    return max(qualities, default=(0, 0, 0)), expected


def _verify_files(paths, job, baseline, expected):
    from overlay.season_preview import VIDEO, unsupported_verification_entries, verify_inventory
    from overlay.refiner_engine.routers.gaps import (
        _gap_auto_fill_resolution_height as height,
        _gap_auto_fill_source_rank as source,
        _gap_auto_fill_hdr_rank as hdr,
    )
    videos = [p for p in paths if PurePosixPath(p).suffix.lower() in VIDEO]
    if not videos or unsupported_verification_entries(paths):
        raise ValueError('分享没有可核验的视频，或含无法确认的压缩包、光盘、链接文件')
    if job['media_type'] == 'movie':
        if len(videos) != 1 or re.search(r'(?i)(?:\bS\d+E\d+|第\s*\d+\s*集)', videos[0]):
            raise ValueError('电影分享需仅含一部影片；多文件或合集交给管理员核验')
        reason = '电影单文件核验通过'
    else:
        grouped_seasons = [int(s) for s in (job.get('_quick_seasons') or []) if int(s) > 0]
        if len(grouped_seasons) > 1:
            expected_map = {int(k): int(v) for k, v in (job.get('_expected_by_season') or {}).items()}
            from overlay.refiner_engine.routers.gaps import _explicit_title_seasons
            reasons = []
            for grouped_season in grouped_seasons:
                season_paths = [p for p in paths if _explicit_title_seasons(p) == {grouped_season}]
                ok, reason = verify_inventory(season_paths, grouped_season, expected_map.get(grouped_season, 0))
                if not ok:
                    raise ValueError(reason + '，交给管理员处理')
                reasons.append(reason)
            reason = '；'.join(reasons)
            videos = [p for p in paths if PurePosixPath(p).suffix.lower() in VIDEO]
            if len(videos) != sum(expected_map.get(s, 0) for s in grouped_seasons):
                raise ValueError('多季分享存在重复集或额外版本，交给管理员核验')
            # Continue with the common quality comparison below.
            grouped_seasons = []
        
    if job['media_type'] == 'tv' and not (job.get('_quick_seasons') and len(job.get('_quick_seasons') or []) > 1):
        ok, reason = verify_inventory(paths, int(job['season']), expected)
        if not ok:
            raise ValueError(reason + '，交给管理员处理')
        if len(videos) != expected:
            raise ValueError('存在重复集或多个版本，交给管理员核验')
    if not baseline[0]:
        return f'{reason}；Emby 暂无现有资源，跳过画质校验'
    qualities = []
    for path in videos:
        resource = {'title': path}
        quality = (height(resource), source(resource), hdr(resource))
        if not quality[0]:
            raise ValueError('分享文件画质未知或新资源低于 1080P，交给管理员处理')
        if baseline[0] and quality <= baseline:
            raise ValueError('分享文件画质未高于现有版本，交给管理员处理')
        if quality[0] == baseline[0] and (not quality[1] or not baseline[1]):
            raise ValueError('分辨率相同且片源品质信息不足，无法确认画质提升')
        qualities.append(quality)
    return f'{reason}；最低画质 {min(qualities)[0]}P，高于现有 {baseline[0]}P' if baseline[0] else f'{reason}；最低画质 {min(qualities)[0]}P'


async def _audit_and_transfer(service, job, submission, baseline, expected):
    from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder
    from overlay.refiner_engine.services.cloud115 import Cloud115Client
    from overlay.refiner_engine.services.transfer_verify import verify_hdhive_transfer_visible
    from overlay.season_preview import read_inventory
    client = Cloud115Client()
    try:
        paths = await asyncio.wait_for(read_inventory(client, submission['share_code'], submission['receive_code']), timeout=60)
        reason = _verify_files(paths, job, baseline, expected)
        from app.routers import media_request as m
        with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
            expected_source = job.get('_quick_source') or _details(job).get('source')
            for season in submission.get('seasons') or [job['season']]:
                current = conn.execute('SELECT status FROM media_requests WHERE tmdb_id=? AND season=?', (job['tmdb_id'], season)).fetchone()
                latest = conn.execute("SELECT source FROM media_request_events WHERE tmdb_id=? AND season=? "
                                      "AND event_type IN ('submitted','update_submitted','quick_import_requested') ORDER BY id DESC LIMIT 1",
                                      (job['tmdb_id'], season)).fetchone()
                if not current or int(current['status']) != 0 or not latest or latest['source'] != expected_source:
                    raise ValueError('工单或上传链接已变化，停止自动转存')
        if not service._job_still_processing(job['id']):
            raise ValueError('工单状态已变化，停止自动转存')
        folder_info = await resolve_hdhive_category_folder(job.get('media_type'))
        folder = str(folder_info['folder_id'])
        # A network timeout may still mean 115 accepted it. Never auto-repeat a transfer.
        if not service._merge_job_details(job['id'], {'transfer_started': True, 'submission': submission,
            'quality_verification': reason, 'current_stage': '115 分享审核通过，正在转存'}, provider='cloud115'):
            raise ValueError('工单已停止，未执行转存')
        response = await client.transfer_from_share(submission['share_code'], submission['receive_code'], folder_id=folder)
        transfer_resp = response if isinstance(response, dict) else {}
        transfer_resp = dict(transfer_resp)
        accepted = bool(transfer_resp.get('state'))
        if accepted:
            service._merge_job_details(job['id'], {
                'transfer_accepted': True, 'transfer_target_folder': folder,
                'transfer_target_folder_path': folder_info['path'],
                'current_stage': '115 已接受转存，等待入库确认',
            }, provider='cloud115')
        transfer_resp['data'] = dict(transfer_resp.get('data') or {})
        transfer_resp['data'].update({
            '_target_folder': folder,
            '_target_folder_path': folder_info['path'],
            '_share_code': submission['share_code'],
            '_receive_code': submission['receive_code'],
        })
        # 115 may return state=false for an already received share, while the
        # file is actually present in the target folder. Verify the destination
        # before sending a false failure to manual review.
        try:
            verification = await verify_hdhive_transfer_visible(
                {'title': job['title']}, transfer_resp, attempts=3, delay_seconds=2)
        except Exception:
            if not accepted:
                raise
            # Acceptance has already been persisted. A listing failure must
            # not turn an approved request back into another transfer action.
            verification = {'ok': False, 'message': '115 文件落地暂未核验'}
        if not verification.get('ok') and not transfer_resp.get('state'):
            api_message = str(transfer_resp.get('error') or transfer_resp.get('message') or '').strip()
            raise ValueError(
                f'115 未确认转存成功；{api_message or verification.get("message") or "已停止自动重试，请管理员核验"}')
        return reason, folder, verification
    finally:
        await client.close()


def _process_quick(service, job):
    from app.routers import media_request as m
    try:
        details = _details(job)
        if details.get('transfer_started') and not details.get('transfer_accepted'):
            raise ValueError('上次 115 转存结果待核验，禁止重复自动转存')
        with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
            source = details.get('source', '')
            event = conn.execute("SELECT source, details FROM media_request_events WHERE tmdb_id=? AND season=? AND source=? AND event_type='quick_import_requested' ORDER BY id DESC LIMIT 1",
                (job['tmdb_id'], job['season'], source)).fetchone()
            # The generic admin retry endpoint rewrites the job source to
            # ``admin_retry``. Keep quick import retries attached to the latest
            # user supplied share instead of losing the submission metadata.
            if not event:
                event = conn.execute("SELECT source, details FROM media_request_events WHERE tmdb_id=? AND season=? AND event_type='quick_import_requested' ORDER BY id DESC LIMIT 1",
                    (job['tmdb_id'], job['season'])).fetchone()
        if not event:
            raise ValueError('缺少用户提供的 115 分享，等待管理员处理')
        submission = json.loads(event['details'])
        parse_share(submission['share_url'], submission['receive_code'])
        if submission.get('scope') == 'episode':
            raise ValueError('单集转存已进入工单，等待管理员处理')
        audit_job = dict(job)
        audit_job['_quick_source'] = event['source']
        raw_seasons = submission.get('seasons') or [job['season']]
        requested_seasons = sorted({int(s) for s in raw_seasons if int(s) > 0})
        if details.get('transfer_accepted'):
            previous = details.get('submission') or {}
            folder = str(details.get('transfer_target_folder') or '')
            if not folder or previous.get('share_code') != submission.get('share_code'):
                raise ValueError('已接受转存的记录与当前分享不一致，请管理员核验')
            reason = str(details.get('quality_verification') or '115 分享审核已通过')
            verification = {'ok': bool(details.get('transfer_verified'))}
        else:
            baseline, expected = _library_baseline(job)
        if not details.get('transfer_accepted') and len(requested_seasons) > 1:
            from app.routers import media_request as m
            tv_details = m.get_tv_details(int(job['tmdb_id']))
            expected_by_season = {int(s.get('season_number') or 0): int(s.get('episode_count') or 0)
                                  for s in tv_details.get('seasons', [])} if tv_details.get('status') == 'success' else {}
            audit_job.update(_quick_seasons=requested_seasons, _expected_by_season=expected_by_season)
        if not details.get('transfer_accepted'):
            reason, folder, verification = asyncio.run(_audit_and_transfer(service, audit_job, submission, baseline, expected))
        verified = bool(verification.get('ok'))
        stage = ('115 文件落地已确认，等待媒体入库' if verified
                 else '115 已接受转存，等待入库确认；文件落地待核验，请勿重复转存')
        with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
            completed_seasons = requested_seasons if len(requested_seasons) > 1 else [job['season']]
            conn.execute('BEGIN IMMEDIATE')
            active_job = conn.execute('SELECT status FROM request_auto_jobs WHERE id=?', (job['id'],)).fetchone()
            if not active_job or active_job['status'] != 'processing':
                raise ValueError('115 已接受转存，但工单已由其他操作接管，请核验入库状态')
            for completed_season in completed_seasons:
                current = conn.execute('SELECT status FROM media_requests WHERE tmdb_id=? AND season=?',
                                       (job['tmdb_id'], completed_season)).fetchone()
                latest = conn.execute("SELECT source FROM media_request_events WHERE tmdb_id=? AND season=? "
                                      "AND event_type IN ('submitted','update_submitted','quick_import_requested') ORDER BY id DESC LIMIT 1",
                                      (job['tmdb_id'], completed_season)).fetchone()
                if not current or int(current['status']) not in (0, 7) or not latest or latest['source'] != event['source']:
                    raise ValueError('115 已接受转存，但工单或上传链接已变化，请管理员核验')
            for completed_season in completed_seasons:
                updated = conn.execute("UPDATE media_requests SET status=7, updated_at=datetime('now') WHERE tmdb_id=? AND season=? AND status=0",
                                       (job['tmdb_id'], completed_season)).rowcount
                if not updated:
                    continue
                m.record_request_event(job['tmdb_id'], completed_season,
                'quick_import_transferred' if verified else 'quick_import_transfer_accepted', from_status=0, to_status=7 if updated else None,
                source=SOURCE, actor_name='115 自动审核', message=stage + '；' + reason,
                details={'share_url': submission['share_url'], 'folder_id': folder, 'seasons': completed_seasons,
                         'transfer_accepted': True, 'transfer_verified': verified}, conn=conn)
        service._transition(job['id'], 'waiting_library', provider='cloud115',
            details={'current_stage': stage, 'quality_verification': reason,
                     'transfer_accepted': True, 'transfer_target_folder': folder,
                     'transfer_verified': verified})
        notify_job = job
        if len(completed_seasons) > 1:
            # The shared notifier appends one numeric season. Put the grouped
            # range in the title and suppress that suffix so TG shows S1–S3.
            notify_job = dict(job)
            notify_job['title'] = f"{job.get('title') or ''} S{completed_seasons[0]}–S{completed_seasons[-1]}"
            notify_job['season'] = 0
        service._notify_admin_auto(notify_job, '115 分享已转存' if verified else '115 已接受转存', reason + '\n' + stage)
    except Exception as exc:
        logger.warning('[REQUEST-QUICK-IMPORT] job=%s requires manual review: %s', job.get('id'), type(exc).__name__)
        service._mark_manual_required(job, str(exc)[:500] or '115 分享审核失败，等待管理员处理')


def _quick_import_submission(tmdb_id, season, media_request, event_id: int = 0):
    with media_request.get_db_connection(media_request.SYSTEM_DB_PATH) as conn:
        item = conn.execute('SELECT title FROM media_requests WHERE tmdb_id=? AND season=?',
                            (tmdb_id, season)).fetchone()
        if event_id:
            event = conn.execute("""SELECT event_type, source, details, created_at
                FROM media_request_events WHERE id=? AND tmdb_id=? AND season=?
                  AND event_type='quick_import_requested'""",
                (int(event_id), tmdb_id, season)).fetchone()
        else:
            event = conn.execute("""SELECT event_type, source, details, created_at
                FROM media_request_events WHERE tmdb_id=? AND season=?
                  AND event_type IN ('submitted', 'update_submitted', 'quick_import_requested')
                ORDER BY id DESC LIMIT 1""", (tmdb_id, season)).fetchone()
    if not item or not event or event['event_type'] != 'quick_import_requested' or str(event['source'] or '').split(':', 1)[0] != SOURCE:
        raise HTTPException(status_code=404, detail='没有找到这张工单的快速入库分享')
    try:
        submission = json.loads(event['details'] or '{}')
        share = parse_share(submission.get('share_url'), submission.get('receive_code') or '')
    except (ValueError, TypeError, AttributeError):
        raise HTTPException(status_code=422, detail='工单中的分享信息不完整，请查看工单时间线')
    return dict(share, title=item['title'], submitted_at=event['created_at'])


def _json_object(value):
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or not value.strip():
        return {}
    try:
        parsed = json.loads(value)
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _hdhive_job_share(tmdb_id, season, media_request):
    """Return the persisted 115 share produced by an automatic HDHive job.

    Automatic requests must not trigger a new unlock or transfer just to show
    their files.  The dispatcher already stores the successful unlock result;
    this helper only reads that result and accepts official 115 hosts through
    the same strict parser used by user-submitted shares.
    """
    try:
        with media_request.get_db_connection(media_request.SYSTEM_DB_PATH) as conn:
            jobs = conn.execute(
                "SELECT id, title, status, details, updated_at "
                "FROM request_auto_jobs WHERE tmdb_id=? AND season=? "
                "AND provider='hdhive' ORDER BY id DESC LIMIT 8",
                (tmdb_id, season),
            ).fetchall()
            for job in jobs:
                details = _details(job)
                unlock_id = details.get('hdhive_job_id')
                try:
                    unlock_id = int(unlock_id)
                except (TypeError, ValueError):
                    continue
                unlock = conn.execute(
                    "SELECT status, result_data, updated_at FROM hdhive_unlock_jobs WHERE id=?",
                    (unlock_id,),
                ).fetchone()
                if not unlock or str(unlock['status'] or '').lower() != 'success':
                    continue
                result = _json_object(unlock['result_data'])
                full_url = result.get('full_url') or result.get('url')
                try:
                    share = parse_share(
                        full_url,
                        result.get('access_code') or result.get('receive_code') or '',
                    )
                except (ValueError, TypeError, AttributeError):
                    continue
                return dict(
                    share,
                    title=result.get('title') or job['title'] or '',
                    submitted_at=unlock['updated_at'] or job['updated_at'],
                    source='hdhive',
                )
    except Exception:
        logger.exception('[REQUEST-QUICK-IMPORT] HDHive file-share lookup failed')
    return None


async def _quick_import_file_page(client, share, cid, offset):
    response = await client.get_share_snap(share['share_code'], share['receive_code'],
                                          cid=cid, offset=offset, limit=100)
    if not isinstance(response, dict) or not response.get('state'):
        raise HTTPException(status_code=502, detail='115 文件列表读取失败，请检查分享是否有效或稍后重试')
    data = response.get('data') or {}
    if not isinstance(data, dict) or not isinstance(data.get('list'), list):
        raise HTTPException(status_code=502, detail='115 返回的文件列表格式异常')
    try:
        count = int(data['count'])
        if count < 0 or (not data['list'] and offset < count):
            raise ValueError('incomplete page')
        files = []
        for index, item in enumerate(data['list']):
            name = str(item.get('n') or item.get('name') or '').strip()
            is_dir = str(item.get('fc', '1')) == '0' or bool(item.get('cid') and not item.get('fid'))
            file_id = str(item.get('cid') or '') if is_dir else str(item.get('fid') or index)
            if not name or (is_dir and (file_id == '0' or not re.fullmatch(r'\d{1,25}', file_id))):
                raise ValueError('invalid item')
            files.append({'id': file_id, 'name': name, 'is_dir': is_dir,
                          'size': max(0, int(item.get('s') or item.get('size') or 0))})
    except (KeyError, ValueError, TypeError, AttributeError):
        raise HTTPException(status_code=502, detail='115 返回的文件或分页信息不完整')
    return {'items': files, 'total': count, 'offset': offset, 'page_size': 100, 'cid': cid}


async def quick_import_files(tmdb_id: int, season: int, cid: str = '0', offset: int = 0,
                             source: str = 'quick_import', event_id: int = 0,
                             user=Depends(require_requests_read)):
    """Read shares for authorized request managers without enqueueing transfers."""
    from app.routers import media_request as m
    from overlay.refiner_engine.services.cloud115 import Cloud115Client
    if tmdb_id <= 0 or season < 0 or offset < 0 or not re.fullmatch(r'\d{1,25}', cid):
        raise HTTPException(status_code=400, detail='目录或分页参数无效')
    source = str(source or 'quick_import').strip().lower()
    if source not in {'quick_import', 'hdhive'}:
        raise HTTPException(status_code=400, detail='文件来源无效')
    if source == 'hdhive':
        share = _hdhive_job_share(tmdb_id, season, m)
        if not share:
            raise HTTPException(status_code=404, detail='没有找到这张工单的影巢转存分享')
    else:
        share = _quick_import_submission(tmdb_id, season, m, event_id=event_id)
    client = Cloud115Client()
    try:
        page = await asyncio.wait_for(_quick_import_file_page(client, share, cid, offset), timeout=25)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail='读取 115 文件列表超时，请稍后重试')
    except HTTPException:
        raise
    except Exception as exc:
        logger.warning('[REQUEST-QUICK-IMPORT] file preview failed tmdb=%s season=%s error=%s',
                       tmdb_id, season, type(exc).__name__)
        raise HTTPException(status_code=502, detail='暂时无法读取链接文件，请稍后重试')
    finally:
        await client.close()
    return {'status': 'success', 'data': dict(page, share_url=share['share_url'],
            receive_code=share['receive_code'], title=share['title'],
            submitted_at=share['submitted_at'], source=share.get('source', source))}




async def _filtered_request_endpoint(request: Request, user=Depends(require_admin), page: int = 1,
                                     page_size: int = 50, status_filter: str = 'all',
                                     search: str = '', sort: str = 'status_asc'):
    """Filter the expanded request rows so same-season episode cards stay independent."""
    from app.routers import media_request as m
    # A media_requests row is keyed by TMDB id and season. It cannot represent
    # several episode-only submissions from that season, so load the rich rows
    # first, expand durable submissions, then apply the requested UI filter.
    data = m.get_all_requests(request, user, 1, 1000, 'all', search, sort)
    data = _refresh_request_wait_times(_mark_quick_import_rows(data))
    rows = data.get('data') or []
    data['counts'] = recount_request_rows(rows)
    wanted = str(status_filter or 'all').strip().lower()
    if wanted in {'new', 'update'}:
        want_update = wanted == 'update'
        rows = [row for row in rows if bool(row.get('is_update')) is want_update]
    elif wanted == 'overdue':
        rows = [row for row in rows if bool(row.get('overdue'))]
    elif wanted.isdigit():
        rows = [row for row in rows if int(row.get('status') or 0) == int(wanted)]
    page = max(1, int(page or 1))
    page_size = max(1, min(200, int(page_size or 50)))
    start = (page - 1) * page_size
    data.update(data=rows[start:start + page_size], total=len(rows), page=page, page_size=page_size)
    return data
def _refresh_request_wait_times(data):
    """Calculate live wait/overdue values from naive local timestamps."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    local_zone = ZoneInfo("Asia/Shanghai")
    now_local = datetime.now(local_zone)
    active = {0, 1, 4, 7}

    def parse(value):
        if not value:
            return None
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            return (parsed.replace(tzinfo=local_zone) if parsed.tzinfo is None
                    else parsed.astimezone(local_zone))
        except (TypeError, ValueError):
            return None

    for row in list((data or {}).get("data") or []):
        created = parse(row.get("created_at"))
        due = parse(row.get("sla_due_at"))
        unfinished = int(row.get("status") or 0) in active
        row["wait_seconds"] = max(0, int((now_local - created).total_seconds())) if created and unfinished else 0
        row["overdue"] = bool(unfinished and due and now_local > due)
    return data


def _sync_quick_approval_statuses():
    """Keep the quick-import stage aligned after the library marks a request complete."""
    from app.routers import media_request as m
    try:
        with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
            conn.execute("""UPDATE request_quick_approvals
                SET status='completed', message='115 已入库', updated_at=datetime('now')
                WHERE status='waiting_library'
                  AND EXISTS (
                      SELECT 1 FROM media_requests r
                      WHERE r.tmdb_id=request_quick_approvals.tmdb_id
                        AND r.season=request_quick_approvals.season
                        AND r.status=2
                  )""")
            from .admin_quick_approval import repair_failed_before_transfer
            repair_failed_before_transfer(conn, m.record_request_event)
    except Exception:
        # Keep the request list available if an older database has not created
        # the optional quick-import table yet.
        return


def _normalize_quick_import_request_types():
    """Move legacy quick-import rows out of the generic 追新 request type."""
    from app.routers import media_request as m
    with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
        conn.execute("""UPDATE media_requests
            SET request_type='new', episodes=''
            WHERE request_type='update'
              AND EXISTS (
                  SELECT 1 FROM media_request_events e
                  WHERE e.tmdb_id=media_requests.tmdb_id
                    AND e.season=media_requests.season
                    AND e.event_type='quick_import_requested'
              )""")


def _quick_submission_details(event) -> dict[str, Any]:
    try:
        details = json.loads(event['details'] or '{}')
    except (TypeError, ValueError):
        return {}
    return details if isinstance(details, dict) else {}


def _quick_card_status(conn, event, base_status: int) -> int:
    """Derive a card status from its own submission source, not the season row."""
    source = str(event['source'] or '')
    details = _quick_submission_details(event)
    scope = str(details.get('scope') or 'season')
    if int(base_status or 0) == 2 and scope != 'episode':
        return 2
    approval = conn.execute(
        "SELECT status,transfer_started FROM request_quick_approvals WHERE source=?",
        (source,),
    ).fetchone()
    if approval:
        status = str(approval['status'] or '').lower()
        if status == 'completed':
            return 2
        if status == 'waiting_library':
            return 7
        if status in {'queued', 'processing', 'uncertain', 'conflict'}:
            return 4
        if status == 'failed':
            return 4 if int(approval['transfer_started'] or 0) else 0
    transferred = conn.execute(
        "SELECT 1 FROM media_request_events "
        "WHERE tmdb_id=? AND season=? AND source=? "
        "AND event_type IN ('quick_import_transferred','quick_import_transfer_accepted') LIMIT 1",
        (int(event['tmdb_id']), int(event['season']), source),
    ).fetchone()
    if transferred:
        return 2 if int(base_status or 0) == 2 else 7
    return 3 if int(base_status or 0) == 3 else 0


def _expand_quick_import_rows(rows: list[dict[str, Any]], conn) -> list[dict[str, Any]]:
    """Expand durable quick-import submissions before admin-card rendering.

    Episode submissions share one media_requests row per season. Each source
    therefore becomes its own virtual card while season-level shares remain one
    grouped card, preserving the previous multi-season behaviour.
    """
    if not rows:
        return rows
    keys = {(int(row.get('tmdb_id') or 0), int(row.get('season') or 0)) for row in rows}
    events_by_key: dict[tuple[int, int], list[tuple[dict[str, Any], Any]]] = {}
    for row in rows:
        key = (int(row.get('tmdb_id') or 0), int(row.get('season') or 0))
        if key in events_by_key:
            continue
        events = conn.execute(
            "SELECT id,tmdb_id,season,event_type,source,actor_id,actor_name,details,created_at "
            "FROM media_request_events WHERE tmdb_id=? AND season=? "
            "AND event_type='quick_import_requested' ORDER BY id",
            key,
        ).fetchall()
        events_by_key[key] = [(row, event) for event in events]
    if not keys or not any(events_by_key.values()):
        return rows

    tmdb_ids = tuple(sorted({tmdb_id for tmdb_id, _ in keys}))
    all_events = conn.execute(
        "SELECT id,tmdb_id,season,event_type,source,actor_id,actor_name,details,created_at "
        "FROM media_request_events WHERE event_type='quick_import_requested' "
        "AND tmdb_id IN (%s) ORDER BY id" % ','.join('?' for _ in tmdb_ids),
        tmdb_ids,
    ).fetchall()
    groups: dict[str, list[tuple[dict[str, Any], Any]]] = {}
    sources_by_key: dict[tuple[int, int], list[str]] = {}
    base_by_key = {
        (int(row.get('tmdb_id') or 0), int(row.get('season') or 0)): row
        for row in rows
    }
    for event in all_events:
        source = str(event['source'] or '')
        if not source.startswith(SOURCE + ':'):
            continue
        key = (int(event['tmdb_id']), int(event['season']))
        if key not in keys:
            continue
        groups.setdefault(source, []).append((base_by_key[key], event))
        sources_by_key.setdefault(key, []).append(source)

    # A retried episode often creates another submission while the operator is
    # still looking at the old card. Show one card per target episode, preferring
    # a submission already accepted by the transfer worker over a fresh retry.
    episode_winners: dict[tuple[int, int, int], tuple[int, int, str]] = {}
    suppressed_sources: set[str] = set()
    for source, candidates in groups.items():
        details = _quick_submission_details(candidates[0][1])
        if str(details.get('scope') or '') != 'episode':
            continue
        episodes = [int(value) for value in (details.get('episodes') or [])
                    if str(value).isdigit()]
        if len(episodes) != 1:
            continue
        base, event = max(candidates, key=lambda item: int(item[1]['id']))
        key = (int(event['tmdb_id']), int(event['season']), episodes[0])
        status = _quick_card_status(conn, event, int(base.get('status') or 0))
        stage_rank = 2 if status in {2, 7} else 1 if status == 4 else 0
        rank = (stage_rank, int(event['id']), source)
        current = episode_winners.get(key)
        if current and current[:2] >= rank[:2]:
            suppressed_sources.add(source)
        else:
            if current:
                suppressed_sources.add(current[2])
            episode_winners[key] = rank

    emitted_sources: set[str] = set()
    expanded: list[dict[str, Any]] = []
    quick_keys = set(sources_by_key)
    for original in rows:
        key = (int(original.get('tmdb_id') or 0), int(original.get('season') or 0))
        if key not in quick_keys:
            expanded.append(original)
            continue
        key_cards: list[dict[str, Any]] = []
        for source in sources_by_key.get(key, []):
            if source in emitted_sources or source in suppressed_sources:
                continue
            emitted_sources.add(source)
            candidates = sorted(groups[source], key=lambda item: int(item[1]['season']))
            details = _quick_submission_details(candidates[0][1])
            scope = str(details.get('scope') or 'season')
            episode_events = candidates
            if scope != 'episode':
                episode_events = candidates[:1]
            for base, event in episode_events:
                card = dict(base)
                card['quick_submission_id'] = int(event['id'])
                card['quick_source'] = source
                card['quick_scope'] = scope
                card['quick_episodes'] = [int(value) for value in (details.get('episodes') or [])
                                          if str(value).isdigit()]
                card['quick_seasons'] = sorted({int(value) for value in (details.get('seasons') or [event['season']])
                                                if str(value).isdigit()})
                card['created_at'] = event['created_at'] or card.get('created_at')
                card['requested_by'] = event['actor_name'] or card.get('requested_by') or ''
                card['request_type'] = 'new'
                card['is_update'] = False
                card['is_quick_import'] = True
                card['status'] = _quick_card_status(conn, event, int(card.get('status') or 0))
                approval = conn.execute(
                    "SELECT id,status,message,transfer_started FROM request_quick_approvals WHERE source=?",
                    (source,),
                ).fetchone()
                card['quick_approval'] = dict(approval) if approval else None
                key_cards.append(card)
        if key_cards and all(card.get('quick_scope') == 'episode' for card in key_cards):
            key_cards.sort(key=lambda card: (
                int((card.get('quick_episodes') or [0])[0]),
                int(card.get('quick_submission_id') or 0),
            ))
            group = dict(key_cards[0])
            group['quick_submissions'] = key_cards
            group['quick_group_count'] = len(key_cards)
            group['quick_episodes'] = sorted({
                int(episode)
                for card in key_cards
                for episode in (card.get('quick_episodes') or [])
            })
            statuses = [int(card.get('status') or 0) for card in key_cards]
            if 0 in statuses:
                group['status'] = 0
            elif 4 in statuses:
                group['status'] = 4
            elif all(status == 2 for status in statuses):
                group['status'] = 2
            elif 7 in statuses:
                group['status'] = 7
            else:
                group['status'] = statuses[0]
            pending = [card for card in key_cards if int(card.get('status') or 0) == 0]
            group['quick_submission_id'] = int((pending or key_cards)[0]['quick_submission_id'])
            group['quick_approval'] = (pending or key_cards)[0].get('quick_approval')
            group['quick_group_pending'] = len(pending)
            expanded.append(group)
        else:
            expanded.extend(key_cards)
    return expanded


def _mark_quick_import_rows(data):
    """Annotate admin rows so the UI can hide the MoviePilot action."""
    from app.routers import media_request as m
    _sync_quick_approval_statuses()
    rows = list((data or {}).get('data') or [])
    if not rows:
        return data
    keys = {(int(row.get('tmdb_id') or 0), int(row.get('season') or 0)) for row in rows}
    marks = set()
    with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
        for tmdb_id, season in keys:
            if conn.execute(
                "SELECT 1 FROM media_request_events WHERE tmdb_id=? AND season=? "
                "AND event_type='quick_import_requested' LIMIT 1", (tmdb_id, season)
            ).fetchone():
                marks.add((tmdb_id, season))
    for row in rows:
        key = (int(row.get('tmdb_id') or 0), int(row.get('season') or 0))
        row['is_quick_import'] = key in marks
        auto_job = row.get('auto_job') or {}
        row['hdhive_file_available'] = (
            str(auto_job.get('provider') or '').strip().lower() == 'hdhive'
            and _hdhive_job_share(key[0], key[1], m) is not None
        )
    with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
        for row in rows:
            if not row.get('is_quick_import'):
                continue
        data['data'] = _expand_quick_import_rows(rows, conn)
    from .admin_quick_approval import annotate
    data = annotate(data)
    return data


def _quick_submission_exists(tmdb_id, season) -> bool:
    from app.routers import media_request as m
    with m.get_db_connection(m.SYSTEM_DB_PATH) as conn:
        return bool(conn.execute(
            "SELECT 1 FROM media_request_events WHERE tmdb_id=? AND season=? "
            "AND event_type='quick_import_requested' LIMIT 1",
            (int(tmdb_id or 0), int(season or 0))).fetchone())


_REQUEST_LIBRARY_LINK_CACHE: dict[str, tuple[float, str]] = {}
_REQUEST_LIBRARY_LINK_CACHE_TTL = 300.0


def _request_library_context():
    """Return the server-side Emby context used to resolve completed requests."""
    from app.routers import media_request as m
    host = str(m.cfg.get('emby_host') or '').rstrip('/')
    api_key = str(m.cfg.get('emby_api_key') or '').strip()
    if not host or not api_key:
        return None
    admin_id = str(m.get_emby_admin(host, api_key) or '').strip()
    if not admin_id:
        return None
    return m, host, admin_id, dict(m.get_emby_auth_headers())


def _request_search_titles(title: str) -> list[str]:
    title = str(title or '').strip()[:200]
    if not title:
        return []
    # Admin rows for a TV season can include a season suffix while Emby stores
    # the parent Series without it. Search both forms, then verify by TMDB ID.
    parent = re.sub(r'\s*(?:第\s*\d+\s*季|S\s*\d+)\s*$', '', title, flags=re.IGNORECASE).strip()
    return list(dict.fromkeys(value for value in (title, parent) if value))


def _resolve_request_library_item(item: dict[str, Any], context) -> str:
    """Resolve one request's TMDB provider ID to its Emby item ID."""
    tmdb_id = int(item.get('tmdb_id') or 0)
    media_type = str(item.get('media_type') or '').strip().lower()
    if tmdb_id <= 0 or media_type not in {'movie', 'tv'} or context is None:
        return ''
    cache_key = f'{media_type}:{tmdb_id}'
    now = time.monotonic()
    cached = _REQUEST_LIBRARY_LINK_CACHE.get(cache_key)
    if cached and now - cached[0] < _REQUEST_LIBRARY_LINK_CACHE_TTL:
        return cached[1]

    m, host, admin_id, headers = context
    target = str(tmdb_id)
    item_types = 'Movie' if media_type == 'movie' else 'Series'
    resolved = ''
    try:
        for search_term in _request_search_titles(item.get('title')):
            response = m.requests.get(
                f'{host}/emby/Users/{admin_id}/Items',
                params={
                    'IncludeItemTypes': item_types,
                    'Recursive': 'true',
                    'SearchTerm': search_term,
                    'Fields': 'ProviderIds,Name',
                    'Limit': 50,
                },
                headers=headers,
                timeout=10,
            )
            response.raise_for_status()
            payload = response.json()
            for candidate in payload.get('Items') or []:
                providers = candidate.get('ProviderIds') or {}
                if not isinstance(providers, dict):
                    continue
                provider_match = any(
                    str(value).strip() == target and
                    str(key).lower().replace('_', '') in {'tmdb', 'tmdbid', 'themoviedb', 'themoviedbid'}
                    for key, value in providers.items()
                )
                candidate_id = str(candidate.get('Id') or '').strip()
                if provider_match and re.fullmatch(r'[A-Za-z0-9_-]{1,128}', candidate_id):
                    resolved = candidate_id
                    break
            if resolved:
                break
    except Exception:
        logger.debug('[REQUEST-LIBRARY-LINK] Emby lookup failed for %s', cache_key, exc_info=True)
    if len(_REQUEST_LIBRARY_LINK_CACHE) >= 256:
        oldest = min(_REQUEST_LIBRARY_LINK_CACHE, key=lambda key: _REQUEST_LIBRARY_LINK_CACHE[key][0])
        _REQUEST_LIBRARY_LINK_CACHE.pop(oldest, None)
    _REQUEST_LIBRARY_LINK_CACHE[cache_key] = (now, resolved)
    return resolved


async def _request_library_links(request: Request, user=Depends(require_admin)):
    """Resolve completed admin request cards without exposing Emby credentials."""
    raw_items = request.query_params.get('items', '')
    try:
        parsed = json.loads(raw_items) if raw_items else []
    except (TypeError, ValueError):
        parsed = []
    if not isinstance(parsed, list):
        parsed = []
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in parsed[:40]:
        if not isinstance(raw, dict):
            continue
        try:
            tmdb_id = int(raw.get('tmdb_id') or 0)
        except (TypeError, ValueError):
            continue
        media_type = str(raw.get('media_type') or '').strip().lower()
        if tmdb_id <= 0 or media_type not in {'movie', 'tv'}:
            continue
        key = f'{media_type}:{tmdb_id}'
        if key in seen:
            continue
        seen.add(key)
        items.append({'tmdb_id': tmdb_id, 'media_type': media_type, 'title': str(raw.get('title') or '')[:200]})
    if not items:
        return {'status': 'success', 'data': {}}
    try:
        context = await asyncio.to_thread(_request_library_context)
    except Exception:
        logger.debug('[REQUEST-LIBRARY-LINK] failed to prepare Emby context', exc_info=True)
        context = None
    if context is None:
        return {'status': 'success', 'data': {}}
    resolved = await asyncio.gather(*(
        asyncio.to_thread(_resolve_request_library_item, item, context) for item in items
    ))
    return {
        'status': 'success',
        'data': {f"{item['media_type']}:{item['tmdb_id']}": item_id
                 for item, item_id in zip(items, resolved) if item_id},
    }


def _install_request_library_link_route(app):
    for route in list(app.router.routes):
        if isinstance(route, APIRoute) and route.path == '/api/manage/requests/library-links' and 'GET' in (route.methods or []):
            app.router.routes.remove(route)
    app.add_api_route('/api/manage/requests/library-links', _request_library_links,
                      methods=['GET'], include_in_schema=False)


def _remove_request_assignment_route(app) -> int:
    """Remove the deprecated manual-assignment endpoint from this build."""
    removed = 0
    for route in list(app.router.routes):
        if isinstance(route, APIRoute) and route.path == '/api/manage/requests/assign':
            app.router.routes.remove(route)
            removed += 1
    if removed:
        logger.info('[REQUEST-ADMIN] manual assignment endpoint removed routes=%s', removed)
    return removed


def _request_event_library_ids(data: Any, event_type: str) -> set[str]:
    """Return the Emby media-library IDs represented by an event.

    Prefer an explicit ``LibraryId`` from the webhook.  Older Emby webhook
    payloads omit it, so derive the *set of candidate library IDs* from the
    virtual-library locations as a compatibility fallback.  The caller only
    suppresses when every candidate ID is blocked; a shared path that also
    belongs to an unblocked library therefore remains fail-open.
    """
    from . import notification_fix_patch as notification_fix
    from .playback_library_filter_patch import (
        _normalise_path,
        _path_has_prefix,
        _runtime_resolver,
    )

    resolver = _runtime_resolver()
    library_ids = {str(library.library_id) for library in resolver.libraries()}
    matched: set[str] = set()
    sources: list[dict[str, Any]] = []
    if isinstance(data, dict):
        sources.append(data)
        for key in ('series_info', 'Item'):
            value = data.get(key)
            if isinstance(value, dict):
                sources.append(value)
        episodes = data.get('episodes')
        if isinstance(episodes, list) and episodes and isinstance(episodes[0], dict):
            sources.append(episodes[0])
    item = notification_fix._library_event_item(data, event_type)
    if isinstance(item, dict):
        sources.append(item)
    for source in sources:
        candidate = str(source.get('LibraryId') or '').strip()
        if candidate in library_ids:
            matched.add(candidate)
    if matched:
        return matched

    paths: list[str] = []
    for source in sources:
        path = _normalise_path(source.get('Path'))
        if path and path not in paths:
            paths.append(path)
        media_sources = source.get('MediaSources')
        if isinstance(media_sources, (list, tuple)):
            for media_source in media_sources:
                if not isinstance(media_source, dict):
                    continue
                path = _normalise_path(media_source.get('Path'))
                if path and path not in paths:
                    paths.append(path)
    for path in paths:
        for library in resolver.libraries():
            if any(_path_has_prefix(path, location) for location in library.locations):
                matched.add(str(library.library_id))
    return matched


def _install_request_library_block_overlap_patch() -> bool:
    """Apply blocked-library matching using explicit Emby library IDs only."""
    try:
        from app.core.config import cfg
        from . import notification_fix_patch as notification_fix
        from .library_block_notify_patch import blocked_library_ids

        original = getattr(notification_fix, '_run_library_handler_with_filter', None)
        if not callable(original) or getattr(original, '__ep_library_block_overlap__', False):
            return False

        def blocked_overlaps_first(handler, data, event_type, *args, **kwargs):
            config = kwargs.get('config') or cfg
            blocked = blocked_library_ids(config)
            if blocked:
                try:
                    from .library_block_guard import resolve_now
                    matched = resolve_now(_request_event_library_ids, data, event_type)
                except Exception:
                    logger.exception('[EP-LIBRARY-BLOCK] library_id_resolve_failed event=%s', event_type)
                    from .library_block_guard import defer as defer_library_block
                    emit = getattr(
                        original,
                        '__ep_library_block_notify_original__',
                        original,
                    )
                    return defer_library_block(
                        handler,
                        data,
                        event_type,
                        args,
                        kwargs,
                        resolve=_request_event_library_ids,
                        blocked=blocked,
                        emit=emit,
                        reason='overlap_resolve_failed',
                    )
                if matched and matched.issubset(blocked):
                    logger.info(
                        '[EP-LIBRARY-BLOCK] notification_suppressed_library_ids event=%s libraries=%s',
                        event_type,
                        ','.join(sorted(matched)),
                    )
                    return None
            return original(handler, data, event_type, *args, **kwargs)

        blocked_overlaps_first.__ep_library_block_overlap__ = True
        blocked_overlaps_first.__ep_library_block_overlap_original__ = original
        notification_fix._run_library_handler_with_filter = blocked_overlaps_first
        return True
    except Exception:
        logger.exception('[EP-LIBRARY-BLOCK] overlap_patch_install_failed')
        return False


_ORIGINAL_MANAGE_REQUEST_ACTION = None
_ORIGINAL_BATCH_MANAGE_ACTION = None


def _guard_manage_request_action(data: AdminActionModel, request: Request, user=Depends(require_admin)):
    if str(data.action or '').lower() in {'approve', 'moviepilot', 'mp'} and _quick_submission_exists(data.tmdb_id, data.season):
        return {'status': 'error', 'message': '该工单属于用户上传专属链路，禁止推送 MoviePilot'}
    return _ORIGINAL_MANAGE_REQUEST_ACTION(data, request, user)


def _guard_batch_manage_action(data: BulkAdminActionModel, request: Request, user=Depends(require_admin)):
    if str(data.action or '').lower() in {'approve', 'moviepilot', 'mp'}:
        for item in data.items or []:
            if _quick_submission_exists(item.get('tmdb_id'), item.get('season', 0)):
                return {'status': 'error', 'message': '批量操作包含用户上传专属链路，禁止推送 MoviePilot'}
    return _ORIGINAL_BATCH_MANAGE_ACTION(data, request, user)


def _install_moviepilot_guard(app):
    global _ORIGINAL_MANAGE_REQUEST_ACTION, _ORIGINAL_BATCH_MANAGE_ACTION
    if getattr(app.state, 'quick_import_mp_guard', False):
        return
    from app.routers import media_request as m
    _ORIGINAL_MANAGE_REQUEST_ACTION = m.manage_request_action
    _ORIGINAL_BATCH_MANAGE_ACTION = m.batch_manage_action
    for route in list(app.router.routes):
        if isinstance(route, APIRoute) and route.path == '/api/manage/requests/action' and 'POST' in (route.methods or []):
            app.router.routes.remove(route)
        if isinstance(route, APIRoute) and route.path == '/api/manage/requests/batch' and 'POST' in (route.methods or []):
            app.router.routes.remove(route)
    app.add_api_route('/api/manage/requests/action', _guard_manage_request_action, methods=['POST'])
    app.add_api_route('/api/manage/requests/batch', _guard_batch_manage_action, methods=['POST'])
    app.state.quick_import_mp_guard = True


def _install_request_type_filter_fix(app):
    if getattr(app.state, 'request_type_filter_fix', False):
        return
    for route in list(app.router.routes):
        if isinstance(route, APIRoute) and route.path == '/api/manage/requests' and 'GET' in (route.methods or []):
            app.router.routes.remove(route)
            app.add_api_route('/api/manage/requests', _filtered_request_endpoint, methods=['GET'])
            app.state.request_type_filter_fix = True
            return


def install_request_quick_import(app: Any | None = None) -> bool:
    if app is None:
        from app.main import app as main_app
        app = main_app
    try:
        from .admin_quick_approval import install as install_admin_quick_approval
        install_admin_quick_approval(app)
        _normalize_quick_import_request_types()
        from app.services.request_auto_service import RequestAutoService
        if not getattr(RequestAutoService, '_user_115_quick_import', False):
            original_process = RequestAutoService._process_job
            def process(self, job, settings):
                if _is_quick(job):
                    return _process_quick(self, job)
                return original_process(self, job, settings)
            RequestAutoService._process_job = process
            RequestAutoService._user_115_quick_import = True
        app.router.routes = [r for r in app.router.routes if not (isinstance(r, APIRoute) and r.path == '/api/requests/quick-transfer' and 'POST' in (r.methods or []))]
        app.add_api_route('/api/requests/quick-transfer', quick_transfer, methods=['POST'], include_in_schema=False)
        files_path = '/api/manage/requests/{tmdb_id}/{season}/quick-import-files'
        app.router.routes = [r for r in app.router.routes if not (isinstance(r, APIRoute) and r.path == files_path and 'GET' in (r.methods or []))]
        app.add_api_route(files_path, quick_import_files, methods=['GET'], include_in_schema=False)
        _install_request_library_link_route(app)
        _remove_request_assignment_route(app)
        _install_request_library_block_overlap_patch()
        _install_request_type_filter_fix(app)
        _install_moviepilot_guard(app)
        app.state.request_quick_import = 'user_115'
        logger.info('[REQUEST-QUICK-IMPORT] user-supplied 115 links installed')
        return True
    except Exception:
        logger.exception('[REQUEST-QUICK-IMPORT] install failed')
        return False

class FCloudPanPlugin(PluginBase):
    id = "fcloudpan"
    name = "FCloudPan 资源中心"
    description = "接入 FCloudPan 开发者 API，搜索资源并处理 115 转存链接"
    icon = "fa-cloud"
    icon_color = "from-cyan-500 to-blue-500"
    version = "1.0.0"
    author = "MediaHub"
    pro_only = False
    panel_enabled = False
    # The public developer API has one stable resource browser endpoint. Keep
    # this internal so users only configure the connection and never have to
    # guess an implementation detail.
    SEARCH_PATH = "/api/cloud/explore"

    def _encrypt_config_fields(self, config: dict[str, Any]) -> dict[str, Any]:
        # This option was user-editable in an older build. It is now an
        # implementation detail and must not survive a subsequent save.
        config.pop("search_path", None)
        for key in ('api_token', 'read_api_token'):
            if key not in config:
                continue
            token = str(config.get(key) or '').strip()
            if '•' in token or token == '********':
                config.pop(key, None)
            elif token and not token.startswith(('gAAAA', 'ENC2:')):
                config[key] = self.encrypt_field(token)
            else:
                config[key] = token
        return config

    def get_config_schema(self):
        return [
            {"key": "base_url", "label": "API 地址", "type": "url",
             "placeholder": "https://fcloudpan.com",
             "hint": "填写 FCloudPan 开发者中心显示的 API 根地址"},
            {"key": "api_token", "label": "写入 / 主 API Key", "type": "password",
             "placeholder": "用于执行签到和转发",
             "hint": "签到需要 account:write 权限"},
            {"key": "read_api_token", "label": "读取 API Key（可选）", "type": "password",
             "placeholder": "留空时使用主 API Key",
             "hint": "查询账户与记录需要 account:read，账户名称需要 community:read"},
        ]

    def _token(self, key: str = "api_token") -> str:
        value = str(self._get_config().get(key) or "").strip()
        if value.startswith(("gAAAA", "ENC2:")):
            try:
                return self.decrypt_field(value)
            except Exception:
                return ""
        return value

    def _read_token(self) -> str:
        # Never expose either credential to the page or silently switch a
        # failed read credential to the write credential.
        key = 'read_api_token' if self._get_config().get('read_api_token') else 'api_token'
        return self._token(key)


def _base_url(plugin: FCloudPanPlugin) -> str:
    value = str(plugin._get_config().get("base_url") or "https://fcloudpan.com").strip()
    parsed = urlparse(value)
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise HTTPException(status_code=400, detail="FCloudPan API 地址无效")
    return value.rstrip("/") + "/"


def _project_urlopen(request: UrlRequest, timeout: int = 20):
    """Use EmbyPulse's configured outbound proxy for third-party APIs."""
    try:
        from app.core.config import cfg
        proxy = str(cfg.get("proxy_url") or "").strip()
    except Exception:
        proxy = ""
    if proxy:
        opener = build_opener(ProxyHandler({"http": proxy, "https": proxy}))
        return opener.open(request, timeout=timeout)
    return urlopen(request, timeout=timeout)


def _install_routes(plugin: FCloudPanPlugin) -> None:
    account_cache: dict[str, Any] = {"expires_at": 0.0, "data": None, "fingerprint": ""}
    def api_json(path: str, *, method: str = "GET", payload: dict[str, Any] | None = None,
                 token_override: str | None = None) -> Any:
        token = token_override if token_override is not None else (plugin._read_token() if method == 'GET' else plugin._token())
        if not token:
            raise HTTPException(status_code=400, detail="请先配置 API Token")
        target = urljoin(_base_url(plugin), path.lstrip("/"))
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json",
                   "User-Agent": "Mozilla/5.0 EmbyPulse/1.0"}
        data = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(payload).encode("utf-8")
        try:
            with _project_urlopen(UrlRequest(target, data=data, headers=headers, method=method), timeout=20) as response:
                result = json.loads(response.read().decode("utf-8"))
            if not isinstance(result, dict):
                raise HTTPException(status_code=502, detail="FCloudPan 返回格式异常")
            if result.get('code', 0) not in (0, '0'):
                raise HTTPException(status_code=502, detail=str(result.get('message') or 'FCloudPan 操作失败'))
            return result
        except HTTPError as exc:
            try:
                detail = json.loads(exc.read().decode("utf-8")).get("message")
            except Exception:
                detail = None
            raise HTTPException(status_code=exc.code, detail=detail or f"FCloudPan 返回 HTTP {exc.code}") from exc
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"FCloudPan 请求失败: {type(exc).__name__}") from exc

    from .studio_checkin_scheduler import CheckinService
    plugin._checkin_service = CheckinService(SYSTEM_DB_PATH, plugin, api_json)

    @plugin.router.get('/schedule')
    def schedule(user=Depends(require_admin)):
        worker = getattr(plugin, '_checkin_worker', None)
        try:
            return {'status':'success', 'data':dict(plugin._checkin_service.status(),
                worker=worker.state() if worker else {'running':False})}
        except ValueError as e:
            raise HTTPException(400,str(e))

    @plugin.router.get("/status")
    def status(user=Depends(require_admin)):
        cfg = plugin._get_config()
        return {"configured": bool(plugin._token() and cfg.get("base_url")),
                "base_url": str(cfg.get("base_url") or "https://fcloudpan.com")}

    @plugin.router.get('/unlock-history')
    @plugin.router.get('/forward-history')
    def forward_history(user=Depends(require_admin)):
        from .studio_unlock_history import read_history
        return {'status':'success','data':read_history(SYSTEM_DB_PATH)}

    @plugin.router.get("/search")
    def search(q: str, request: Request, user=Depends(require_admin)):
        token = plugin._read_token()
        if not token:
            raise HTTPException(status_code=400, detail="请先配置 API Token")
        base = _base_url(plugin)
        target = urljoin(base, plugin.SEARCH_PATH.lstrip("/"))
        parsed = urlparse(target)
        if parsed.scheme not in {"http", "https"} or parsed.netloc != urlparse(base).netloc:
            raise HTTPException(status_code=400, detail="搜索接口地址无效")
        separator = "&" if "?" in target else "?"
        req = UrlRequest(target + separator + urlencode({"q": q, "keyword": q}),
                         headers={"Authorization": f"Bearer {token}", "Accept": "application/json"})
        try:
            with _project_urlopen(req, timeout=15) as response:
                body = response.read()
            return json.loads(body.decode("utf-8"))
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"FCloudPan 搜索请求失败: {type(exc).__name__}") from exc

    @plugin.router.get("/account")
    def account(refresh: bool = False, user=Depends(require_admin)):
        """Return display-only account data; never expose the configured token."""
        read_token = plugin._read_token()
        if not read_token:
            return {"available": False, "message": "请先配置读取 API Key 或主 API Key"}
        fingerprint = hashlib.sha256((_base_url(plugin) + '\0' + read_token).encode()).hexdigest()
        if not refresh and account_cache["fingerprint"] == fingerprint and account_cache["data"] is not None and time.time() < float(account_cache["expires_at"]):
            return account_cache["data"]
        result: dict[str, Any] = {"available": True, "errors": {}, "updated_at": int(time.time())}
        failures: list[str] = []
        for key, path in (("identity", "/api/cloud/identity"),
                          ("credit", "/api/account/credit-balance"),
                          ("checkin", "/api/check-in")):
            try:
                result[key] = api_json(path, token_override=read_token)
            except HTTPException as exc:
                failures.append(key)
                result["errors"][key] = str(exc.detail)
                logger.warning("[FCLOUDPAN] account %s unavailable (%s)", key, exc.detail)
        # The cloud identity alias is often a generated nickname (for example
        # 好心人***).  When the key has community:read, prefer the user's
        # actual website profile name while keeping this lookup optional.
        try:
            community = api_json("/api/cloud/community", token_override=read_token)
            profile = community.get("data") if isinstance(community, dict) else None
            if isinstance(profile, dict):
                name = next((str(profile.get(k) or '').strip()
                             for k in ('display_name', 'nickname', 'name', 'username')
                             if str(profile.get(k) or '').strip()), '')
                if name and isinstance(result.get('identity'), dict):
                    identity_data = result['identity'].get('data')
                    if isinstance(identity_data, dict):
                        identity_data['alias'] = name
        except HTTPException as exc:
            result["errors"]["community"] = str(exc.detail)
            logger.info("[FCLOUDPAN] community profile unavailable; using cloud alias")
        if failures:
            result["available"] = False
            result["message"] = '；'.join(dict.fromkeys(result['errors'].values()))
        else:
            account_cache["data"] = result
            account_cache["fingerprint"] = fingerprint
            account_cache["expires_at"] = time.time() + 120
        return result

    @plugin.router.post("/account/checkin")
    def checkin(payload: dict[str, Any] | None = None, user=Depends(require_admin)):
        mode = str((payload or {}).get("mode") or "STANDARD").upper()
        if mode not in {"STANDARD", "LAS_VEGAS"}:
            raise HTTPException(status_code=400, detail="签到模式无效")
        data = plugin._checkin_service.run_once(mode, trigger='manual')
        account_cache["data"] = None
        account_cache["expires_at"] = 0
        return {"status": "success", "data": data}



def install_fcloudpan_plugin(app: Any | None = None) -> bool:
    if app is None:
        from app.main import app as app
    try:
        from app import plugins
        if "fcloudpan" in plugins._registry:
            existing = plugins._registry.get("fcloudpan")
            from .studio_scheduler_runtime import attach
            existing._checkin_worker = attach(app, 'studio-checkin', existing._checkin_service.tick)
            _install_plugin_toggle_recovery(app)
            _install_plugin_list_recovery(app)
            return True
        plugin = FCloudPanPlugin()
        _install_routes(plugin)
        plugins._registry[plugin.id] = plugin
        from .studio_scheduler_runtime import attach
        plugin._checkin_worker = attach(app, 'studio-checkin', plugin._checkin_service.tick)
        app.include_router(plugin.router)
        _ensure_studio_plugin_instances(app)
        _install_plugin_toggle_recovery(app)
        _install_plugin_list_recovery(app)
        return True
    except Exception:
        import logging
        logging.getLogger(__name__).exception("[FCLOUDPAN] plugin registration failed")
        return False


def _install_plugin_toggle_recovery(app: Any) -> None:
    """Re-register merged plugins before persisting an enable toggle."""
    if getattr(app.state, 'plugin_toggle_recovery', False):
        return
    from app import plugins as registry
    original = None
    for route in list(app.router.routes):
        if isinstance(route, APIRoute) and route.path == '/api/plugins/{plugin_id}/toggle' and 'POST' in (route.methods or set()):
            original = route.endpoint
            app.router.routes.remove(route)
            break
    if original is None:
        return

    async def toggle_plugin_recovery(plugin_id: str, request: Request, user=Depends(require_admin)):
        if plugin_id not in {'fcloudpan', 're0_to_fcloudpan'} or registry._registry.get(plugin_id) is not None:
            return await original(plugin_id, request, user)
        try:
            payload = await request.json()
        except Exception:
            payload = {}
        enabled = bool((payload or {}).get('enabled', False))
        # Persist first so a temporarily absent registry entry cannot make the
        # merged Studio switch roll back. Startup will register the plugin on
        # the next process launch according to this durable state.
        persisted = False
        try:
            from app.core.config import SYSTEM_DB_PATH
            import sqlite3
            conn = sqlite3.connect(SYSTEM_DB_PATH, timeout=10)
            conn.execute("INSERT OR REPLACE INTO plugin_state (plugin_id, enabled, config) VALUES (?, ?, COALESCE((SELECT config FROM plugin_state WHERE plugin_id=?), '{}'))", (plugin_id, 1 if enabled else 0, plugin_id))
            conn.commit(); conn.close(); persisted = True
        except Exception:
            logger.exception('[PLUGIN-TOGGLE] durable state write failed id=%s', plugin_id)
        if enabled:
            try:
                if plugin_id == 'fcloudpan':
                    # It is safe to call repeatedly; registration is idempotent.
                    if not registry._registry.get('fcloudpan'):
                        plugin = FCloudPanPlugin()
                        _install_routes(plugin)
                        registry._registry['fcloudpan'] = plugin
                        app.include_router(plugin.router)
                else:
                    from .re0_to_fcloudpan_plugin import install_re0_to_fcloudpan_plugin
                    install_re0_to_fcloudpan_plugin(app)
            except Exception:
                logger.exception('[PLUGIN-TOGGLE] lazy registration failed id=%s', plugin_id)
        plugin = registry._registry.get(plugin_id)
        if plugin is None:
            return {'status': 'success'} if persisted else {'status': 'error', 'message': '插件状态保存失败'}
        try:
            ok = registry.set_plugin_enabled(plugin_id, enabled)
        except Exception:
            ok = False
        return {'status': 'success'} if (ok or persisted) else {'status': 'error', 'message': '插件状态保存失败'}

    app.add_api_route('/api/plugins/{plugin_id}/toggle', toggle_plugin_recovery, methods=['POST'])
    app.state.plugin_toggle_recovery = True


def _ensure_studio_plugin_instances(app: Any) -> None:
    """Reconcile merged Studio plugin instances with durable plugin_state."""
    from app import plugins as registry
    try:
        import sqlite3
        from app.core.config import SYSTEM_DB_PATH
        with sqlite3.connect(SYSTEM_DB_PATH, timeout=10) as conn:
            states = {row[0]: bool(row[1]) for row in conn.execute(
                "SELECT plugin_id, enabled FROM plugin_state WHERE plugin_id IN ('fcloudpan','re0_to_fcloudpan')")}
    except Exception:
        states = {}
    if states.get('fcloudpan') and not registry._registry.get('fcloudpan'):
        plugin = FCloudPanPlugin(); _install_routes(plugin)
        registry._registry['fcloudpan'] = plugin; app.include_router(plugin.router)
    if states.get('re0_to_fcloudpan') and not registry._registry.get('re0_to_fcloudpan'):
        try:
            from .re0_to_fcloudpan_plugin import Re0ToFCloudPanPlugin, create_router
            plugin = Re0ToFCloudPanPlugin(); router = create_router(plugin)
            plugin.router = router
            registry._registry['re0_to_fcloudpan'] = plugin; app.include_router(router)
        except Exception:
            logger.exception('[PLUGIN-STATE] lazy Studio forwarder registration failed')
    for plugin_id, enabled in states.items():
        plugin = registry._registry.get(plugin_id)
        if plugin is not None:
            (plugin.enable if enabled else plugin.disable)()


def _install_plugin_list_recovery(app: Any) -> None:
    if getattr(app.state, 'plugin_list_recovery', False):
        return
    original = None
    for route in list(app.router.routes):
        if isinstance(route, APIRoute) and route.path == '/api/plugins' and 'GET' in (route.methods or set()):
            original = route.endpoint; app.router.routes.remove(route); break
    if original is None:
        return
    def list_plugins_recovery(user=Depends(require_admin)):
        _ensure_studio_plugin_instances(app)
        return original(user)
    app.add_api_route('/api/plugins', list_plugins_recovery, methods=['GET'])
    app.state.plugin_list_recovery = True
