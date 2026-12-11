"""Reject BDMV only for automatic HDHive requests, before any 115 transfer."""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
from functools import wraps
import json
import logging
import re
from collections.abc import Mapping, Sequence
from typing import Any

logger = logging.getLogger(__name__)
MARKER = '_ep_request_auto_bdmv_guard'
_JOB = ContextVar('ep_hdhive_claimed_auto_job', default=None)
BDMV = re.compile(r'(?<![a-z0-9])bdmv(?![a-z0-9])', re.I)
BLOCKED = '自动接单禁止 BDMV 蓝光原盘，未执行 115 转存'
UNVERIFIED = '自动接单无法确认分享目录不含 BDMV，未执行 115 转存；请人工核对'
FOLDER_FAILED = '自动接单无法解析电影/剧集分类目录，未执行 115 转存'
MAX_PAGES = 200
MAX_DIRECTORIES = 500
MAX_ENTRIES = 20000


class DiscRejected(Exception):
    pass


class ShareUnverified(Exception):
    pass


class FolderRejected(Exception):
    pass


def _normalize_media_type(value: Any) -> str:
    media_type = str(value or '').strip().lower()
    if media_type in {'movie', 'film', '影片', '电影'}:
        return 'movie'
    if media_type in {'tv', 'series', 'show', 'episode', '剧集', '电视剧'}:
        return 'tv'
    return ''


def _parse_request_data(job: Mapping[str, Any]) -> dict[str, Any]:
    raw = job.get('request_data')
    if isinstance(raw, Mapping):
        return dict(raw)
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, Mapping):
                return dict(parsed)
        except Exception:
            return {}
    return {}


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def is_auto(job):
    if not isinstance(job, Mapping):
        return False
    if job.get('origin') == 'request_auto':
        return True
    request = _parse_request_data(job)
    return (bool(request.get('auto_job_id'))
            and request.get('auto_transfer') is True
            and request.get('mark_request_pending') is True)


def _lookup_media_type_from_db(
    request_data: Mapping[str, Any],
    store: Any = None,
) -> str:
    auto_job_id = _safe_int(request_data.get('auto_job_id'), 0)
    tmdb_id = _safe_int(request_data.get('tmdb_id'), 0)
    season = _safe_int(request_data.get('season'), -1)
    if auto_job_id <= 0 and tmdb_id <= 0:
        return ''

    conn = None
    try:
        connector = getattr(store, '_connect', None)
        if callable(connector):
            conn = connector()
        else:
            from app.core.database import SYSTEM_DB_PATH, get_db_connection
            conn = get_db_connection(SYSTEM_DB_PATH)

        if auto_job_id > 0:
            row = conn.execute(
                'SELECT media_type FROM request_auto_jobs WHERE id = ? LIMIT 1',
                (auto_job_id,),
            ).fetchone()
            resolved = _normalize_media_type(row[0] if row else '')
            if resolved:
                return resolved

        if tmdb_id > 0:
            if season >= 0:
                row = conn.execute(
                    'SELECT media_type FROM media_requests '
                    'WHERE tmdb_id = ? AND season = ? '
                    'ORDER BY updated_at DESC LIMIT 1',
                    (tmdb_id, season),
                ).fetchone()
                resolved = _normalize_media_type(row[0] if row else '')
                if resolved:
                    return resolved

            row = conn.execute(
                'SELECT media_type FROM media_requests '
                'WHERE tmdb_id = ? ORDER BY updated_at DESC LIMIT 1',
                (tmdb_id,),
            ).fetchone()
            resolved = _normalize_media_type(row[0] if row else '')
            if resolved:
                return resolved

            row = conn.execute(
                'SELECT media_type FROM request_auto_jobs '
                'WHERE tmdb_id = ? ORDER BY id DESC LIMIT 1',
                (tmdb_id,),
            ).fetchone()
            resolved = _normalize_media_type(row[0] if row else '')
            if resolved:
                return resolved
    except Exception:
        logger.debug('[自动接单] 查询工单 media_type 失败', exc_info=True)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return ''


def _auto_media_type(
    job: Mapping[str, Any],
    *,
    store: Any = None,
    resource_quote: Any = None,
) -> str:
    # 1. Direct media_type on the job payload (if present)
    direct = _normalize_media_type(job.get('media_type'))
    if direct:
        return direct

    # 2. Persisted media_type inside request_data
    request_data = _parse_request_data(job)
    from_req = _normalize_media_type(
        request_data.get('media_type') or request_data.get('type')
    )
    if from_req:
        return from_req

    # 3. Authoritative DB lookup via request_auto_jobs / media_requests
    from_db = _lookup_media_type_from_db(request_data, store=store)
    if from_db:
        return from_db

    # 4. Resource quote hint (available at enqueue time)
    if isinstance(resource_quote, Mapping):
        from_quote = _normalize_media_type(
            resource_quote.get('media_type') or resource_quote.get('type')
        )
        if from_quote:
            return from_quote

    # 5. Season heuristic (explicit positive season is unambiguously TV)
    if _safe_int(request_data.get('season'), 0) > 0:
        return 'tv'
    seasons = request_data.get('seasons')
    if isinstance(seasons, Sequence) and not isinstance(seasons, (str, bytes, bytearray)):
        if any(_safe_int(item, 0) > 0 for item in seasons):
            return 'tv'
    return ''


def _record_resolved_folder_id(
    store: Any,
    job: Mapping[str, Any],
    folder_id: str,
) -> None:
    resolved = str(folder_id or '').strip()
    job_id = _safe_int(job.get('id'), 0)
    if not resolved or job_id <= 0 or str(job.get('folder_id') or '').strip():
        return
    connector = getattr(store, '_connect', None)
    if not callable(connector):
        return
    conn = None
    try:
        conn = connector()
        conn.execute(
            "UPDATE hdhive_unlock_jobs SET folder_id = ? "
            "WHERE id = ? AND (folder_id IS NULL OR folder_id = '')",
            (resolved, job_id),
        )
        conn.commit()
    except Exception:
        logger.debug('[自动接单] 回写 unlock job folder_id 失败 job=%s', job_id, exc_info=True)
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


async def resolve_auto_transfer_folder(
    job: Mapping[str, Any],
    *,
    resolver: Any = None,
    store: Any = None,
) -> dict[str, Any]:
    media_type = _auto_media_type(job, store=store)
    if resolver is None:
        from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder

        resolver = resolve_hdhive_category_folder
    from overlay.hdhive_transfer_folders import (
        HDHIVE_TRANSFER_ROOT,
        HDHIVE_TRANSFER_MOVIE,
        HDHIVE_TRANSFER_SERIES,
    )

    expected_path = HDHIVE_TRANSFER_MOVIE if media_type == 'movie' else HDHIVE_TRANSFER_SERIES
    result = await resolver(media_type)
    if not isinstance(result, Mapping) or not result.get('ok'):
        raise FolderRejected('folder resolution failed')
    folder_id = str(result.get('folder_id') or '').strip()
    path = str(result.get('path') or '').strip()
    resolved_type = str(result.get('media_type') or '').strip().lower()
    allowed_paths = {HDHIVE_TRANSFER_ROOT, HDHIVE_TRANSFER_MOVIE, HDHIVE_TRANSFER_SERIES}
    fallback = bool(result.get('fallback'))
    if (
        not folder_id
        or path not in allowed_paths
        or (media_type and path != expected_path and not fallback)
        or (media_type and resolved_type and resolved_type != media_type)
    ):
        raise FolderRejected('folder validation failed')
    return {
        'folder_id': folder_id,
        'path': path,
        'media_type': resolved_type,
        'fallback': fallback,
    }


async def inspect_tree(client, share):
    """Read every directory page within fixed limits; uncertainty never allows transfer."""
    pending = ['0']; visited = set(); pages = entries = 0
    while pending:
        cid = pending.pop()
        if cid in visited or len(visited) >= MAX_DIRECTORIES:
            raise ShareUnverified('directory cycle or limit')
        visited.add(cid)
        offset = 0; expected = None; seen = set()
        while True:
            if pages >= MAX_PAGES:
                raise ShareUnverified('page limit')
            response = await client.get_share_snap(share['share_code'], share['receive_code'], cid=cid, offset=offset, limit=100)
            pages += 1
            if not isinstance(response, Mapping) or not response.get('state'):
                raise ShareUnverified('share unavailable')
            data = response.get('data')
            if not isinstance(data, Mapping) or not isinstance(data.get('list'), list):
                raise ShareUnverified('invalid page')
            try:
                count = int(data['count'])
            except (KeyError, TypeError, ValueError):
                raise ShareUnverified('missing count') from None
            batch = data['list']
            if (count < 0 or len(batch) > 100 or offset + len(batch) > count
                    or (not batch and offset < count) or (expected is not None and count != expected)):
                raise ShareUnverified('incomplete or changed page')
            expected = count
            entries += len(batch)
            if entries > MAX_ENTRIES:
                raise ShareUnverified('entry limit')
            for item in batch:
                if not isinstance(item, Mapping):
                    raise ShareUnverified('invalid entry')
                name = str(item.get('n') or item.get('name') or '').strip()
                if not name:
                    raise ShareUnverified('missing name')
                # Includes BDMV folders and index.bdmv / Movie.BDMV archives.
                if BDMV.search(name):
                    raise DiscRejected(BLOCKED)
                is_dir = str(item.get('fc', '1')) == '0' or bool(item.get('cid') and not item.get('fid'))
                entry_id = str((item.get('cid') if is_dir else item.get('fid')) or '')
                if not re.fullmatch(r'\d{1,25}', entry_id) or (is_dir and entry_id == '0'):
                    raise ShareUnverified('missing file identity')
                identity = (is_dir, entry_id)
                if identity in seen:
                    raise ShareUnverified('repeated page entry')
                seen.add(identity)
                if is_dir:
                    pending.append(entry_id)
                    if len(pending) + len(visited) > MAX_DIRECTORIES:
                        raise ShareUnverified('directory limit')
            offset += len(batch)
            if offset == count:
                break
    return {'pages': pages, 'directories': len(visited), 'entries': entries}


async def inspect_unlocked(unlock_data):
    from overlay.request_quick_import_patch import parse_share
    from overlay.refiner_engine.services.cloud115 import Cloud115Client
    from app.plugins import get_plugin
    share = parse_share(unlock_data.get('url') or unlock_data.get('full_url'),
                        unlock_data.get('access_code') or unlock_data.get('receive_code') or '')
    transfer_plugin = get_plugin('cloud115')
    if not transfer_plugin or not transfer_plugin.enabled:
        raise ShareUnverified('transfer plugin unavailable')
    cookie = transfer_plugin._get_config().get('cookie') or ''
    if not cookie:
        raise ShareUnverified('transfer credentials unavailable')
    client = Cloud115Client(cookie=cookie)
    try:
        return await asyncio.wait_for(inspect_tree(client, share), timeout=45)
    finally:
        await client.close()


def apply_guard(service_class, plugin_class, store_class, folder_resolver=None):
    """Keep vendor queue/reconcile behavior and all non-automatic calls intact."""
    if getattr(service_class._score_resource, MARKER, False):
        return True
    score = service_class._score_resource
    claim = store_class.claim_unlock
    enqueue = plugin_class.enqueue_unlock
    transfer = plugin_class._transfer_unlocked_data
    if not all(callable(x) for x in (score, claim, enqueue, transfer)):
        raise RuntimeError('unsupported automatic request hooks')

    @wraps(score)
    def score_resource(self, resource, job, settings, plugin):
        if BDMV.search(self._resource_text(resource)):
            return None, ['自动接单禁止 BDMV 蓝光原盘'], ['BDMV']
        return score(self, resource, job, settings, plugin)

    @wraps(claim)
    def claim_unlock(self, *args, **kwargs):
        _JOB.set(None)
        job = claim(self, *args, **kwargs)
        if is_auto(job):
            _JOB.set((self, job))
        return job

    @wraps(enqueue)
    def enqueue_unlock(self, slug, *args, **kwargs):
        # Vendor enqueue parameters after slug are keyword-only.
        context = {'origin': kwargs.get('origin'), 'request_data': kwargs.get('request_data')}
        if is_auto(context):
            quote = kwargs.get('resource_quote') or {}
            text = str(kwargs.get('title') or '')
            if isinstance(quote, Mapping):
                text += ' ' + service_class._resource_text(quote)
            if BDMV.search(text):
                return {'status': 'error', 'message': BLOCKED}
            req = _parse_request_data(context)
            if not _normalize_media_type(req.get('media_type')):
                resolved_type = _auto_media_type(
                    context,
                    store=getattr(self, 'store', None),
                    resource_quote=quote,
                )
                if resolved_type:
                    req['media_type'] = resolved_type
                    kwargs['request_data'] = req
        return enqueue(self, slug, *args, **kwargs)

    @wraps(transfer)
    def transfer_unlocked(self, unlock_data, folder_id=None):
        context = _JOB.get()
        if context is None:
            return transfer(self, unlock_data, folder_id)
        try:
            try:
                result = asyncio.run(inspect_unlocked(unlock_data))
                logger.info('[自动接单] BDMV 目录核验通过 job=%s pages=%s entries=%s',
                            context[1].get('id'), result['pages'], result['entries'])
            except DiscRejected:
                logger.info('[自动接单] 已拦截 BDMV job=%s', context[1].get('id'))
                return {'status': 'error', 'message': BLOCKED}
            except Exception as exc:
                # No share URL, cookie, or extraction code in diagnostics.
                logger.warning('[自动接单] BDMV 目录核验未完成 job=%s type=%s',
                               context[1].get('id'), type(exc).__name__)
                return {'status': 'error', 'message': UNVERIFIED}
            try:
                folder = asyncio.run(
                    resolve_auto_transfer_folder(
                        context[1],
                        resolver=folder_resolver,
                        store=context[0],
                    )
                )
            except Exception as exc:
                logger.warning('[自动接单] 分类目录解析失败 job=%s type=%s',
                               context[1].get('id'), type(exc).__name__)
                return {'status': 'error', 'message': FOLDER_FAILED}
            logger.info('[自动接单] 分类目录已锁定 job=%s type=%s path=%s folder_id=%s fallback=%s',
                        context[1].get('id'), folder['media_type'], folder['path'],
                        folder['folder_id'], folder['fallback'])
            _record_resolved_folder_id(context[0], context[1], folder['folder_id'])
            return transfer(self, unlock_data, folder['folder_id'])
        finally:
            _JOB.set(None)

    setattr(score_resource, MARKER, True)
    service_class._score_resource = score_resource
    store_class.claim_unlock = claim_unlock
    plugin_class.enqueue_unlock = enqueue_unlock
    plugin_class._transfer_unlocked_data = transfer_unlocked
    return True


def install_request_auto_bdmv_guard(app=None):
    from app.services.request_auto_service import RequestAutoService
    from app.plugins.hdhive.plugin import HDHivePlugin
    from app.plugins.hdhive.storage import HDHiveStore
    # Refuse an unguarded startup if vendor hook compatibility has changed.
    apply_guard(RequestAutoService, HDHivePlugin, HDHiveStore)
    if app is not None:
        app.state.ep_request_auto_bdmv_guard = 'installed'
    logger.info('[自动接单] BDMV 标题和转存前目录拦截已启用')
