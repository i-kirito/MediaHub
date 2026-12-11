"""One interval for radar scans and the user-center gap cache."""
from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import json
import logging
import sqlite3

log = logging.getLogger(__name__)
_sync_lock = asyncio.Lock()


def _time(value):
    try:
        return datetime.fromisoformat(str(value)) if value else None
    except (TypeError, ValueError):
        return None


async def schedule_state():
    from overlay.refiner_engine.database import get_gap_config, get_db
    cfg = await get_gap_config()
    hours = max(1, int(cfg.get('cache_interval_hours') or 6))
    db = await get_db()
    try:
        cur = await db.execute("SELECT key,value FROM scan_config WHERE key IN ('gaps_last_full_scan_at','gaps_last_scan_attempt_at')")
        markers = {row['key']: row['value'] for row in await cur.fetchall()}
        cur = await db.execute('SELECT created_at FROM gap_scan_cache WHERE id=1')
        row = await cur.fetchone()
    finally:
        await db.close()
    completed = markers.get('gaps_last_full_scan_at') or (row['created_at'] if row else '')
    attempted = markers.get('gaps_last_scan_attempt_at', '')
    times = [t for t in (_time(completed), _time(attempted)) if t]
    due = max(times) + timedelta(hours=hours) if times else None
    return {'enabled': True, 'interval_hours': hours, 'bound_to': 'gap_cache',
            'last_full_scan': completed or '', 'last_attempt': attempted,
            'next_scan': due.strftime('%Y-%m-%d %H:%M:%S') if due else ''}


async def record_scan_attempt():
    from overlay.refiner_engine.database import get_db
    db = await get_db()
    try:
        await db.execute("INSERT OR REPLACE INTO scan_config(key,value) VALUES ('gaps_last_scan_attempt_at',?)",
                         (datetime.now().strftime('%Y-%m-%d %H:%M:%S'),))
        await db.commit()
    finally:
        await db.close()


def _user_series_snapshot(results):
    """Adapt whole-season and merged-version rows to the native user reader."""
    rows = []
    seen = set()
    for series in results:
        sid = str(series.get('series_id') or '')
        if not sid or sid.startswith('movie-collection:') or series.get('media_kind') == 'movie':
            continue
        gaps = {}
        for gap in series.get('gaps') or []:
            season, episode = int(gap.get('season') or 0), int(gap.get('episode') or 0)
            if gap.get('season_missing'):
                numbers = gap.get('expected_episodes')
                if not numbers:
                    numbers = range(1, max(0, int(gap.get('episode_count') or 0)) + 1)
            else:
                numbers = [episode]
            for number in numbers:
                number = int(number)
                if season >= 0 and number > 0:
                    gaps[(season, number)] = {**gap, 'season': season, 'episode': number}
        if not gaps:
            continue
        for alias in [sid, *(series.get('merged_series_ids') or [])]:
            alias = str(alias)
            if alias and alias not in seen:
                rows.append({**series, 'series_id': alias, 'gaps': list(gaps.values())})
                seen.add(alias)
    return rows


def _publish_user_cache(path, results, summary, created_at, hours):
    """A short local transaction; no remote calls and no user-account writes."""
    connection = sqlite3.connect(str(path), timeout=10)
    try:
        stamp = _time(created_at)
        revision = str(summary.get('cache_revision') or created_at or '')
        values = dict(connection.execute("SELECT key,value FROM gap_config WHERE key IN ('cache_interval_hours','local_cache_revision')"))
        existing = connection.execute('SELECT 1 FROM gap_scan_cache WHERE id=1').fetchone()
        if values.get('cache_interval_hours') == str(hours) and values.get('local_cache_revision') == revision and (not stamp or existing):
            return False
        payload = json.dumps(_user_series_snapshot(results), ensure_ascii=False) if stamp else None
        with connection:
            connection.execute("INSERT OR REPLACE INTO gap_config(key,value) VALUES ('cache_interval_hours',?)", (str(hours),))
            if stamp:
                connection.execute('INSERT OR REPLACE INTO gap_scan_cache(id,result_json,updated_at) VALUES (1,?,?)',
                                   (payload, stamp.strftime('%Y-%m-%d %H:%M:%S')))
                connection.execute("INSERT OR REPLACE INTO gap_config(key,value) VALUES ('local_cache_revision',?)", (revision,))
        return True
    finally:
        connection.close()


async def sync_user_cache():
    """Also run each scheduler tick to repair interrupted/failed publication."""
    from app.core.database import SYSTEM_DB_PATH
    from overlay.refiner_engine.database import load_gap_cache, get_gap_config
    async with _sync_lock:
        rows, summary, created_at = await load_gap_cache()
        cfg = await get_gap_config()
        return await asyncio.to_thread(_publish_user_cache, SYSTEM_DB_PATH, rows, summary,
                                       created_at, cfg['cache_interval_hours'])


async def sync_user_cache_safely():
    try:
        await sync_user_cache()
    except Exception:
        log.exception('[Gaps] 用户追剧缓存同步失败，下次调度会重试；缺失管理缓存已保留')


async def schedule_tick(quality_busy=False, now=None):
    # Publication is independent of a new scan: existing caches are repaired on startup.
    await sync_user_cache_safely()
    from overlay.refiner_engine.routers import gaps
    state = await schedule_state()
    due = _time(state['next_scan'])
    if due and (now or datetime.now()) < due:
        return False
    # Re-read after the awaits above: a quality task queued on this same tick
    # may have started while cache publication was running.
    quality_running = quality_busy() if callable(quality_busy) else quality_busy
    if quality_running or gaps._gap_scan_is_running() or gaps._gap_auto_fill_is_running():
        return False
    started = gaps.start_gap_scan_if_idle('定时刷新：扫描缺失并同步追剧缓存')
    if started:
        await record_scan_attempt()
        log.info('[Gaps] 定时扫描与缓存刷新已启动（间隔 %sh）', state['interval_hours'])
    return started
