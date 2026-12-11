"""Read qB's persisted timestamps; recheck identity/enabled state before deletion."""
import fcntl
import json
import os
import re
import sqlite3
import time
from contextlib import closing
from pathlib import Path

DAY = 86400
DB = Path('/workspace/data/download-cleanup.sqlite3')
EMPTY_DIR_ROOTS_ENV = 'EP_EMPTY_DIR_ROOTS'
EMPTY_DIR_MIN_AGE_SECONDS = 300
_IGNORABLE_JUNK_FILES = frozenset({'.ds_store', 'thumbs.db', 'desktop.ini'})
_EXCLUDED_ROOT_PREFIXES = ('/media/115',)


def reason(t, last_progress, now):
    if (float(t.get('progress', 1)) >= 1 or int(t.get('amount_left', 0)) <= 0
            or int(t.get('completion_on', 0)) > 0
            or str(t.get('state', '')).lower().endswith('up')):
        return None
    added = int(t.get('added_on', 0))
    if 0 < added <= now and now - added > 30 * DAY:
        return '添加超过30天仍未完成'
    activity = int(t.get('last_activity', 0))
    if (0 < added <= now and 0 < activity <= now and now - max(added, activity) > 7 * DAY
            and int(t.get('dlspeed', 0)) == 0):
        return '连续7天无下载进展'
    return None


def identity(config):
    return tuple(config.get(k) for k in ('id', 'name', 'client_type', 'base_url', 'username', 'password', 'verify_tls'))


def enabled(config):
    return bool(config and config.get('enabled') in (1, True, '1'))


def _enabled_qb_client_ids(service):
    ids = []
    for item in (service.list_clients(False) or []):
        if not isinstance(item, dict):
            continue
        if enabled(item) and str(item.get('client_type') or '').casefold() == 'qbittorrent':
            cid = item.get('id')
            if cid is not None:
                ids.append(int(cid))
    return ids


def _is_mount_writable(path: Path) -> bool:
    try:
        st = os.statvfs(path)
        if getattr(os, 'ST_RDONLY', 0) and (st.f_flag & os.ST_RDONLY):
            return False
        return os.access(path, os.W_OK)
    except OSError:
        return False


def _is_excluded_empty_root(canonical: str) -> bool:
    for prefix in _EXCLUDED_ROOT_PREFIXES:
        if canonical == prefix or canonical.startswith(prefix + '/'):
            return True
    name = os.path.basename(canonical.rstrip('/'))
    if not name or name.startswith('.') or name.startswith('#'):
        return True
    return False


def empty_dir_roots(tasks=None) -> tuple[Path, ...]:
    """Return safe local download roots to scan for leftover empty subdirectories."""
    env_raw = str(os.getenv(EMPTY_DIR_ROOTS_ENV, '') or '').strip()
    candidates = []
    if env_raw:
        candidates.extend(env_raw.split(os.pathsep))
    else:
        for task in (tasks or ()):
            sp = str((task or {}).get('save_path') or '').strip()
            if sp:
                candidates.append(sp)
        candidates.extend(['/media/待上传', '/media/downloads'])

    roots: list[Path] = []
    seen: set[str] = set()
    for raw in candidates:
        text = str(raw or '').strip()
        if not text or not os.path.isabs(text):
            continue
        try:
            canonical = os.path.normpath(text)
        except (OSError, ValueError):
            continue
        if canonical in seen or canonical in ('/', '/media') or _is_excluded_empty_root(canonical):
            continue
        seen.add(canonical)
        roots.append(Path(canonical))
    return tuple(roots)


def _protected_task_paths(tasks) -> set[str]:
    protected: set[str] = set()
    for task in (tasks or ()):
        if not isinstance(task, dict):
            continue
        for raw in (task.get('content_path'),):
            text = str(raw or '').strip()
            if text and os.path.isabs(text):
                try:
                    protected.add(os.path.realpath(text))
                except (OSError, ValueError):
                    pass
        sp = str(task.get('save_path') or '').strip()
        name = str(task.get('name') or '').strip()
        if sp and name and os.path.isabs(sp):
            try:
                protected.add(os.path.realpath(os.path.join(sp, name)))
            except (OSError, ValueError):
                pass
    return protected


def _is_path_protected(candidate_real: str, protected_paths: set[str]) -> bool:
    for p in protected_paths:
        if candidate_real == p or candidate_real.startswith(p + '/') or p.startswith(candidate_real + '/'):
            return True
    return False


def _dir_is_effectively_empty(directory: Path) -> bool:
    """Return True if directory (recursively) has zero real files (only optional OS junk)."""
    try:
        for current, dirs, files in os.walk(directory, followlinks=False):
            for d in dirs:
                if os.path.islink(os.path.join(current, d)):
                    return False
            for f in files:
                if f.casefold() not in _IGNORABLE_JUNK_FILES:
                    return False
        return True
    except OSError:
        return False


def scan_empty_dirs(tasks=None, roots=None, now=None) -> list[dict]:
    """Find top-level empty subdirectories inside local download roots."""
    now_ts = float(now if now is not None else time.time())
    scan_roots = tuple(roots) if roots is not None else empty_dir_roots(tasks)
    protected = _protected_task_paths(tasks)
    if os.path.exists('/run/ep-media-stat.sock'):
        try:
            from overlay.media_stat import scan_empty_dirs as broker_scan_empty_dirs
            return broker_scan_empty_dirs(
                [os.fspath(r) for r in scan_roots],
                sorted(protected),
                EMPTY_DIR_MIN_AGE_SECONDS,
            )
        except Exception:
            pass
    findings: list[dict] = []
    seen: set[str] = set()
    for root in scan_roots:
        try:
            if not root.is_dir():
                continue
        except OSError:
            continue
        writable = _is_mount_writable(root)
        try:
            entries = sorted(root.iterdir(), key=lambda x: x.name.casefold())
        except OSError:
            continue
        for entry in entries:
            if entry.name.startswith('.') or entry.name.startswith('#'):
                continue
            if entry.is_symlink() or not entry.is_dir():
                continue
            try:
                real = os.path.realpath(entry)
                stat_info = entry.stat()
            except OSError:
                continue
            if real in seen or _is_path_protected(real, protected):
                continue
            if now_ts - stat_info.st_mtime < EMPTY_DIR_MIN_AGE_SECONDS:
                continue
            if not _dir_is_effectively_empty(entry):
                continue
            seen.add(real)
            findings.append({
                'row_id': f'empty-dir|{real}',
                'task_id': real,
                'client_id': 0,
                'client_name': '本地目录',
                'name': entry.name,
                'status': 'empty',
                'save_path': real,
                'root_path': os.fspath(root),
                'reason_code': 'empty_dir',
                'reason': '本地空文件夹（无有效媒体文件）' if writable else '本地空文件夹（目录当前为只读挂载）',
                'writable': writable,
                'mtime': int(stat_info.st_mtime),
                'size': 0,
                'file_count': 0,
                'missing_file_count': 0,
                'delete_files': True,
            })
    return findings


def remove_empty_dir(target_path: str, allowed_roots) -> tuple[bool, str]:
    """Safely remove an empty directory bottom-up using os.rmdir."""
    if os.path.exists('/run/ep-media-stat.sock'):
        try:
            from overlay.media_stat import remove_empty_dir as broker_remove_empty_dir
            return broker_remove_empty_dir(target_path, [os.fspath(r) for r in allowed_roots])
        except Exception:
            pass
    try:
        canonical = os.path.realpath(target_path)
        target = Path(canonical)
    except (OSError, ValueError):
        return False, '路径无效'
    if target.is_symlink() or not target.is_dir():
        return False, '目录不存在'

    within_allowed = False
    for root in allowed_roots:
        root_real = os.path.realpath(os.fspath(root))
        if canonical != root_real and canonical.startswith(root_real + '/'):
            within_allowed = True
            if not _is_mount_writable(Path(root_real)):
                return False, '目录为只读挂载，需开启读写权限'
            break
    if not within_allowed:
        return False, '目录不在允许清理的下载路径内'
    if not _dir_is_effectively_empty(target):
        return False, '目录非空，已跳过'

    try:
        for current, dirs, files in os.walk(target, topdown=False, followlinks=False):
            for f in files:
                if f.casefold() in _IGNORABLE_JUNK_FILES:
                    os.unlink(os.path.join(current, f))
                else:
                    return False, '目录包含有效文件，已中止'
            os.rmdir(current)
        return True, '已删除本地空文件夹'
    except OSError as exc:
        return False, f'删除失败: {exc.strerror or type(exc).__name__}'


def run(apply=False, progress=lambda **values: None):
    from overlay.download_center_compat import install_download_center_compat
    from app.services import downloader_service as service
    install_download_center_compat()
    result = dict(checked=0, total=0, candidates=[], deleted=0, failed=0, uncertain=0, skipped=0, empty_dirs_deleted=0, apply=apply)
    with DB.with_suffix('.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        client_ids = _enabled_qb_client_ids(service)
        if not client_ids:
            result.update(skipped=1, skip_reason='没有已启用的 qBittorrent 下载器')
            return result

        from overlay.download_center_fake_seed_patch import (
            _inspect_candidate,
            _media_roots,
            _is_completed_candidate,
            _has_tag,
            ORGANIZED_TAG,
        )
        roots = _media_roots()

        client_batches = []
        all_tasks = []
        for cid in client_ids:
            config = service.get_client(cid, True)
            if not enabled(config) or str(config.get('client_type') or '').casefold() != 'qbittorrent':
                continue
            fingerprint = identity(config)
            cs = service._connect(config)
            base = config['base_url'].rstrip('/')

            def _fetch_tasks(session=cs.session, base_url=base, params=None):
                response = session.get(base_url + '/api/v2/torrents/info', params=params, timeout=15)
                response.raise_for_status()
                rows = response.json()
                if not isinstance(rows, list) or any(not isinstance(t, dict) for t in rows):
                    raise RuntimeError('任务响应无效')
                return rows

            items = _fetch_tasks()
            all_tasks.extend(items)
            client_batches.append((cid, config, fingerprint, cs, base, _fetch_tasks, items))

        if not client_batches:
            result.update(skipped=1, skip_reason='下载器已禁用或不存在')
            return result

        empty_roots = empty_dir_roots(all_tasks)
        empty_candidates = scan_empty_dirs(all_tasks, roots=empty_roots)
        total_tasks = sum(len(batch[6]) for batch in client_batches) + len(empty_candidates)
        result['total'] = total_tasks

        with closing(sqlite3.connect(DB, timeout=10)) as db:
            db.execute(
                'CREATE TABLE IF NOT EXISTS history('
                'id INTEGER PRIMARY KEY,timestamp INTEGER,hash TEXT,name TEXT,'
                'reason TEXT,progress REAL,save_path TEXT,result TEXT)'
            )
            db.commit()

            global_index = 0
            for cid, config, fingerprint, cs, base, fetch_tasks, items in client_batches:
                def cleanup_reason(task, cfg=config):
                    if _is_completed_candidate(task) and _has_tag(task, ORGANIZED_TAG):
                        finding, verified = _inspect_candidate(service, cfg, task, roots)
                        if verified and finding and finding.get('reason_code') in (
                            'all_files_missing',
                            'partial_files_missing',
                            'qb_missing_files_state',
                        ):
                            return '已整理核验：' + finding['reason']
                        return None
                    return reason(task, 0, time.time())

                for t in items:
                    progress(
                        phase='checking',
                        checked=global_index,
                        total=total_tasks,
                        matched=len(result['candidates']),
                        deleted=result['deleted'],
                        failed=result['failed'],
                        uncertain=result['uncertain'],
                    )
                    global_index += 1
                    result['checked'] = global_index
                    why = cleanup_reason(t)
                    if not why:
                        continue
                    h = t.get('hash', '')
                    if not isinstance(h, str) or not re.fullmatch(r'[0-9a-fA-F]{40}|[0-9a-fA-F]{64}', h):
                        raise RuntimeError('任务标识无效')
                    result['candidates'].append({'name': t.get('name', ''), 'reason': why})
                    if not apply:
                        continue

                    fresh = fetch_tasks(params={'hashes': h})
                    if len(fresh) != 1 or fresh[0].get('hash') != h:
                        result['skipped'] += 1
                        continue
                    current = fresh[0]
                    if current.get('added_on') != t.get('added_on') or cleanup_reason(current) != why:
                        result['skipped'] += 1
                        continue
                    latest = service.get_client(cid, True)
                    if not enabled(latest) or identity(latest) != fingerprint:
                        result.update(
                            skipped=result['skipped'] + 1,
                            skip_reason='下载器已禁用或配置已变更，本轮停止',
                        )
                        break

                    progress(
                        phase='deleting',
                        checked=global_index - 1,
                        total=total_tasks,
                        matched=len(result['candidates']),
                        deleted=result['deleted'],
                        failed=result['failed'],
                        uncertain=result['uncertain'],
                    )
                    cursor = db.execute(
                        'INSERT INTO history(timestamp,hash,name,reason,progress,save_path,result) VALUES(?,?,?,?,?,?,?)',
                        (
                            int(time.time()),
                            h,
                            t.get('name', ''),
                            why,
                            current.get('progress', 0),
                            current.get('save_path', ''),
                            '提交删除前已记录',
                        ),
                    )
                    db.commit()
                    response = None
                    try:
                        delete_files = not _has_tag(current, ORGANIZED_TAG)
                        response = cs.session.post(
                            base + '/api/v2/torrents/delete',
                            data={'hashes': h, 'deleteFiles': str(delete_files).lower()},
                            timeout=20,
                        )
                        response.raise_for_status()
                        if fetch_tasks(params={'hashes': h}):
                            outcome = '删除已请求，任务仍存在，需检查'
                            result['uncertain'] += 1
                        else:
                            outcome = '已提交种子及文件删除' if delete_files else '已移除种子任务，保留下载文件'
                            result['deleted'] += 1
                    except Exception as exc:
                        if response is not None and getattr(response, 'status_code', 0) >= 400:
                            result['failed'] += 1
                            outcome = '删除失败: ' + type(exc).__name__
                        else:
                            result['uncertain'] += 1
                            outcome = '删除结果不确定: ' + type(exc).__name__
                    db.execute('UPDATE history SET result=? WHERE id=?', (outcome, cursor.lastrowid))
                    db.commit()

            # 清理本地空文件夹（先刷新存活任务列表，避免误删刚创建的下载目录）
            if empty_candidates:
                live_tasks = []
                for _, _, _, _, _, fetch_tasks, _ in client_batches:
                    try:
                        live_tasks.extend(fetch_tasks())
                    except Exception:
                        pass
                protected_live = _protected_task_paths(live_tasks or all_tasks)
                for item in empty_candidates:
                    global_index += 1
                    result['checked'] = global_index
                    path_str = item['save_path']
                    if _is_path_protected(path_str, protected_live):
                        result['skipped'] += 1
                        continue
                    result['candidates'].append({'name': item['name'], 'reason': '本地空文件夹清理'})
                    if not apply:
                        continue
                    progress(
                        phase='deleting',
                        checked=global_index - 1,
                        total=total_tasks,
                        matched=len(result['candidates']),
                        deleted=result['deleted'],
                        failed=result['failed'],
                        uncertain=result['uncertain'],
                    )
                    ok, outcome = remove_empty_dir(path_str, empty_roots)
                    if ok:
                        result['deleted'] += 1
                        result['empty_dirs_deleted'] += 1
                    else:
                        result['failed'] += 1
                    db.execute(
                        'INSERT INTO history(timestamp,hash,name,reason,progress,save_path,result) VALUES(?,?,?,?,?,?,?)',
                        (int(time.time()), 'empty-dir', item['name'], '本地空文件夹清理', 1.0, path_str, outcome),
                    )
                    db.commit()
    return result


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    print(json.dumps(run(args.apply), ensure_ascii=False))
