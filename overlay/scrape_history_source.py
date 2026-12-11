"""Bounded, metadata-only CMS STRM queries through the local media broker."""
import json
import os
from pathlib import PurePosixPath
import socket
import stat

ROOT = '/media/115/115影视'
SOCKET = '/run/ep-media-stat.sock'
PAGE_SIZE = 256
MAX_RESPONSE = 1024 * 1024


def checked_parts(path):
    if not isinstance(path, str) or len(path) > 4096 or '\x00' in path:
        raise ValueError('invalid_path')
    parts = PurePosixPath(path).parts
    root = PurePosixPath(ROOT).parts
    if parts[:len(root)] != root or '..' in parts:
        raise ValueError('outside_cms')
    return parts


def open_directory(parts):
    """Resolve every component without following links, including the root."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open('/', flags)
    try:
        for component in parts[1:]:
            new = os.open(component, flags, dir_fd=fd)
            os.close(fd)
            fd = new
        return fd
    except BaseException:
        os.close(fd)
        raise


def directory_page(path, offset=0):
    parts = checked_parts(path)
    if type(offset) is not int or not 0 <= offset <= 1000000:
        raise ValueError('invalid_offset')
    fd = open_directory(parts)
    try:
        entries = []
        with os.scandir(fd) as scan:
            # Raw directory offsets also count ignored files and links.
            for _ in range(offset):
                if next(scan, None) is None:
                    return {'entries': [], 'next_offset': None}
            for index in range(PAGE_SIZE):
                entry = next(scan, None)
                if entry is None:
                    return {'entries': entries, 'next_offset': None}
                try:
                    info = entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue  # Concurrently removed entries are not source evidence.
                if stat.S_ISDIR(info.st_mode):
                    entries.append({'name': entry.name, 'kind': 'directory'})
                elif stat.S_ISREG(info.st_mode) and entry.name.lower().endswith('.strm'):
                    entries.append({'name': entry.name, 'kind': 'strm', 'mtime': info.st_mtime})
        return {'entries': entries, 'next_offset': offset + PAGE_SIZE}
    finally:
        os.close(fd)


def strm_stat(path):
    parts = checked_parts(path)
    if not path.lower().endswith('.strm'):
        raise ValueError('not_strm')
    fd = open_directory(parts[:-1])
    try:
        info = os.stat(parts[-1], dir_fd=fd, follow_symlinks=False)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError('not_regular_strm')
        return {'is_file': True, 'mtime': info.st_mtime}
    finally:
        os.close(fd)


def dispatch(data):
    try:
        if data.get('operation') == 'strm_directory':
            return directory_page(data.get('path'), data.get('offset', 0))
        if data.get('operation') == 'strm_stat':
            return strm_stat(data.get('path'))
        return {'error': 'invalid_operation'}
    except ValueError as exc:
        return {'error': str(exc)}
    except OSError:
        return {'error': 'source_unavailable'}


def request(operation, path, **kwargs):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.settimeout(5)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({'operation': operation, 'path': path, **kwargs}) + '\n').encode())
        with conn.makefile('rb') as reader:
            raw = reader.readline(MAX_RESPONSE)
    if not raw.endswith(b'\n'):
        raise OSError('CMS 元数据代理响应不完整')
    result = json.loads(raw)
    if not isinstance(result, dict) or result.get('error'):
        raise OSError('CMS 元数据代理无法核验目录或 STRM')
    return result


def confirm_strm(path):
    return request('strm_stat', path).get('is_file') is True


def walk(root):
    """Yield (path, mtime); a page boundary yields None to bound empty-tree work."""
    checked_parts(root)
    pending = [(root, 0)]
    while pending:
        folder, offset = pending.pop()
        page = request('strm_directory', folder, offset=offset)
        next_offset = page['next_offset']
        if next_offset is not None:
            if type(next_offset) is not int or next_offset <= offset:
                raise OSError('CMS 元数据代理分页无效')
            pending.append((folder, next_offset))
        directories = []
        for entry in page['entries']:
            name = entry['name']
            if not isinstance(name, str) or name in ('', '.', '..') or '/' in name:
                raise OSError('CMS 元数据代理目录项无效')
            path = folder.rstrip('/') + '/' + name
            if entry['kind'] == 'directory':
                directories.append((path, 0))
            elif entry['kind'] == 'strm':
                yield path, entry['mtime']
        pending.extend(reversed(directories))
        yield None
