"""Local metadata, identity, and constrained CMS STRM repair broker."""
import errno
import json
import os
import pwd
import socket
import socketserver
import stat
import struct
import sqlite3
import time
import uuid
from pathlib import PurePosixPath

ROOT='/media'
SOCKET='/run/ep-media-stat.sock'
MEDIA_WRITE_ROOT='/media/115/115影视'
CMS_DB='/cms-config/cms-online.db'
DIR_OPEN_FLAGS=getattr(os,'O_PATH',os.O_RDONLY)|os.O_DIRECTORY|getattr(os,'O_NOFOLLOW',0)
MAX_BROKER_REQUEST=8*1024*1024


def _app_identity():
    try:
        account=pwd.getpwnam('embyuser')
        return account.pw_uid,account.pw_gid
    except KeyError:
        return 999,999


APP_UID,APP_GID=_app_identity()


def _relative_components(path, root):
    if not isinstance(path,str) or not path or len(path)>4096 or '\x00' in path:
        return None
    pure=PurePosixPath(path)
    root_pure=PurePosixPath(root)
    if not pure.is_absolute() or '..' in pure.parts or pure.parts[:len(root_pure.parts)]!=root_pure.parts:
        return None
    return pure.parts[len(root_pure.parts):]


def _open_directory(path,root,create=False):
    components=_relative_components(path,root)
    if not components:
        return None
    fd=os.open(root,DIR_OPEN_FLAGS)
    try:
        for component in components:
            try:
                child=os.open(component,DIR_OPEN_FLAGS,dir_fd=fd)
            except FileNotFoundError:
                if not create:
                    raise
                os.mkdir(component,0o775,dir_fd=fd)
                child=os.open(component,DIR_OPEN_FLAGS,dir_fd=fd)
            os.close(fd)
            fd=child
        return fd
    except Exception:
        os.close(fd)
        raise


def write_strm(path,content):
    if not isinstance(content,str) or not content.strip() or len(content)>16384:
        return {'error':'invalid_content'}
    pure=PurePosixPath(path)
    components=_relative_components(path,MEDIA_WRITE_ROOT)
    if not components or pure.suffix.lower()!='.strm':
        return {'error':'outside_media_root'}
    directory='.'.join(components[:-1])
    if not directory:
        return {'error':'invalid_target'}
    directory_path=str(PurePosixPath(MEDIA_WRITE_ROOT).joinpath(*components[:-1]))
    name=components[-1]
    fd=None
    try:
        fd=_open_directory(directory_path,MEDIA_WRITE_ROOT,create=True)
        if fd is None:
            return {'error':'invalid_target'}
        try:
            info=os.stat(name,dir_fd=fd,follow_symlinks=False)
        except FileNotFoundError:
            info=None
        if info is not None:
            if not stat.S_ISREG(info.st_mode):
                return {'error':'target_not_regular'}
            if info.st_size>0:
                return {'ok':True,'status':'existing','path':path}
        tmp_name='.%s.%s.tmp'%(name,uuid.uuid4().hex)
        flags=os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW
        output=os.open(tmp_name,flags,0o644,dir_fd=fd)
        try:
            with os.fdopen(output,'w',encoding='utf-8') as handle:
                handle.write(content if content.endswith('\n') else content+'\n')
                handle.flush()
                os.fsync(handle.fileno())
        except Exception:
            try:
                os.unlink(tmp_name,dir_fd=fd)
            except OSError:
                pass
            raise
        os.replace(tmp_name,name,src_dir_fd=fd,dst_dir_fd=fd)
        os.fsync(fd)
        return {'ok':True,'status':'written','path':path}
    except PermissionError:
        return {'error':'permission_denied'}
    except OSError:
        return {'error':'write_failed'}
    finally:
        if fd is not None:
            os.close(fd)


def localize_cms_row(row_id,local_path,local_name):
    try:
        row_id=int(row_id)
    except (TypeError,ValueError):
        return {'error':'invalid_row'}
    components=_relative_components(local_path,MEDIA_WRITE_ROOT)
    name=PurePosixPath(str(local_name or '')).name
    if row_id<=0 or components is None or not name or PurePosixPath(name).suffix.lower()!='.strm':
        return {'error':'invalid_target'}
    try:
        connection=sqlite3.connect('file:'+CMS_DB+'?mode=rw',uri=True,timeout=15)
        try:
            connection.execute('PRAGMA busy_timeout=15000')
            with connection:
                cursor=connection.execute(
                    "UPDATE cloud_data SET local_path=?,local_name=?,status=1,"
                    "desc='同步成功',sync_time=?,last_update_time=datetime('now','localtime') "
                    "WHERE id=? AND action='STRM' AND pick_code IS NOT NULL AND pick_code<>''",
                    (str(local_path),name,int(time.time()),row_id),
                )
            return {'ok':True,'updated':cursor.rowcount}
        finally:
            connection.close()
    except sqlite3.Error:
        return {'error':'cms_db_unavailable'}


def localize_cms_rows(updates):
    if not isinstance(updates,list) or not updates or len(updates)>2000:
        return {'error':'invalid_updates'}
    normalized=[]
    for item in updates:
        if not isinstance(item,dict):
            return {'error':'invalid_updates'}
        try:
            row_id=int(item.get('row_id'))
        except (TypeError,ValueError):
            return {'error':'invalid_row'}
        local_path=item.get('local_path')
        local_name=PurePosixPath(str(item.get('local_name') or '')).name
        components=_relative_components(local_path,MEDIA_WRITE_ROOT)
        if row_id<=0 or components is None or not local_name or PurePosixPath(local_name).suffix.lower()!='.strm':
            return {'error':'invalid_target'}
        normalized.append((str(local_path),local_name,int(time.time()),row_id))
    try:
        connection=sqlite3.connect('file:'+CMS_DB+'?mode=rw',uri=True,timeout=30)
        try:
            connection.execute('PRAGMA busy_timeout=30000')
            with connection:
                cursor=connection.executemany(
                    "UPDATE cloud_data SET local_path=?,local_name=?,status=1,"
                    "desc='同步成功',sync_time=?,last_update_time=datetime('now','localtime') "
                    "WHERE id=? AND action='STRM' AND pick_code IS NOT NULL AND pick_code<>''",
                    normalized,
                )
            return {'ok':True,'updated':max(0,cursor.rowcount)}
        finally:
            connection.close()
    except sqlite3.Error:
        return {'error':'cms_db_unavailable'}

def auth_identity(token, data_dir='/emby-data'):
    if not isinstance(token,str) or not token or len(token)>1024 or any(c.isspace() for c in token):
        return {'error':'invalid_token'}
    auth=sqlite3.connect('file:'+data_dir+'/authentication.db?mode=ro',uri=True,timeout=2)
    try:
        rows=auth.execute('SELECT UserId FROM Tokens_2 WHERE AccessToken=? AND IsActive=1 LIMIT 2',(token,)).fetchall()
    finally:
        auth.close()
    if len(rows)!=1:return {'identity':None}
    if not rows[0][0]:return {'identity':'service'}
    users=sqlite3.connect('file:'+data_dir+'/users.db?mode=ro',uri=True,timeout=2)
    try:
        row=users.execute('SELECT guid FROM LocalUsersv2 WHERE Id=?',(rows[0][0],)).fetchone()
    finally:
        users.close()
    if not row:return {'identity':None}
    value=row[0]
    return {'identity':uuid.UUID(bytes_le=value).hex if isinstance(value,bytes) else uuid.UUID(str(value)).hex}

def query_identity(token):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as conn:
        conn.settimeout(5)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({'operation':'auth_identity','token':token})+'\n').encode())
        with conn.makefile('rb') as reader:
            result=json.loads(reader.readline(1024))
    if not isinstance(result,dict) or result.get('error') or 'identity' not in result:
        raise PermissionError('Emby 身份不可核验')
    return result['identity']

def metadata(path):
    if not isinstance(path,str) or len(path)>4096 or '\x00' in path:
        return {'error':'invalid_path'}
    parts=PurePosixPath(path).parts
    root=PurePosixPath(ROOT).parts
    if parts[:len(root)]!=root or len(parts)<=len(root) or '..' in parts:
        return {'error':'outside_media'}
    fd=None
    try:
        fd=os.open(ROOT,DIR_OPEN_FLAGS)
        for component in parts[len(root):-1]:
            new=os.open(component,DIR_OPEN_FLAGS,dir_fd=fd)
            os.close(fd);fd=new
        info=os.stat(parts[-1],dir_fd=fd,follow_symlinks=False)
        if stat.S_ISLNK(info.st_mode):return {'error':'symlink_not_allowed'}
        return {'is_file':stat.S_ISREG(info.st_mode),'size':info.st_size}
    except FileNotFoundError:
        return {'is_file':False,'size':0}
    except OSError:
        return {'error':'path_unavailable'}
    finally:
        if fd is not None:os.close(fd)

def query(path):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as conn:
        conn.settimeout(3)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({'path':str(path)})+'\n').encode())
        with conn.makefile('rb') as reader:
            result=json.loads(reader.readline(1024))
    if not isinstance(result,dict) or result.get('error'):
        raise PermissionError('媒体元数据不可核验')
    return bool(result['is_file']),int(result['size'])


def list_directory(path):
    entries=[]
    offset=0
    while True:
        with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as conn:
            conn.settimeout(10)
            conn.connect(SOCKET)
            conn.sendall((json.dumps({
                'operation':'strm_directory',
                'path':str(path),
                'offset':offset,
            })+'\n').encode())
            with conn.makefile('rb') as reader:
                result=json.loads(reader.readline(1024*1024))
        if not isinstance(result,dict) or result.get('error') or not isinstance(result.get('entries'),list):
            raise PermissionError('媒体目录不可读取')
        entries.extend(result['entries'])
        next_offset=result.get('next_offset')
        if next_offset is None:
            return entries
        if type(next_offset) is not int or next_offset<=offset:
            raise PermissionError('媒体目录分页无效')
        offset=next_offset


def rebuild(path,content):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as conn:
        conn.settimeout(10)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({'operation':'strm_rebuild','path':str(path),'content':str(content)})+'\n').encode())
        with conn.makefile('rb') as reader:
            result=json.loads(reader.readline(4096))
    if not isinstance(result,dict) or result.get('error'):
        raise PermissionError('STRM 无法写入')
    return result


def localize(row_id,local_path,local_name):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as conn:
        conn.settimeout(20)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({
            'operation':'cms_localize',
            'row_id':int(row_id),
            'local_path':str(local_path),
            'local_name':str(local_name),
        })+'\n').encode())
        with conn.makefile('rb') as reader:
            result=json.loads(reader.readline(4096))
    if not isinstance(result,dict) or result.get('error'):
        raise PermissionError('CMS 记录无法更新')
    return result


def localize_many(updates):
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as conn:
        conn.settimeout(45)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({
            'operation':'cms_localize_batch',
            'updates':list(updates),
        })+'\n').encode())
        with conn.makefile('rb') as reader:
            result=json.loads(reader.readline(4096))
    if not isinstance(result,dict) or result.get('error'):
        raise PermissionError('CMS 记录无法批量更新')
    return result


_EMPTY_DIR_IGNORABLE_JUNK = frozenset({'.ds_store', 'thumbs.db', 'desktop.ini'})
_EMPTY_DIR_EXCLUDED_PREFIXES = ('/media/115',)


def _empty_dir_root_allowed(raw_root):
    if not isinstance(raw_root, str) or not raw_root or '\x00' in raw_root:
        return None
    if not os.path.isabs(raw_root):
        return None
    try:
        canonical = os.path.realpath(raw_root)
    except (OSError, ValueError):
        return None
    if canonical in ('/', ROOT) or not canonical.startswith(ROOT + '/'):
        return None
    for prefix in _EMPTY_DIR_EXCLUDED_PREFIXES:
        if canonical == prefix or canonical.startswith(prefix + '/'):
            return None
    base = os.path.basename(canonical.rstrip('/'))
    if not base or base.startswith('.') or base.startswith('#'):
        return None
    if not os.path.isdir(canonical):
        return None
    return canonical


def _empty_dir_mount_writable(canonical_root):
    try:
        st = os.statvfs(canonical_root)
        if getattr(os, 'ST_RDONLY', 0) and (st.f_flag & os.ST_RDONLY):
            return False
        return os.access(canonical_root, os.W_OK)
    except OSError:
        return False


def _empty_dir_effectively_empty(target):
    try:
        for current, dirs, files in os.walk(target, followlinks=False):
            for d in dirs:
                if os.path.islink(os.path.join(current, d)):
                    return False
            for f in files:
                if f.casefold() not in _EMPTY_DIR_IGNORABLE_JUNK:
                    return False
        return True
    except OSError:
        return False


def _empty_dir_is_protected(candidate_real, protected_paths):
    for p in protected_paths:
        if candidate_real == p or candidate_real.startswith(p + '/') or p.startswith(candidate_real + '/'):
            return True
    return False


def scan_empty_dirs_op(roots, protected, min_age_seconds=300):
    now_ts = time.time()
    min_age = max(0, int(min_age_seconds or 0))
    allowed_roots = []
    seen_roots = set()
    for r in (roots or ()):
        canonical = _empty_dir_root_allowed(r)
        if canonical and canonical not in seen_roots:
            seen_roots.add(canonical)
            allowed_roots.append(canonical)
    protected_real = set()
    for p in (protected or ()):
        if isinstance(p, str) and os.path.isabs(p) and '\x00' not in p:
            try:
                protected_real.add(os.path.realpath(p))
            except (OSError, ValueError):
                pass
    items = []
    seen = set()
    for root_path in allowed_roots:
        writable = _empty_dir_mount_writable(root_path)
        try:
            names = sorted(os.listdir(root_path), key=str.casefold)
        except OSError:
            continue
        for name in names:
            if name.startswith('.') or name.startswith('#'):
                continue
            full = os.path.join(root_path, name)
            if os.path.islink(full) or not os.path.isdir(full):
                continue
            try:
                real = os.path.realpath(full)
                st = os.stat(full)
            except OSError:
                continue
            if real in seen or _empty_dir_is_protected(real, protected_real):
                continue
            if now_ts - st.st_mtime < min_age:
                continue
            if not _empty_dir_effectively_empty(real):
                continue
            seen.add(real)
            items.append({
                'row_id': f'empty-dir|{real}',
                'task_id': real,
                'client_id': 0,
                'client_name': '本地目录',
                'name': name,
                'status': 'empty',
                'save_path': real,
                'root_path': root_path,
                'reason_code': 'empty_dir',
                'reason': '本地空文件夹（无有效媒体文件）' if writable else '本地空文件夹（目录当前为只读挂载）',
                'writable': writable,
                'mtime': int(st.st_mtime),
                'size': 0,
                'file_count': 0,
                'missing_file_count': 0,
                'delete_files': True,
            })
    return {'ok': True, 'items': items}


def remove_empty_dir_op(target_path, roots):
    if not isinstance(target_path, str) or not target_path or '\x00' in target_path or not os.path.isabs(target_path):
        return {'ok': False, 'message': '路径无效'}
    try:
        canonical = os.path.realpath(target_path)
    except (OSError, ValueError):
        return {'ok': False, 'message': '路径无效'}
    if os.path.islink(canonical) or not os.path.isdir(canonical):
        return {'ok': False, 'message': '目录不存在'}
    within = False
    for r in (roots or ()):
        root_real = _empty_dir_root_allowed(r)
        if root_real and canonical != root_real and canonical.startswith(root_real + '/'):
            within = True
            if not _empty_dir_mount_writable(root_real):
                return {'ok': False, 'message': '目录为只读挂载，需开启读写权限'}
            break
    if not within:
        return {'ok': False, 'message': '目录不在允许清理的下载路径内'}
    if not _empty_dir_effectively_empty(canonical):
        return {'ok': False, 'message': '目录非空，已跳过'}
    try:
        for current, dirs, files in os.walk(canonical, topdown=False, followlinks=False):
            for f in files:
                if f.casefold() in _EMPTY_DIR_IGNORABLE_JUNK:
                    os.unlink(os.path.join(current, f))
                else:
                    return {'ok': False, 'message': '目录包含有效文件，已中止'}
            os.rmdir(current)
        return {'ok': True, 'message': '已删除本地空文件夹'}
    except OSError as exc:
        return {'ok': False, 'message': f'删除失败: {exc.strerror or type(exc).__name__}'}


def scan_empty_dirs(roots, protected, min_age_seconds=300):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.settimeout(20)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({
            'operation': 'empty_dirs_scan',
            'roots': list(roots or ()),
            'protected': list(protected or ()),
            'min_age_seconds': int(min_age_seconds or 0),
        }) + '\n').encode())
        with conn.makefile('rb') as reader:
            result = json.loads(reader.readline(2 * 1024 * 1024))
    if not isinstance(result, dict) or not result.get('ok') or not isinstance(result.get('items'), list):
        raise PermissionError('空文件夹扫描不可用')
    return result['items']


def remove_empty_dir(target_path, roots):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
        conn.settimeout(20)
        conn.connect(SOCKET)
        conn.sendall((json.dumps({
            'operation': 'empty_dir_remove',
            'path': str(target_path),
            'roots': list(roots or ()),
        }) + '\n').encode())
        with conn.makefile('rb') as reader:
            result = json.loads(reader.readline(8192))
    if not isinstance(result, dict):
        return False, '空文件夹删除响应无效'
    return bool(result.get('ok')), str(result.get('message') or '操作完成')

class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.request.settimeout(20)
        uid=struct.unpack('3i',self.request.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))[1]
        if uid not in (0,APP_UID):return
        try:
            request_line=self.rfile.readline(MAX_BROKER_REQUEST+1)
            if not request_line or len(request_line)>MAX_BROKER_REQUEST:
                raise ValueError('request_too_large')
            data=json.loads(request_line)
            if data.get('operation') in ('strm_directory','strm_stat'):
                # This script is also run directly by the root broker entrypoint.
                if __package__:
                    from .scrape_history_source import dispatch
                else:
                    from scrape_history_source import dispatch
                result=dispatch(data)
            elif data.get('operation')=='strm_rebuild':
                result=write_strm(data.get('path'),data.get('content'))
            elif data.get('operation')=='cms_localize':
                result=localize_cms_row(data.get('row_id'),data.get('local_path'),data.get('local_name'))
            elif data.get('operation')=='cms_localize_batch':
                result=localize_cms_rows(data.get('updates'))
            elif data.get('operation')=='empty_dirs_scan':
                result=scan_empty_dirs_op(data.get('roots'),data.get('protected'),data.get('min_age_seconds',300))
            elif data.get('operation')=='empty_dir_remove':
                result=remove_empty_dir_op(data.get('path'),data.get('roots'))
            else:
                result=auth_identity(data.get('token')) if data.get('operation')=='auth_identity' else metadata(data.get('path'))
        except Exception:
            result={'error':'invalid_request'}
        self.wfile.write((json.dumps(result)+'\n').encode())

def serve():
    if os.path.lexists(SOCKET):
        if not stat.S_ISSOCK(os.lstat(SOCKET).st_mode):raise RuntimeError('invalid socket path')
        os.unlink(SOCKET)
    server=socketserver.UnixStreamServer(SOCKET,Handler)
    os.chown(SOCKET,APP_UID,APP_GID);os.chmod(SOCKET,0o660)
    with server:server.serve_forever()

if __name__=='__main__':serve()
