import json
import logging
import sqlite3
import threading
import time
import traceback
import uuid
from contextlib import closing
from pathlib import Path
from overlay.download_cleanup import run as execute, DB

log=logging.getLogger(__name__)
_gate=threading.Lock()
_state_lock=threading.Lock()
_state=dict(run_id=None,running=False,phase='idle',checked=0,total=0,matched=0,deleted=0,failed=0,uncertain=0,error='')

def update(**values):
    with _state_lock:
        _state.update(values)

def persist(state):
    with closing(sqlite3.connect(DB,timeout=10)) as db:
        db.execute('CREATE TABLE IF NOT EXISTS cleanup_runs(run_id TEXT PRIMARY KEY,started INTEGER,payload TEXT)')
        db.execute('INSERT OR REPLACE INTO cleanup_runs VALUES(?,?,?)',(state['run_id'],state['started'],json.dumps(state,ensure_ascii=False)))
        db.commit()

def stored(run_id=None):
    if not DB.exists(): return None
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True,timeout=5)) as db:
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cleanup_runs'").fetchone(): return None
        row=db.execute('SELECT payload FROM cleanup_runs WHERE run_id=?',(run_id,)).fetchone() if run_id else db.execute('SELECT payload FROM cleanup_runs ORDER BY started DESC,rowid DESC LIMIT 1').fetchone()
        return json.loads(row[0]) if row else None

def status(run_id=None):
    with _state_lock:
        current=dict(_state)
    if current['run_id'] and (not run_id or current['run_id']==run_id): return current
    old=stored(run_id)
    if old and old.get('running'):
        old.update(running=False,phase='interrupted',error='上轮执行被服务重启中断，请核对历史；不会自动重放该请求')
    if old: return old
    if run_id: return dict(current,run_id=run_id,running=False,phase='not_found',error='未找到本次执行记录，请检查是否提交成功')
    return current

def reserve(run_id=None):
    if not _gate.acquire(False): raise BlockingIOError('清理正在执行')
    try:
        run_id=str(uuid.UUID(run_id)) if run_id else str(uuid.uuid4())
        previous=stored(run_id)
        if previous:
            previous=status(run_id)
            _gate.release()
            return False, previous
        update(run_id=run_id,running=True,phase='connecting',checked=0,total=0,matched=0,deleted=0,failed=0,uncertain=0,skipped=0,error='',started=int(time.time()),finished=None)
        state=status(run_id)
        persist(state)
        return True,state
    except Exception:
        update(running=False,phase='error',error='执行记录无法保存，未开始清理')
        _gate.release()
        raise

def perform(apply=True):
    try:
        result=execute(apply=apply,progress=update)
        problems=result['failed']+result['uncertain']
        phase=('partial' if result['deleted'] else 'error') if problems else ('skipped' if result.get('skip_reason') else 'done')
        update(phase=phase,checked=result['checked'],total=result['total'],matched=len(result['candidates']),deleted=result['deleted'],failed=result['failed'],uncertain=result['uncertain'],skipped=result['skipped'],error=(f"失败 {result['failed']} 个，结果待确认 {result['uncertain']} 个，请查看历史" if problems else result.get('skip_reason','')))
        return result
    except Exception as exc:
        # Log code locations and type only; exceptions may contain credentials/URLs.
        frames=[f'{Path(f.filename).name}:{f.lineno}:{f.name}' for f in traceback.extract_tb(exc.__traceback__)]
        log.error('[下载清理] run_id=%s error=%s frames=%s',_state['run_id'],type(exc).__name__,frames)
        update(phase='error',error='清理失败：'+type(exc).__name__+'，请检查后台日志及清理历史')
    finally:
        update(running=False,finished=int(time.time()))
        try: persist(status())
        except Exception as exc:
            log.error('[下载清理] 执行记录保存失败: %s',type(exc).__name__)
            update(phase='error',error='执行结果保存失败，请检查后台日志与下载器')
        finally: _gate.release()

def run(apply=True):
    reserved,previous=reserve()
    return perform(apply) if reserved else previous

def start(run_id=None):
    if run_id:
        previous=status(str(uuid.UUID(run_id)))
        if previous.get('run_id') and previous['phase']!='not_found':
            return previous
    reserved,initial=reserve(run_id)
    if not reserved: return initial
    try: threading.Thread(target=perform,name='cleanup-manual',daemon=True).start()
    except Exception:
        update(running=False,phase='error',error='无法启动清理线程',finished=int(time.time()))
        try: persist(status())
        finally: _gate.release()
        raise
    return initial
