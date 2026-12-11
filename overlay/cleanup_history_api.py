"""Read-only, admin-authenticated automatic-cleanup history."""
import sqlite3
from pathlib import Path

from fastapi import Depends, Query, Request
from urllib.parse import urlsplit
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict
from uuid import UUID

class RunRequest(BaseModel):
    model_config = ConfigDict(extra='forbid')
    run_id: UUID | None = None

DB = Path('/workspace/data/download-cleanup.sqlite3')


def read_history(limit=50, offset=0):
    if not DB.exists():
        return {'items': [], 'total': 0}
    with sqlite3.connect(DB.as_uri() + '?mode=ro', uri=True, timeout=5) as db:
        db.row_factory = sqlite3.Row
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='history'").fetchone():
            return {'items': [], 'total': 0}
        total = db.execute('SELECT COUNT(*) FROM history').fetchone()[0]
        rows = db.execute('SELECT id,timestamp,name,reason,progress,result FROM history ORDER BY id DESC LIMIT ? OFFSET ?', (limit, offset))
        return {'items': [dict(row) for row in rows], 'total': total}


def install(app):
    from app.core.deps import require_admin
    from overlay.download_cleanup_scheduler import install as install_scheduler
    install_scheduler(app)

    @app.get('/api/download-center/cleanup-status', dependencies=[Depends(require_admin)], include_in_schema=False)
    def cleanup_status(run_id: str | None = Query(None, max_length=64)):
        from overlay.cleanup_job import status
        return JSONResponse({'status': 'success', 'data': status(run_id)}, headers={'Cache-Control': 'no-store'})

    @app.post('/api/download-center/cleanup-run', dependencies=[Depends(require_admin)], include_in_schema=False)
    def execute_cleanup(request: Request, body: RunRequest | None = None):
        origin = request.headers.get('origin')
        if request.headers.get('sec-fetch-site') == 'cross-site' or (origin and urlsplit(origin).netloc != request.headers.get('host')):
            return JSONResponse({'status': 'error', 'message': '请求来源无效'}, status_code=403)
        from overlay.cleanup_job import start
        try:
            result = start(str(body.run_id) if body and body.run_id else None)
            return JSONResponse({'status': 'success', 'data': result}, headers={'Cache-Control': 'no-store'})
        except BlockingIOError:
            return JSONResponse({'status': 'error', 'message': '清理正在执行，请稍后刷新历史'}, status_code=409)
        except Exception:
            return JSONResponse({'status': 'error', 'message': '执行失败，请检查清理历史及后台日志'}, status_code=503)

    @app.get('/api/download-center/cleanup-history', dependencies=[Depends(require_admin)], include_in_schema=False)
    def history(limit: int = Query(50, ge=1, le=100), offset: int = Query(0, ge=0)):
        try:
            return JSONResponse({'status': 'success', 'data': read_history(limit, offset)}, headers={'Cache-Control': 'no-store'})
        except sqlite3.Error:
            return JSONResponse({'status': 'error', 'message': '清理历史读取失败，请稍后重试'}, status_code=503)
