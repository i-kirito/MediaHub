"""EmbyPulse administrator routes; preserves native auth and CSRF middleware."""
from contextlib import asynccontextmanager
from pathlib import Path
import threading
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from .scrape_history import AuditError, EmbyClient
from .scrape_history_groups import GroupedHistory


class BulkFilter(BaseModel):
    library: str = Field('', max_length=128)
    state: str = Field('', max_length=32)
    q: str = Field('', max_length=200)


class BulkPreview(BaseModel):
    action: Literal['check', 'retry']
    filters: BulkFilter


class BulkStart(BulkPreview):
    request_id: str = Field(..., pattern=r'^[a-f0-9]{32}$')
    max_rowid: int = Field(..., ge=0)
    expected_count: int = Field(..., ge=1)


def build_router(history, require_admin, render):
    router=APIRouter(dependencies=[Depends(require_admin)])

    def checked(call):
        try:
            return call()
        except AuditError as e:
            raise HTTPException(409, str(e)) from None

    def ready():
        # Each web worker validates the configured server before a user action.
        history.setup()

    @router.get('/scrape-history', include_in_schema=False)
    def page(request: Request):
        return render(request)

    @router.get('/api/scrape-history')
    def listing(library: str=Query('',max_length=128), state: str=Query('',max_length=32),
                q: str=Query('',max_length=200), page: int=Query(1,ge=1,le=100000)):
        return history.listing(library,state,q,page)

    @router.get('/api/scrape-history/bulk/status')
    def bulk_status():
        return {'bulk': history.bulk_status()}

    @router.post('/api/scrape-history/bulk/preview')
    def bulk_preview(body: BulkPreview):
        def action():
            ready()
            return history.bulk_preview(body.action, body.filters.model_dump())
        return checked(action)

    @router.post('/api/scrape-history/bulk/start')
    def bulk_start(body: BulkStart):
        def action():
            ready()
            return history.bulk_start(body.action, body.filters.model_dump(), body.request_id,
                                      body.max_rowid, body.expected_count)
        return checked(action)

    @router.post('/api/scrape-history/bulk/{run_id}/cancel')
    def bulk_cancel(run_id: str):
        def action():
            ready()
            return history.bulk_cancel(run_id)
        return checked(action)

    @router.get('/api/scrape-history/groups')
    def groups(library: str=Query('',max_length=128), state: str=Query('',max_length=32),
               q: str=Query('',max_length=200), page: int=Query(1,ge=1,le=100000),
               page_size: int=Query(20,ge=1,le=50)):
        return checked(lambda: history.group_listing(library,state,q,page,page_size))

    @router.get('/api/scrape-history/groups/{group_id}/items')
    def group_items(group_id: str, library: str=Query('',max_length=128), state: str=Query('',max_length=32),
                    q: str=Query('',max_length=200), page: int=Query(1,ge=1,le=100000)):
        return checked(lambda: history.group_items(group_id,library,state,q,page))

    @router.get('/api/scrape-history/{key}')
    def detail(key: str):
        return checked(lambda: history.detail(key))

    @router.post('/api/scrape-history/{key}/check')
    def check(key: str):
        def action():
            ready()
            try:
                history.check_one(key)
            except AuditError as e:
                history.record(key)
                with history.db() as c:
                    history.event(c,key,'人工回查失败',str(e))
                raise
            with history.db() as c:
                history.event(c,key,'人工回查','已回查当前 Emby 条目；结果见状态与依据')
            return {'message':'已回查当前 Emby 资料', 'status':'checked'}
        return checked(action)

    @router.post('/api/scrape-history/{key}/retry')
    def retry(key: str):
        def action():
            ready()
            return history.enqueue(key)
        return checked(action)

    @router.get('/scrape-history-assets/{name}',include_in_schema=False)
    def asset(name: str):
        if name not in {'scrape-history.js','scrape-history.css'}:
            raise HTTPException(404)
        return FileResponse(Path(__file__).parent/'static'/name, headers={'Cache-Control':'no-cache','X-Content-Type-Options':'nosniff'})

    return router


def install_scrape_history(app):
    if getattr(app.state,'scrape_history',None) is not None:
        return
    from app.core.config import cfg
    from app.core.database import SYSTEM_DB_PATH
    from app.core.deps import require_admin
    from app.routers import views
    history=GroupedHistory(Path(SYSTEM_DB_PATH).parent/'emby-scrape-history.sqlite3',EmbyClient(cfg))
    def render(request):
        context=views.get_common_vars(request,'scrape_history')
        return views.templates.TemplateResponse('scrape_history.html',context)
    app.include_router(build_router(history,require_admin,render))
    original=app.router.lifespan_context
    @asynccontextmanager
    async def lifespan(application):
        async with original(application) as state:
            history.stop_event.clear()
            worker=threading.Thread(target=history.run_forever,name='emby-scrape-history',daemon=True)
            worker.start()
            totals_worker=threading.Thread(target=history.episode_totals.run_forever,name='history-episode-totals',daemon=True)
            totals_worker.start()
            try:
                yield state
            finally:
                history.stop_event.set()
                worker.join(timeout=2)
                totals_worker.join(timeout=2)
    app.router.lifespan_context=lifespan
    app.state.scrape_history=history
