"""Lifecycle-owned Studio tasks. Works with FastAPI's custom/merged lifespan."""
import asyncio
import contextlib
import datetime as dt
import logging

log=logging.getLogger(__name__)

def utc_text(): return dt.datetime.now(dt.timezone.utc).isoformat()

class ManagedTask:
    def __init__(self,name,tick,interval):
        self.name=name; self.tick=tick; self.interval=interval; self.task=None
        self.started_at=None; self.last_tick_at=None; self.last_finished_at=None; self.error=''
    def start(self):
        if self.task is None or self.task.done():
            self.started_at=utc_text()
            self.task=asyncio.create_task(self.loop(),name=self.name)
            log.warning('[STUDIO-SCHEDULER] started %s',self.name)
    async def loop(self):
        while True:
            self.last_tick_at=utc_text()
            try:
                await self.tick(); self.last_finished_at=utc_text();self.error=''
            except asyncio.CancelledError: raise
            except Exception as e:
                self.error=type(e).__name__
                log.exception('[STUDIO-SCHEDULER] tick failed %s',self.name)
            await asyncio.sleep(self.interval)
    async def stop(self):
        if self.task:
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError): await self.task
    def state(self):
        return {'running':bool(self.task and not self.task.done()),'started_at':self.started_at,
                'last_tick_at':self.last_tick_at,'last_finished_at':self.last_finished_at,'error':self.error}

def attach(app,name,tick,interval=20):
    registry=getattr(app.state,'studio_managed_tasks',None)
    if registry is None:
        registry={};app.state.studio_managed_tasks=registry;app.state.studio_lifespan_started=False
        previous=app.router.lifespan_context
        @contextlib.asynccontextmanager
        async def lifespan(application):
            async with previous(application) as state:
                app.state.studio_lifespan_started=True
                for worker in list(registry.values()): worker.start()
                try: yield state
                finally:
                    app.state.studio_lifespan_started=False
                    await asyncio.gather(*(worker.stop() for worker in list(registry.values())))
        app.router.lifespan_context=lifespan
    if name not in registry: registry[name]=ManagedTask(name,tick,interval)
    if app.state.studio_lifespan_started: registry[name].start()
    return registry[name]
