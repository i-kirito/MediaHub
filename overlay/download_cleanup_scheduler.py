"""EmbyPulse-owned hourly cleanup; no desktop scheduler dependency."""
import logging
import threading
from contextlib import asynccontextmanager

from overlay.cleanup_job import run

log = logging.getLogger(__name__)


def install(app):
    if getattr(app.state, 'download_cleanup_installed', False):
        return
    app.state.download_cleanup_installed = True
    stop = threading.Event()

    def worker():
        # Allow startup authentication/compatibility hooks to finish first.
        if stop.wait(30):
            return
        while not stop.is_set():
            try:
                run(apply=True)
            except BlockingIOError:
                log.info('[下载清理] 已有核验进程，本轮跳过')
            except Exception as exc:
                log.error('[下载清理] 本轮失败: %s', type(exc).__name__)
            stop.wait(3600)

    def start():
        thread = threading.Thread(target=worker, name='download-cleanup', daemon=True)
        app.state.download_cleanup_thread = thread
        thread.start()
        log.info('[下载清理] NAS 后台每小时清理已启动')

    original_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        async with original_lifespan(application) as state:
            start()
            try:
                yield state
            finally:
                stop.set()

    app.router.lifespan_context = lifespan
