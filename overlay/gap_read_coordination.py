"""Join official read limits while retaining Refiner's async clients and cache."""
from __future__ import annotations
import asyncio
from concurrent.futures import TimeoutError as FutureTimeout
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from inspect import signature
import threading
import httpx

_scope = ContextVar('ep_gap_read_scope', default=None)

@contextmanager
def read_scope(cancel_event=None):
    event = cancel_event if cancel_event is not None else threading.Event()
    token = _scope.set(event)
    try:
        yield event
    finally:
        _scope.reset(token)

def background_reads(event_factory=None):
    def decorate(fn):
        @wraps(fn)
        async def wrapped(*args, **kwargs):
            with read_scope(event_factory() if event_factory else None) as event:
                try:
                    return await fn(*args, **kwargs)
                except asyncio.CancelledError:
                    event.set()
                    raise
        # Resolve postponed annotations in the endpoint module before FastAPI
        # inspects this cross-module wrapper; otherwise JSON payloads become query fields.
        wrapped.__signature__ = signature(fn, eval_str=True)
        return wrapped
    return decorate

class GatewayAsyncClient(httpx.AsyncClient):
    """Only scoped GET requests use the same six slots as the official calendar.

    The actual transport stays on its owning event loop. Writes and unrelated
    clients keep their original behavior; cancellation belongs to one scan.
    """
    async def get(self, url, **kwargs):
        event = _scope.get()
        if event is None:
            return await super().get(url, **kwargs)
        from app.core.service_gateway import gateway
        from app.core.task_runtime import TaskCancelled
        loop = asyncio.get_running_loop()
        transport_get = super().get
        request_cancel = threading.Event()
        def sender(method, target, **options):
            future = asyncio.run_coroutine_threadsafe(transport_get(target, **options), loop)
            while True:
                if event.is_set() or request_cancel.is_set():
                    future.cancel()
                    raise TaskCancelled('缺集查询已取消')
                try:
                    return future.result(timeout=0.1)
                except FutureTimeout:
                    continue
        try:
            return await asyncio.to_thread(
                gateway.request, sender, 'GET', str(url),
                wait_timeout=30.0, cancel_event=event, **kwargs,
            )
        except asyncio.CancelledError:
            request_cancel.set()
            raise


def official_read(fn, *args, **kwargs):
    """Carry the same cancellation token into official synchronous TMDB helpers."""
    from app.core.service_gateway import background_read_queue
    event = _scope.get()
    if event is None:
        return fn(*args, **kwargs)
    with background_read_queue(cancel_event=event, wait_timeout=30.0):
        return fn(*args, **kwargs)
