"""Remove the retired user-operations feature from the private build."""

from __future__ import annotations

from fastapi import Request
from fastapi.responses import PlainTextResponse


_BLOCKED_PREFIXES = ("/api/user-operations/",)
_BLOCKED_PATHS = frozenset({"/user_operations", "/api/user-operations"})


def _blocked(path: str) -> bool:
    return path in _BLOCKED_PATHS or any(path.startswith(prefix) for prefix in _BLOCKED_PREFIXES)


def install(app) -> None:
    # Remove already-registered routes so direct links no longer expose the page.
    app.routes[:] = [
        route
        for route in app.routes
        if not _blocked(str(getattr(route, "path", "")))
    ]

    @app.middleware("http")
    async def block_retired_user_operations(request: Request, call_next):
        if _blocked(request.url.path):
            return PlainTextResponse("Not Found", status_code=404)
        return await call_next(request)
