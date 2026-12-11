"""Allow the existing library poster route through the user portal firewall.

The vendor community server runs ``app.main.user_portal_app`` in front of the
main FastAPI app.  Its narrow path allowlist currently blocks
``/api/library/image/{item_id}``, even though that route is authenticated by
FastAPI and is used by the user portal itself.

This patch keeps the vendor portal wrapper intact for every other scope.  Only
an exact, single-segment library image path is sent directly to the existing
FastAPI app, where normal routing and authentication still apply.
"""

from __future__ import annotations

import inspect
import logging
import re
import threading
from functools import wraps
from typing import Any, Awaitable, Callable

logger = logging.getLogger(__name__)

LIBRARY_IMAGE_PREFIX = "/api/library/image/"
_LIBRARY_IMAGE_PATH_RE = re.compile(
    r"\A/api/library/image/[A-Za-z0-9_-]{1,128}\Z"
)
_PATCH_MARKER = "_ep_portal_poster_patch"
_INSTALL_LOCK = threading.RLock()

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]
ASGIApp = Callable[[dict[str, Any], ASGIReceive, ASGISend], Any]


def is_portal_poster_scope(scope: Any) -> bool:
    """Return whether *scope* is the exact user-facing library image route."""

    if not isinstance(scope, dict) or scope.get("type") != "http":
        return False

    path = scope.get("path")
    return isinstance(path, str) and _LIBRARY_IMAGE_PATH_RE.fullmatch(path) is not None


async def _call_asgi(
    application: ASGIApp,
    scope: dict[str, Any],
    receive: ASGIReceive,
    send: ASGISend,
) -> None:
    result = application(scope, receive, send)
    if inspect.isawaitable(result):
        await result


def wrap_user_portal_app(
    original: ASGIApp,
    fastapi_app: ASGIApp,
) -> ASGIApp:
    """Build an idempotent portal wrapper around two ASGI callables."""

    if getattr(original, _PATCH_MARKER, False):
        return original
    if not callable(original):
        raise TypeError("user_portal_app is not callable")
    if not callable(fastapi_app):
        raise TypeError("FastAPI app is not callable")

    @wraps(original)
    async def portal_with_library_posters(
        scope: dict[str, Any],
        receive: ASGIReceive,
        send: ASGISend,
    ) -> None:
        if is_portal_poster_scope(scope):
            await _call_asgi(fastapi_app, scope, receive, send)
            return
        await _call_asgi(original, scope, receive, send)

    setattr(portal_with_library_posters, _PATCH_MARKER, True)
    setattr(portal_with_library_posters, "_ep_portal_poster_original", original)
    setattr(portal_with_library_posters, "_ep_portal_poster_fastapi_app", fastapi_app)
    return portal_with_library_posters


def _set_status(main_module: Any, status: str) -> None:
    try:
        app = getattr(main_module, "app", None)
        state = getattr(app, "state", None)
        if state is not None:
            state.ep_portal_poster_patch = status
    except Exception:
        # Runtime state is diagnostic only and must never affect startup.
        pass


def install_portal_poster_patch(main_module: Any | None = None) -> bool:
    """Patch ``app.main.user_portal_app`` without making startup fail closed."""

    try:
        if main_module is None:
            import app.main as main_module

        with _INSTALL_LOCK:
            original = getattr(main_module, "user_portal_app", None)
            fastapi_app = getattr(main_module, "app", None)

            if getattr(original, _PATCH_MARKER, False):
                _set_status(main_module, "installed")
                return True

            wrapped = wrap_user_portal_app(original, fastapi_app)
            setattr(main_module, "user_portal_app", wrapped)
            _set_status(main_module, "installed")

        logger.info("[EP-PORTAL-POSTER] patch_installed")
        print("[EP-PORTAL-POSTER] patch_installed", flush=True)
        return True
    except Exception as exc:
        logger.error(
            "[EP-PORTAL-POSTER] install_failed: %s",
            type(exc).__name__,
        )
        print(
            f"[EP-PORTAL-POSTER] install_failed: {type(exc).__name__}",
            flush=True,
        )
        if main_module is not None:
            _set_status(main_module, "failed")
        return False


__all__ = [
    "LIBRARY_IMAGE_PREFIX",
    "install_portal_poster_patch",
    "is_portal_poster_scope",
    "wrap_user_portal_app",
]
