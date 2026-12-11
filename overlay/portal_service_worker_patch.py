"""Allow the exact public service-worker reset route through the portal gate.

The vendor ``user_portal_app`` firewall runs in front of the FastAPI app and
only permits a narrow set of user-facing paths.  The legacy PWA reset worker is
served by FastAPI at exactly ``/sw.js``, so this patch lets that one public GET
request reach the app while preserving the portal firewall for every other
path.
"""

from __future__ import annotations

import inspect
import logging
import threading
from functools import wraps
from typing import Any, Awaitable, Callable

logger = logging.getLogger(__name__)

SERVICE_WORKER_PATH = "/sw.js"
_PATCH_MARKER = "_ep_portal_service_worker_patch"
_INSTALL_LOCK = threading.RLock()

ASGIReceive = Callable[[], Awaitable[dict[str, Any]]]
ASGISend = Callable[[dict[str, Any]], Awaitable[None]]
ASGIApp = Callable[[dict[str, Any], ASGIReceive, ASGISend], Any]


def is_service_worker_scope(scope: Any) -> bool:
    """Return whether *scope* is the exact public service-worker GET."""

    return (
        isinstance(scope, dict)
        and scope.get("type") == "http"
        and scope.get("method") == "GET"
        and scope.get("path") == SERVICE_WORKER_PATH
    )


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
    """Build an idempotent portal wrapper for the service-worker route."""

    if getattr(original, _PATCH_MARKER, False):
        return original
    if not callable(original):
        raise TypeError("user_portal_app is not callable")
    if not callable(fastapi_app):
        raise TypeError("FastAPI app is not callable")

    @wraps(original)
    async def portal_with_service_worker(
        scope: dict[str, Any],
        receive: ASGIReceive,
        send: ASGISend,
    ) -> None:
        if is_service_worker_scope(scope):
            await _call_asgi(fastapi_app, scope, receive, send)
            return
        await _call_asgi(original, scope, receive, send)

    setattr(portal_with_service_worker, _PATCH_MARKER, True)
    setattr(
        portal_with_service_worker,
        "_ep_portal_service_worker_original",
        original,
    )
    setattr(
        portal_with_service_worker,
        "_ep_portal_service_worker_fastapi_app",
        fastapi_app,
    )
    return portal_with_service_worker


def _set_status(main_module: Any, status: str) -> None:
    try:
        app = getattr(main_module, "app", None)
        state = getattr(app, "state", None)
        if state is not None:
            state.ep_portal_service_worker_patch = status
    except Exception:
        # Runtime state is diagnostic only and must never affect startup.
        pass


def install_portal_service_worker_patch(main_module: Any | None = None) -> bool:
    """Patch ``app.main.user_portal_app`` without failing startup closed."""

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

        logger.info("[EP-PORTAL-SW] patch_installed")
        print("[EP-PORTAL-SW] patch_installed", flush=True)
        return True
    except Exception as exc:
        logger.error(
            "[EP-PORTAL-SW] install_failed: %s",
            type(exc).__name__,
        )
        print(
            f"[EP-PORTAL-SW] install_failed: {type(exc).__name__}",
            flush=True,
        )
        if main_module is not None:
            _set_status(main_module, "failed")
        return False


__all__ = [
    "SERVICE_WORKER_PATH",
    "install_portal_service_worker_patch",
    "is_service_worker_scope",
    "wrap_user_portal_app",
]
