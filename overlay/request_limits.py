"""Pre-parse request body limits for the admin and user-portal listeners.

The limits are enforced before FastAPI / Starlette parses JSON, multipart or
form bodies.  A request whose declared Content-Length is too large is rejected
without invoking the application at all.  Requests without a trustworthy
Content-Length (chunked, or a forged smaller value) are counted while the body
is streamed and are rejected before the over-limit chunk is handed downstream.
"""

from __future__ import annotations

import json
import os
from typing import Any, Awaitable, Callable

_MIB = 1024 * 1024


def _env_bytes(name: str, default: int) -> int:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


DEFAULT_LIMIT = _env_bytes("EP_REQUEST_MAX_BYTES", 8 * _MIB)
UPLOAD_LIMIT = _env_bytes("EP_UPLOAD_MAX_BYTES", 16 * _MIB)
BACKUP_LIMIT = _env_bytes("EP_BACKUP_UPLOAD_MAX_BYTES", 512 * _MIB)
WEBHOOK_LIMIT = _env_bytes("EP_WEBHOOK_MAX_BYTES", 16 * _MIB)
READ_LIMIT = _env_bytes("EP_READ_MAX_BYTES", 1 * _MIB)

_BACKUP_PATHS = (
    "/api/plugins/user_backup/upload",
    "/api/db/restore",
)
_UPLOAD_HINTS = ("/avatar", "/upload", "/icon")
_WEBHOOK_PREFIXES = ("/api/v1/webhook", "/api/bot/")
_BODY_METHODS = {"POST", "PUT", "PATCH"}


def limit_for(path: str, method: str) -> tuple[int, str]:
    """Return (bytes, route-class) for a request path and method."""

    lowered = (path or "/").lower()
    if any(lowered == item or lowered.startswith(item + "/") for item in _BACKUP_PATHS):
        return BACKUP_LIMIT, "backup-upload"
    if any(hint in lowered for hint in _UPLOAD_HINTS):
        return UPLOAD_LIMIT, "upload"
    if any(lowered.startswith(prefix) for prefix in _WEBHOOK_PREFIXES):
        return WEBHOOK_LIMIT, "webhook"
    if method.upper() in _BODY_METHODS:
        return DEFAULT_LIMIT, "default-write"
    return READ_LIMIT, "read"


class _BodyTooLarge(Exception):
    pass


async def _send_json(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    payload: dict[str, Any],
) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode()
    headers = [
        (b"content-type", b"application/json; charset=utf-8"),
        (b"content-length", str(len(body)).encode()),
        (b"cache-control", b"no-store"),
        (b"connection", b"close"),
    ]
    await send({"type": "http.response.start", "status": status, "headers": headers})
    await send({"type": "http.response.body", "body": body})


async def _reject(
    send: Callable[[dict[str, Any]], Awaitable[None]],
    status: int,
    error: str,
    limit: int | None = None,
    route_class: str | None = None,
) -> None:
    payload: dict[str, Any] = {"status": "error", "error": error}
    if status == 413:
        payload["message"] = "请求体超过允许大小"
        payload["limit"] = limit
        payload["route_class"] = route_class
    elif status == 400:
        payload["message"] = "无效的 Content-Length"
    await _send_json(send, status, payload)


class RequestBodyLimitMiddleware:
    """ASGI middleware that bounds request bodies before application parsing."""

    def __init__(self, app: Callable[..., Awaitable[None]]) -> None:
        self.app = app

    async def __call__(
        self,
        scope: dict[str, Any],
        receive: Callable[[], Awaitable[dict[str, Any]]],
        send: Callable[[dict[str, Any]], Awaitable[None]],
    ) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        path = scope.get("path") or "/"
        method = (scope.get("method") or "GET").upper()
        limit, route_class = limit_for(path, method)

        headers: dict[str, str] = {}
        for key, value in scope.get("headers") or ():
            headers[key.decode("latin1").lower()] = value.decode("latin1")

        declared = headers.get("content-length")
        if declared is not None:
            try:
                declared_size = int(declared.strip())
                if declared_size < 0:
                    raise ValueError
            except ValueError:
                await _reject(send, 400, "invalid_content_length")
                return
            if declared_size > limit:
                await _reject(send, 413, "payload_too_large", limit, route_class)
                return

        received = 0
        overflowed = False
        started = False
        replaced = False

        async def limited_receive() -> dict[str, Any]:
            nonlocal received, overflowed
            message = await receive()
            if message.get("type") == "http.request":
                chunk = message.get("body") or b""
                received += len(chunk)
                if received > limit:
                    overflowed = True
                    raise _BodyTooLarge()
            return message

        async def guarded_send(message: dict[str, Any]) -> None:
            nonlocal started, replaced
            message_type = message.get("type")
            if message_type == "http.response.start":
                started = True
                if overflowed:
                    replaced = True
                    await _reject(send, 413, "payload_too_large", limit, route_class)
                    return
            if replaced:
                return
            await send(message)

        try:
            await self.app(scope, limited_receive, guarded_send)
        except _BodyTooLarge:
            if not started and not replaced:
                await _reject(send, 413, "payload_too_large", limit, route_class)


def _inner_app(app: Any) -> Any:
    seen: set[int] = set()
    while not hasattr(app, "add_middleware") and id(app) not in seen:
        seen.add(id(app))
        inner = getattr(app, "app", None)
        if inner is None:
            break
        app = inner
    return app


_INSTALLED = False


def install(app: Any) -> Any:
    """Install on the real FastAPI app and on the 10308 portal ASGI wrapper."""

    global _INSTALLED
    if _INSTALLED:
        return app
    real = _inner_app(app)
    if not hasattr(real, "add_middleware"):
        raise RuntimeError("request body limit: FastAPI application not found")
    real.add_middleware(RequestBodyLimitMiddleware)

    import app.main as main_module

    portal = getattr(main_module, "user_portal_app", None)
    if portal is not None and not getattr(portal, "__ep_request_limits__", False):
        wrapped = RequestBodyLimitMiddleware(portal)
        setattr(wrapped, "__ep_request_limits__", True)
        main_module.user_portal_app = wrapped

    _INSTALLED = True
    return app
