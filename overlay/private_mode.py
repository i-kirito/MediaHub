"""Private-admin mode ASGI middleware for EmbyPulse.

Enabled by EP_PRIVATE_MODE=true. It disables public store, points, Pro and
general redemption APIs while preserving invite-code onboarding, self-service
renewal codes, 115 binding, playback gates, Telegram notifications and admin
routes.
"""
from __future__ import annotations

import os
from typing import Any, Awaitable, Callable

ASGIApp = Callable[[dict[str, Any], Callable[..., Awaitable[None]], Callable[..., Awaitable[None]]], Awaitable[None]]

# Store / points / Pro and general redemption APIs are disabled in private mode.
# Invite-code registration and /api/user/renew remain available as private
# onboarding and account-maintenance paths.
_BLOCK_EXACT = frozenset({
    "/points",
    "/shop",
    "/api/points",
    "/api/pro",
    "/api/shop",
    "/api/store",
    "/api/redeem",
    "/api/renew",
    "/api/user/points",
    "/api/user/points/checkin",
    "/api/user/points/redeem",
    "/api/user/points/logs",
    "/api/user/redeem",
    "/api/slot",
    "/api/scratch",
    "/api/wheel",
    "/api/guess",
    "/api/lottery",
})
_BLOCK_PREFIXES = (
    "/api/points/",
    "/api/pro/",
    "/api/shop/",
    "/api/store/",
    "/api/redeem/",
    "/api/renew/",
    "/api/user/points/",
    "/api/user/redeem/",
    "/api/slot/",
    "/api/scratch/",
    "/api/wheel/",
    "/api/guess/",
    "/api/lottery/",
)


def private_mode_enabled(value: str | None = None) -> bool:
    """Parse the feature flag conservatively; only an explicit true enables it."""
    raw = os.getenv("EP_PRIVATE_MODE", "true") if value is None else value
    return str(raw).strip().lower() in {"1", "true", "yes", "on"}


def is_blocked_path(path: str) -> bool:
    normalized = "/" + path.lstrip("/")
    if normalized != "/":
        normalized = normalized.rstrip("/")
    return normalized in _BLOCK_EXACT or any(normalized.startswith(p) for p in _BLOCK_PREFIXES)


async def _not_found(send: Callable[..., Awaitable[None]]) -> None:
    body = b"Not Found"
    await send({"type": "http.response.start", "status": 404,
                "headers": [(b"content-type", b"text/plain; charset=utf-8"),
                             (b"content-length", str(len(body)).encode())]})
    await send({"type": "http.response.body", "body": body})


class PrivateModeMiddleware:
    """ASGI middleware; websocket and non-HTTP scopes pass through unchanged."""

    def __init__(self, app: ASGIApp, enabled: bool | None = None) -> None:
        self.app = app
        self.enabled = private_mode_enabled() if enabled is None else enabled

    async def __call__(self, scope: dict[str, Any], receive: Callable[..., Awaitable[Any]], send: Callable[..., Awaitable[None]]) -> None:
        if self.enabled and scope.get("type") == "http" and is_blocked_path(scope.get("path", "")):
            await _not_found(send)
            return
        await self.app(scope, receive, send)


def install_private_mode(app: Any, enabled: bool | None = None) -> Any:
    """Return *app* wrapped once; suitable for the vendor entrypoint."""
    if getattr(app, "__ep_private_mode__", False):
        return app
    wrapped = PrivateModeMiddleware(app, enabled=enabled)
    setattr(wrapped, "__ep_private_mode__", True)
    return wrapped


__all__ = ["PrivateModeMiddleware", "install_private_mode", "is_blocked_path", "private_mode_enabled"]
