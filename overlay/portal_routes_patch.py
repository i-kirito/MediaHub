"""Fix admin-port community portal redirects and missing /dashboard route.

Vendor behavior on management port (10307):
- GET /request redirects to /dashboard
- but /dashboard is not registered => 404

This patch:
1) registers GET /dashboard -> /
2) on non-community ports, redirects /request and /request_login to the real
   user portal base (config user_portal_url or public FRP :19298 / LAN :10308)
3) on the community port, keeps serving the original request pages
"""

from __future__ import annotations

import json
import logging
import os
from typing import Any, Callable

from fastapi import Request
from fastapi.responses import RedirectResponse
from fastapi.routing import APIRoute

logger = logging.getLogger(__name__)

_original_request_page: Callable[..., Any] | None = None
_original_request_login_page: Callable[..., Any] | None = None


def _load_cfg() -> dict[str, Any]:
    path = "/workspace/config/config.json"
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _community_port() -> int:
    try:
        return int(os.getenv("REQUEST_PORT", "10308"))
    except ValueError:
        return 10308


def _is_private_host(host: str) -> bool:
    h = (host or "").split(":")[0].strip().lower()
    if not h:
        return False
    if h in {"localhost", "127.0.0.1", "::1"}:
        return True
    if h.startswith("10.") or h.startswith("192.168."):
        return True
    # 172.16.0.0 - 172.31.255.255
    if h.startswith("172."):
        try:
            second = int(h.split(".")[1])
            if 16 <= second <= 31:
                return True
        except Exception:
            return False
    return False


def resolve_user_portal_base(request: Request | None = None) -> str:
    cfg = _load_cfg()
    explicit = str(
        cfg.get("user_bot_portal_url") or cfg.get("user_portal_url") or cfg.get("pulse_url") or ""
    ).strip()
    if explicit:
        return explicit.rstrip("/")

    host_header = ""
    scheme = "http"
    if request is not None:
        host_header = (request.headers.get("host") or "").strip()
        scheme = request.url.scheme or "http"
        xfproto = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip()
        if xfproto:
            scheme = xfproto
    hostname = host_header.split(":")[0] if host_header else ""
    community_port = _community_port()
    if hostname and _is_private_host(hostname):
        return f"{scheme}://{hostname}:{community_port}"
    # Public FRP mapping used by this deployment: 10308 -> 19298
    env_base = str(os.environ.get("EP_PUBLIC_BASE_URL") or "").strip().rstrip("/")
    if env_base:
        return env_base
    return f"{scheme}://{host_header}" if host_header else ""


def _request_port(request: Request) -> int | None:
    server = request.scope.get("server") or (None, None)
    try:
        return int(server[1]) if server and server[1] is not None else None
    except Exception:
        return None


def _on_community_port(request: Request) -> bool:
    req_port = _request_port(request)
    return req_port is not None and req_port == _community_port()


async def dashboard_alias(request: Request) -> RedirectResponse:
    del request
    return RedirectResponse(url="/", status_code=307)


async def _call_original(original: Callable[..., Any] | None, request: Request) -> Any:
    if original is None:
        # Last resort: send people to public community root.
        base = resolve_user_portal_base(request)
        return RedirectResponse(url=f"{base}/request", status_code=307)
    result = original(request)
    if hasattr(result, "__await__"):
        return await result
    return result


async def request_entry(request: Request) -> Any:
    if _on_community_port(request):
        return await _call_original(_original_request_page, request)
    base = resolve_user_portal_base(request)
    path = request.url.path or "/request"
    query = request.url.query
    url = f"{base}{path}"
    if query:
        url = f"{url}?{query}"
    return RedirectResponse(url=url, status_code=307)


async def request_login_entry(request: Request) -> Any:
    if _on_community_port(request):
        return await _call_original(_original_request_login_page, request)
    base = resolve_user_portal_base(request)
    path = request.url.path or "/request_login"
    query = request.url.query
    url = f"{base}{path}"
    if query:
        url = f"{url}?{query}"
    return RedirectResponse(url=url, status_code=307)


def _capture_originals(app: Any) -> None:
    global _original_request_page, _original_request_login_page
    for route in list(getattr(app.router, "routes", []) or []):
        if not isinstance(route, APIRoute):
            continue
        if route.path == "/request" and _original_request_page is None:
            _original_request_page = route.endpoint
        elif route.path == "/request_login" and _original_request_login_page is None:
            _original_request_login_page = route.endpoint


def _remove_get_routes(app: Any, path: str) -> int:
    routes = list(getattr(app.router, "routes", []) or [])
    kept = []
    removed = 0
    for route in routes:
        if isinstance(route, APIRoute) and route.path == path:
            methods = set(route.methods or set())
            if not methods or "GET" in methods:
                removed += 1
                continue
        kept.append(route)
    app.router.routes = kept
    return removed


def install_portal_routes_patch(app: Any | None = None) -> bool:
    try:
        if app is None:
            from app.main import app as main_app

            app = main_app

        _capture_originals(app)

        _remove_get_routes(app, "/dashboard")
        app.add_api_route(
            "/dashboard", dashboard_alias, methods=["GET"], include_in_schema=False
        )

        _remove_get_routes(app, "/request")
        app.add_api_route(
            "/request", request_entry, methods=["GET"], include_in_schema=False
        )
        _remove_get_routes(app, "/request_login")
        app.add_api_route(
            "/request_login",
            request_login_entry,
            methods=["GET"],
            include_in_schema=False,
        )

        msg = (
            "[EP115-PORTAL] installed dashboard_alias="
            f"{_original_request_page is not None} "
            f"request_login_original={_original_request_login_page is not None}"
        )
        logger.info(msg)
        print(msg, flush=True)
        try:
            app.state.ep115_portal_routes_patch = "installed"
        except Exception:
            pass
        return True
    except Exception as exc:
        logger.error("[EP115-PORTAL] install_failed: %s", exc)
        print(f"[EP115-PORTAL] install_failed: {exc}", flush=True)
        try:
            if app is not None:
                app.state.ep115_portal_routes_patch = "failed"
        except Exception:
            pass
        return False
