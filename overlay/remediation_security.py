"""Post-audit remediation layer (2026-12-01).

Applied from ``overlay.entry`` after the real FastAPI application has been
assembled, so every guard below runs against the production routing table and
the production middleware stack instead of a toy application.

Each installer is idempotent and degrades to a logged warning if the upstream
shape it targets is missing, never to a silently wide-open route.
"""

from __future__ import annotations

import hashlib
import hmac
import inspect
import ipaddress
import json
import logging
import os
import threading
import time
import urllib.parse
from typing import Any, Awaitable, Callable

logger = logging.getLogger("uvicorn")

_INSTALLED = False
_INSTALL_LOCK = threading.Lock()

_AUTH_PATH_EXACT = frozenset({
    "/api/login",
    "/api/register",
    "/api/requests/auth",
    "/api/community/login",
    "/api/auth/login",
    "/api/auth/register",
    "/api/auth/totp/verify",
})
_AUTH_PATH_HINTS = ("/login", "/register", "/auth", "/password", "/token")

_CSRF_EXEMPT_EXACT = frozenset({
    "/api/health",
    "/api/v1/webhook",
    "/api/status",
    "/api/webhook",
    "/api/bot/webhook",
    "/api/telegram",
})

_VIEW_REPORT_ADMIN_PATHS = frozenset({
    "/api/plugins/view_report/config",
    "/api/plugins/view_report/report_config/{report_type}",
    "/api/plugins/view_report/send/{report_type}",
    "/api/plugins/view_report/status",
    "/api/plugins/view_report/logs",
})
_VIEW_REPORT_LOGIN_PATHS = frozenset({
    "/api/plugins/view_report/preview/{report_type}",
    "/api/plugins/view_report/preview/{report_type}/poster",
})

_USER_BACKUP_GUARDED_PATHS = frozenset({
    "/api/plugins/user_backup/preview",
    "/api/plugins/user_backup/restore",
})

_WEBHOOK_PATH = "/api/v1/webhook"
_WEBHOOK_SIGNATURE_WINDOW = 300

_HEALTH_UPSTREAM_TTL = 60.0
_health_lock = threading.Lock()
_health_upstream: dict[str, Any] = {"at": 0.0, "ok": None}


def _inner_app(app: Any) -> Any:
    """Return the FastAPI instance even when entry wrapped it in ASGI middleware."""

    if hasattr(app, "routes") and hasattr(app, "add_middleware"):
        return app
    inner = getattr(app, "app", None)
    return inner if inner is not None else app


def install(app: Any) -> Any:
    global _INSTALLED
    with _INSTALL_LOCK:
        if _INSTALLED:
            return app
        real = _inner_app(app)
        for name, fn in (
            ("rate_limit_429", _install_rate_limit_429),
            ("csrf_scope", _install_csrf_scope),
            ("view_report_guard", _install_view_report_guard),
            ("user_backup_path_guard", _install_user_backup_path_guard),
            ("webhook_security", _install_webhook_security),
            ("https_enforcement", _install_https_enforcement),
            ("health_routes", _install_health_routes),
        ):
            try:
                fn(real)
                logger.info("[EP-REMEDIATION] installed %s", name)
            except Exception:
                logger.exception("[EP-REMEDIATION] install_failed %s", name)
        _INSTALLED = True
    return app


# --------------------------------------------------------------------------
# L-1: rate limiting must answer 429 + Retry-After, never an ASGI 500
# --------------------------------------------------------------------------

def _install_rate_limit_429(real: Any) -> None:
    from app.core import rate_limiter as rl
    from starlette.responses import JSONResponse

    middleware = rl.RateLimitMiddleware
    if getattr(middleware, "__ep_429_fixed__", False):
        return

    async def dispatch(self: Any, request: Any, call_next: Callable[..., Awaitable[Any]]) -> Any:
        if request.method == "OPTIONS":
            return await call_next(request)
        client_ip = rl.get_client_ip(request)
        path = request.url.path
        allowed, retry_after = rl.rate_limiter.is_allowed(client_ip, path)
        if not allowed:
            wait = max(int(retry_after or 1), 1)
            return JSONResponse(
                {
                    "status": "error",
                    "error": "rate_limited",
                    "message": f"请求过于频繁，请 {wait} 秒后再试",
                },
                status_code=429,
                headers={"Retry-After": str(wait)},
            )
        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(
            rl.RATE_LIMITS.get(path, {}).get("limit", 100)
        )
        return response

    dispatch.__ep_429_fixed__ = True  # type: ignore[attr-defined]
    middleware.dispatch = dispatch


# --------------------------------------------------------------------------
# P-4: CSRF exemption narrowed to exact webhook/health endpoints
# --------------------------------------------------------------------------

def _install_csrf_scope(real: Any) -> None:
    from app.core import csrf_middleware as csrf

    if getattr(csrf.CSRFMiddleware, "__ep_csrf_scoped__", False):
        return
    csrf.CSRF_EXEMPT_PATHS = frozenset()

    def _hostname(value: str) -> str:
        raw = (value or "").strip().lower()
        if "://" in raw:
            raw = urllib.parse.urlsplit(raw).hostname or ""
        elif raw.startswith("["):
            raw = raw[1 : raw.find("]")] if "]" in raw else raw[1:]
        elif raw.count(":") == 1:
            raw = raw.split(":", 1)[0]
        return raw

    async def dispatch(self: Any, request: Any, call_next: Callable[..., Awaitable[Any]]) -> Any:
        path = request.url.path.rstrip("/") or "/"
        if request.method in csrf.SAFE_METHODS or path in _CSRF_EXEMPT_EXACT:
            return await call_next(request)
        if not path.startswith("/api/"):
            return await call_next(request)
        origin = request.headers.get("origin") or request.headers.get("referer") or ""
        if origin:
            if _hostname(origin) and _hostname(origin) == _hostname(request.headers.get("host", "")):
                return await call_next(request)
            return csrf.JSONResponse(
                {"error": "CSRF验证失败: Origin不匹配"}, status_code=403
            )
        if request.cookies.get("session_id"):
            return csrf.JSONResponse(
                {"error": "CSRF验证失败: 缺少Origin头"}, status_code=403
            )
        return await call_next(request)

    dispatch.__ep_csrf_scoped__ = True  # type: ignore[attr-defined]
    csrf.CSRFMiddleware.dispatch = dispatch


# --------------------------------------------------------------------------
# M-1 / P-5: plugin self-registered routes require the real role guard
# --------------------------------------------------------------------------

def _append_dependency(route: Any, dependency: Callable[..., Any]) -> bool:
    from fastapi.dependencies.utils import get_dependant

    dependant = getattr(route, "dependant", None)
    if dependant is None:
        return False
    if getattr(dependant, "__ep_guarded__", False):
        return True
    extra = get_dependant(path=getattr(route, "path", ""), call=dependency)
    dependant.dependencies.append(extra)
    dependant.__ep_guarded__ = True
    return True


def _install_view_report_guard(real: Any) -> None:
    from fastapi.routing import APIRoute
    from app.core.deps import require_admin, require_login

    guarded = 0
    for route in getattr(real, "routes", ()) or ():
        if not isinstance(route, APIRoute):
            continue
        path = route.path.rstrip("/") or "/"
        if path in _VIEW_REPORT_ADMIN_PATHS:
            if _append_dependency(route, require_admin):
                guarded += 1
        elif path in _VIEW_REPORT_LOGIN_PATHS:
            if _append_dependency(route, require_login):
                guarded += 1
    if guarded == 0:
        raise RuntimeError("view_report routes not found on the assembled app")
    logger.info("[EP-REMEDIATION] view_report_routes_guarded count=%s", guarded)


# --------------------------------------------------------------------------
# L-3: backup preview/restore may not escape the backup directory
# --------------------------------------------------------------------------

def _backup_filename_is_safe(filename: str) -> bool:
    from app.plugins.user_backup import routes as backup_routes

    raw = str(filename or "")
    if not raw or raw in {".", ".."}:
        return False
    if raw != os.path.basename(raw) or "/" in raw or "\\" in raw:
        return False
    base = os.path.realpath(backup_routes.BACKUP_DIR)
    candidate = os.path.realpath(os.path.join(base, raw))
    try:
        if os.path.commonpath([base, candidate]) != base:
            return False
    except ValueError:
        return False
    return candidate != base and os.path.basename(candidate) == raw


def _install_user_backup_path_guard(real: Any) -> None:
    from fastapi.routing import APIRoute
    from starlette.responses import JSONResponse

    wrapped = 0
    for route in getattr(real, "routes", ()) or ():
        if not isinstance(route, APIRoute):
            continue
        if route.path.rstrip("/") not in _USER_BACKUP_GUARDED_PATHS:
            continue
        dependant = getattr(route, "dependant", None)
        original = getattr(dependant, "call", None)
        if original is None or getattr(original, "__ep_backup_guard__", False):
            continue

        async def guarded(*args: Any, __orig: Any = original, **kwargs: Any) -> Any:
            request = kwargs.get("request")
            if request is None:
                request = next((a for a in args if hasattr(a, "json")), None)
            payload: Any = None
            if request is not None:
                try:
                    payload = await request.json()
                except Exception:
                    payload = None
            if isinstance(payload, dict) and "filename" in payload:
                if not _backup_filename_is_safe(payload.get("filename")):
                    return JSONResponse(
                        {"status": "error", "message": "无效文件名"},
                        status_code=400,
                    )
            result = __orig(*args, **kwargs)
            if inspect.isawaitable(result):
                result = await result
            return result

        guarded.__ep_backup_guard__ = True  # type: ignore[attr-defined]
        dependant.call = guarded
        wrapped += 1
    if wrapped == 0:
        raise RuntimeError("user_backup preview/restore routes not found")
    logger.info("[EP-REMEDIATION] user_backup_routes_guarded count=%s", wrapped)


# --------------------------------------------------------------------------
# M-4: webhook authenticates by header or HMAC signature, query token redacted
# --------------------------------------------------------------------------

class WebhookAuthMiddleware:
    """Authenticate /api/v1/webhook and strip the token from the logged URL."""

    def __init__(self, app: Callable[..., Awaitable[None]]) -> None:
        self.app = app

    async def __call__(self, scope: dict, receive: Callable[..., Awaitable[Any]],
                       send: Callable[..., Awaitable[None]]) -> None:
        if (
            scope.get("type") != "http"
            or scope.get("path") != _WEBHOOK_PATH
            or scope.get("method") != "POST"
        ):
            await self.app(scope, receive, send)
            return

        headers = {
            key.decode("latin1").lower(): value.decode("latin1")
            for key, value in scope.get("headers") or ()
        }
        from app.core.config import cfg

        expected = str(cfg.get("webhook_token", "") or "")
        if not expected:
            await _send_json(send, 503, {"status": "error", "message": "Webhook 未配置"})
            return

        pairs = urllib.parse.parse_qsl(
            (scope.get("query_string") or b"").decode("latin1"), keep_blank_values=True
        )
        query_token = next((value for key, value in pairs if key == "token"), None)
        header_token = headers.get("x-webhook-token", "")
        signature = headers.get("x-webhook-signature", "")
        timestamp = headers.get("x-webhook-timestamp", "")

        authenticated = False
        mode = ""
        buffered: bytes | None = None
        if header_token and hmac.compare_digest(header_token, expected):
            authenticated, mode = True, "header"
        elif signature and timestamp:
            try:
                ts = int(timestamp)
            except (TypeError, ValueError):
                ts = 0
            if ts and abs(time.time() - ts) <= _WEBHOOK_SIGNATURE_WINDOW:
                buffered, replay = await _buffer_body(receive)
                body_digest = hashlib.sha256(buffered).hexdigest()
                message = f"{ts}.{body_digest}".encode()
                expected_sig = hmac.new(
                    expected.encode(), message, hashlib.sha256
                ).hexdigest()
                presented = signature.split("=", 1)[-1].strip().lower()
                if hmac.compare_digest(presented, expected_sig):
                    authenticated, mode = True, "signature"
                    receive = replay
        elif query_token is not None:
            # The Emby Webhooks plugin only supports a URL token.  Keep that
            # legacy shape for the same-host Emby process only; the public
            # FRP edge (127.0.0.2/127.0.0.3) must use Header or HMAC.
            allow_query = str(
                os.getenv("EP_WEBHOOK_ALLOW_QUERY_TOKEN", "loopback")
            ).strip().lower()
            if (
                allow_query not in {"0", "false", "no", "off", "disabled"}
                and _query_token_loopback_allowed(scope)
                and hmac.compare_digest(query_token, expected)
            ):
                authenticated, mode = True, "query"
                _client = (scope.get("client") or ("", 0))[0]
                _server = (scope.get("server") or ("", 0))[0]
                logger.warning(
                    "[EP-WEBHOOK] query_token_accepted path=%s scope=loopback client=%s server=%s",
                    scope.get("path"), _client, _server,
                )

        if not authenticated:
            if query_token is not None:
                _client = (scope.get("client") or ("", 0))[0]
                logger.warning(
                    "[EP-WEBHOOK] query_token_rejected path=%s client=%s",
                    scope.get("path"), _client,
                )
            await _send_json(send, 403, {"status": "error", "message": "Invalid Token"})
            return

        new_headers = [
            (key, value)
            for key, value in (scope.get("headers") or ())
            if key.decode("latin1").lower() != "x-webhook-token"
        ]
        new_headers.append((b"x-webhook-token", expected.encode()))
        new_headers.append((b"x-ep-webhook-auth-mode", mode.encode()))
        scope["headers"] = new_headers
        if query_token is not None:
            kept = [(key, value) for key, value in pairs if key != "token"]
            scope["query_string"] = urllib.parse.urlencode(kept).encode()

        if buffered is not None:
            # Body was already consumed for signature verification; replay it.
            sent = False

            async def replay(body: bytes = buffered) -> Any:
                nonlocal sent
                if not sent:
                    sent = True
                    return {"type": "http.request", "body": body, "more_body": False}
                return {"type": "http.disconnect"}

            receive = replay

        await self.app(scope, receive, send)


async def _buffer_body(receive: Callable[..., Awaitable[Any]]) -> tuple[bytes, Callable[..., Awaitable[Any]]]:
    chunks: list[bytes] = []
    while True:
        message = await receive()
        if message.get("type") != "http.request":
            break
        chunks.append(message.get("body", b""))
        if not message.get("more_body", False):
            break
    body = b"".join(chunks)
    sent = False

    async def replay() -> Any:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    return body, replay


def _query_token_loopback_allowed(scope: dict) -> bool:
    """Query-token compatibility is reachable only from same-host loopback."""

    server = scope.get("server") or ()
    client = scope.get("client") or ()
    server_ip = str(server[0]) if server else ""
    client_ip = str(client[0]) if client else ""
    loopbacks = {"127.0.0.1", "::1"}
    return server_ip in loopbacks and client_ip in loopbacks


async def _send_json(send: Callable[..., Awaitable[None]], status: int, payload: dict) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode()
    await send(
        {
            "type": "http.response.start",
            "status": status,
            "headers": [
                (b"content-type", b"application/json; charset=utf-8"),
                (b"content-length", str(len(body)).encode()),
                (b"cache-control", b"no-store"),
            ],
        }
    )
    await send({"type": "http.response.body", "body": body})


def _install_webhook_security(real: Any) -> None:
    real.add_middleware(WebhookAuthMiddleware)


# --------------------------------------------------------------------------
# H-1 / S-2: no credentials or HTML login over public plaintext; HSTS on TLS
# --------------------------------------------------------------------------

def _public_endpoint() -> tuple[str, frozenset[str]]:
    """The configured public base URL and the hosts that terminate TLS there.

    Read from the deployment config instead of hard-coding a domain, so a
    LAN-only alias (for example a *.example.com vhost served by the local
    reverse proxy) is never mistaken for the public entry point.
    """
    try:
        from app.core.config import cfg
        raw = str(cfg.get("pulse_url", "") or "").strip().rstrip("/")
    except Exception:
        raw = ""
    if not raw:
        return "", frozenset()
    parsed = urllib.parse.urlsplit(raw)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        return "", frozenset()
    return raw, frozenset({parsed.hostname.lower()})
# frpc forwards the user pane to 127.0.0.2 on the host loopback.  The socket's
# local (destination) address is visible to the ASGI server and a remote client
# cannot choose it, unlike the source address or Host / X-Forwarded-* headers.
_FRP_EDGE_IPS = {"127.0.0.2"}


def _edge_address(scope: dict) -> str:
    server = scope.get("server") or ()
    return str(server[0]) if server else ""


def _is_frp_edge(address: str) -> bool:
    return (address or "").strip() in _FRP_EDGE_IPS


def _socket_is_lan(address: str) -> bool:
    """True when the accepted socket sits on a loopback or private address."""
    try:
        value = ipaddress.ip_address((address or "").strip())
    except ValueError:
        return False
    return value.is_loopback or value.is_private


def _host_is_internal(host: str) -> bool:
    raw = (host or "").strip().lower()
    if raw.startswith("["):
        raw = raw[1 : raw.find("]")] if "]" in raw else raw[1:]
    elif raw.count(":") == 1:
        raw = raw.split(":", 1)[0]
    if raw in {"", "localhost", "127.0.0.1", "::1", "0.0.0.0"}:
        return True
    if raw.endswith(".local"):
        return True
    try:
        address = ipaddress.ip_address(raw)
    except ValueError:
        return False
    return address.is_loopback or address.is_private


def _is_auth_path(path: str) -> bool:
    if path in _AUTH_PATH_EXACT:
        return True
    return any(hint in path for hint in _AUTH_PATH_HINTS)


class HttpsEnforcementMiddleware:
    """Block public plaintext credentials and redirect public HTML to HTTPS."""

    def __init__(self, app: Callable[..., Awaitable[None]]) -> None:
        self.app = app

    async def __call__(self, scope: dict, receive: Callable[..., Awaitable[Any]],
                       send: Callable[..., Awaitable[None]]) -> None:
        if scope.get("type") != "http":
            await self.app(scope, receive, send)
            return

        headers = {
            key.decode("latin1").lower(): value.decode("latin1")
            for key, value in scope.get("headers") or ()
        }
        host = headers.get("host", "")
        path = scope.get("path", "/")
        method = scope.get("method", "GET")
        forwarded_proto = headers.get("x-forwarded-proto", "").split(",")[0].strip().lower()
        host_only = host.split(":")[0].strip().lower()
        edge = _is_frp_edge(_edge_address(scope))
        public_base, tls_hosts = _public_endpoint()
        # Traffic accepted on a loopback/private socket reached the app over
        # the LAN, either directly or through the local TLS reverse proxy.
        # The FRP edge is the only public ingress and is excluded above, so no
        # hostname has to be hard-coded for LAN access.
        local = not edge and _socket_is_lan(_edge_address(scope))
        # For the public entry point, trust X-Forwarded-Proto only for the
        # configured public host so a plaintext client cannot spoof it.
        secure = (
            local
            or scope.get("scheme") == "https"
            or (host_only in tls_hosts and forwarded_proto == "https")
        )

        # Credential-bearing requests are decided by the peer marker plus the
        # Host, not by scheme: uvicorn rewrites ``scheme`` and the client
        # address from forwarded headers, which a direct plaintext client can
        # set.  Traffic arriving from the FRP edge may only authenticate on
        # the TLS vhost; loopback/LAN callers (tunnel, local admin) keep the
        # internal-host rule.
        host_allows_secure = local or host_only in tls_hosts or (
            not edge and _host_is_internal(host)
        )

        if not host_allows_secure:
            if method in {"POST", "PUT", "PATCH", "DELETE"} and _is_auth_path(path):
                await _send_json(
                    send,
                    403,
                    {
                        "status": "error",
                        "error": "https_required",
                        "message": "请通过 HTTPS 访问后登录",
                    },
                )
                return
            accepts_html = "text/html" in headers.get("accept", "").lower()
            if (
                not secure
                and method in {"GET", "HEAD"}
                and (accepts_html or not path.startswith("/api/"))
            ):
                query = (scope.get("query_string") or b"").decode("latin1")
                if not public_base:
                    await _send_json(
                        send,
                        403,
                        {
                            "status": "error",
                            "error": "https_required",
                            "message": "请通过 HTTPS 访问后登录",
                        },
                    )
                    return
                target = public_base + path + (f"?{query}" if query else "")
                await send(
                    {
                        "type": "http.response.start",
                        "status": 308,
                        "headers": [
                            (b"location", target.encode("latin1", "ignore")),
                            (b"cache-control", b"no-store"),
                        ],
                    }
                )
                await send({"type": "http.response.body", "body": b""})
                return

        if not secure:
            await self.app(scope, receive, send)
            return

        async def send_with_hsts(message: dict) -> None:
            if message.get("type") == "http.response.start":
                items = list(message.get("headers") or [])
                if not any(key.lower() == b"strict-transport-security" for key, _ in items):
                    items.append(
                        (b"strict-transport-security", b"max-age=31536000")
                    )
                message["headers"] = items
            await send(message)

        await self.app(scope, receive, send_with_hsts)


def _install_https_enforcement(real: Any) -> None:
    real.add_middleware(HttpsEnforcementMiddleware)


# --------------------------------------------------------------------------
# E-4 / S-5: explicit health and readiness endpoints
# --------------------------------------------------------------------------

def _install_health_routes(real: Any) -> None:
    from fastapi.responses import JSONResponse

    if any(getattr(route, "path", None) == "/health" for route in real.routes):
        return

    def _db_ok() -> tuple[bool, str]:
        import sqlite3
        from app.core.database import SYSTEM_DB_PATH

        try:
            connection = sqlite3.connect(f"file:{SYSTEM_DB_PATH}?mode=ro", uri=True, timeout=3)
            try:
                connection.execute("SELECT 1").fetchone()
            finally:
                connection.close()
            return True, "ok"
        except Exception:
            return False, "unavailable"

    def _upstream_ok() -> str:
        now = time.time()
        with _health_lock:
            if now - float(_health_upstream.get("at") or 0) < _HEALTH_UPSTREAM_TTL:
                cached = _health_upstream.get("ok")
                return "ok" if cached else "unreachable"
        status = "unreachable"
        try:
            import requests
            from app.core.config import cfg

            host = str(cfg.get("emby_host", "") or "").rstrip("/")
            if host:
                response = requests.get(host + "/System/Info/Public", timeout=2)
                if response.status_code < 500:
                    status = "ok"
        except Exception:
            status = "unreachable"
        with _health_lock:
            _health_upstream["at"] = now
            _health_upstream["ok"] = status == "ok"
        return status

    @real.get("/health", include_in_schema=False)
    async def health() -> Any:
        db_ok, db_state = _db_ok()
        payload = {"status": "ok" if db_ok else "degraded", "checks": {"db": db_state}}
        return JSONResponse(payload, status_code=200 if db_ok else 503)

    @real.get("/ready", include_in_schema=False)
    async def ready() -> Any:
        db_ok, db_state = _db_ok()
        upstream = _upstream_ok()
        ok = db_ok and upstream == "ok"
        payload = {
            "status": "ready" if ok else "not_ready",
            "checks": {"db": db_state, "emby": upstream},
        }
        return JSONResponse(payload, status_code=200 if ok else 503, headers={"Cache-Control": "no-store"})


__all__ = ["install"]
