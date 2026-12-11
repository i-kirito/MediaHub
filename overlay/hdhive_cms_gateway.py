"""Authenticated client for the CMS-owned HDHive credential gateway.

MediaHub never reads or writes HDHive OAuth credentials in this mode.  It
authenticates to CMS with the existing administrator account and sends only
high-level API operations to ``/api/hdhive/proxy``.  CMS reads and rotates the
OAuth token file internally.
"""

from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import requests
from requests.adapters import HTTPAdapter


PROXY_PATH = "/api/hdhive/proxy"
MANAGED_ACCESS_SENTINEL = "__CMS_HDHIVE_MANAGED_ACCESS__"
MANAGED_REFRESH_SENTINEL = "__CMS_HDHIVE_MANAGED_REFRESH__"
_REAUTH_CODE = "OPENAPI_REAUTH_REQUIRED"
_SENSITIVE_KEYS = frozenset(
    {
        "access_token",
        "refresh_token",
        "id_token",
        "token",
        "token_type",
        "expires_in",
        "refresh_expires_in",
        "authorization",
        "cookie",
        "cookies",
        "set-cookie",
    }
)
_RESOURCE_SEARCH_RE = re.compile(r"^/resources/(movie|tv)/(\d{1,20})/?$")
_PASSTHROUGH_GET_PATHS = frozenset(
    {
        "/me",
        "/ping",
        "/quota",
        "/account",
        "/usage",
        "/usage/today",
        "/vip/weekly-free-quota",
        "/plugins",
    }
)
_LEGACY_HOSTS = frozenset({"hdhive-api.802313.xyz"})

_INSTALL_LOCK = threading.RLock()
_CLIENT: Any | None = None
_READ_ONLY_TIMEOUT_SECONDS = 45
_READ_ONLY_RETRY_DELAY_SECONDS = 0.35


class HDHiveCMSGatewayError(RuntimeError):
    """A non-sensitive CMS gateway failure."""

    def __init__(self, message: str, *, status: int = 502, code: str = "") -> None:
        super().__init__(message)
        self.status = int(status)
        self.code = str(code or "")


def sanitize_payload(value: Any) -> Any:
    """Recursively strip credential and session fields."""

    if isinstance(value, dict):
        return {
            str(key): sanitize_payload(item)
            for key, item in value.items()
            if str(key).lower() not in _SENSITIVE_KEYS
        }
    if isinstance(value, (list, tuple)):
        return [sanitize_payload(item) for item in value]
    return value


def owner_enabled() -> bool:
    """Return whether this process is configured for CMS token ownership."""

    explicit = str(os.getenv("EP_HDHIVE_CMS_OWNER") or "").strip().lower()
    if explicit in {"1", "true", "yes", "on"}:
        return True
    if explicit in {"0", "false", "no", "off"}:
        return False

    mode = str(os.getenv("REFINER_HDHIVE_MODE") or "").strip().lower()
    if not mode:
        for path in (
            Path("/workspace/config/refiner.env"),
            Path("/workspace/config/.env"),
            Path("/run/refiner.env"),
        ):
            try:
                if not path.is_file():
                    continue
                for raw in path.read_text(
                    encoding="utf-8",
                    errors="replace",
                ).splitlines():
                    line = raw.strip()
                    if not line or line.startswith("#") or "=" not in line:
                        continue
                    key, value = line.split("=", 1)
                    if key.strip() == "REFINER_HDHIVE_MODE":
                        mode = value.strip().strip("'\"").lower()
                        break
            except OSError:
                continue
            if mode:
                break
    if not mode:
        try:
            from .refiner_engine.config import settings

            mode = str(getattr(settings, "hdhive_mode", "") or "").strip().lower()
        except Exception:
            mode = ""
    return mode in {"cms", "authx", "cms-authx", "cms_proxy"}


def _client() -> Any:
    global _CLIENT
    with _INSTALL_LOCK:
        if _CLIENT is None:
            from .cms_client import CMSClient
            from .config import Settings

            _CLIENT = CMSClient(Settings.from_env())
            session = getattr(_CLIENT, "_session", None)
            if isinstance(session, requests.Session):
                adapter = HTTPAdapter(
                    pool_connections=32,
                    pool_maxsize=32,
                    max_retries=0,
                )
                session.mount("http://", adapter)
                session.mount("https://", adapter)
        return _CLIENT


def _ensure_cms_login(client: Any) -> None:
    if not getattr(client, "_token", None):
        client._login()


def _cms_http_request(
    method: str,
    path: str,
    *,
    json_body: dict[str, Any] | None = None,
    timeout_seconds: int | None = None,
) -> tuple[int, dict[str, Any], str]:
    """Call an authenticated CMS JSON endpoint and return its HTTP status."""

    client = _client()
    for attempt in range(2):
        _ensure_cms_login(client)
        try:
            response = client._session.request(
                method,
                client._url(path),
                json=json_body,
                headers={"Authorization": f"Bearer {client._token}"},
                timeout=timeout_seconds or client.settings.request_timeout_seconds,
            )
        except requests.RequestException as exc:
            timeout = isinstance(exc, requests.Timeout)
            raise HDHiveCMSGatewayError(
                "CMS 影巢代理响应超时" if timeout else "CMS 影巢代理暂时不可用",
                status=502,
                code="HDHIVE_CMS_TIMEOUT" if timeout else "HDHIVE_CMS_UNAVAILABLE",
            ) from exc
        if response.status_code == 401 and attempt == 0:
            client._token = None
            continue
        try:
            payload = response.json()
        except (ValueError, requests.exceptions.JSONDecodeError) as exc:
            raise HDHiveCMSGatewayError(
                "CMS 影巢代理返回了无效响应",
                status=502,
                code="HDHIVE_CMS_INVALID_RESPONSE",
            ) from exc
        if not isinstance(payload, dict):
            raise HDHiveCMSGatewayError(
                "CMS 影巢代理返回了无效响应",
                status=502,
                code="HDHIVE_CMS_INVALID_RESPONSE",
            )
        return response.status_code, sanitize_payload(payload), response.url
    raise HDHiveCMSGatewayError(
        "CMS 管理员会话已失效",
        status=502,
        code="HDHIVE_CMS_AUTH_FAILED",
    )


def proxy_call(operation: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
    """Call one whitelisted CMS-owned HDHive operation."""

    operation = str(operation or "").strip()
    clean_payload = sanitize_payload(payload or {})
    read_only = operation in {"me", "quota", "resources"}
    if operation == "request" and isinstance(clean_payload, dict):
        read_only = str(clean_payload.get("method") or "GET").strip().upper() == "GET"
    request_body = {"operation": operation, "payload": clean_payload}
    attempts = 2 if read_only else 1
    timeout_seconds = _READ_ONLY_TIMEOUT_SECONDS if read_only else None
    for attempt in range(attempts):
        try:
            status, data, _ = _cms_http_request(
                "POST",
                PROXY_PATH,
                json_body=request_body,
                timeout_seconds=timeout_seconds,
            )
            break
        except HDHiveCMSGatewayError as exc:
            transient = exc.code in {
                "HDHIVE_CMS_UNAVAILABLE",
                "HDHIVE_CMS_TIMEOUT",
            }
            if not read_only or not transient or attempt + 1 >= attempts:
                raise
            time.sleep(_READ_ONLY_RETRY_DELAY_SECONDS)
    if status != 200 or data.get("success") is False:
        code = str(data.get("code") or "HDHIVE_CMS_GATEWAY_ERROR")
        message = str(
            data.get("message")
            or (
                "CMS 影巢授权已失效，请重新授权"
                if code == _REAUTH_CODE
                else "CMS 影巢请求失败"
            )
        )
        raise HDHiveCMSGatewayError(
            message,
            status=status,
            code=code,
        )
    return data


def is_configured() -> bool:
    """Avoid filesystem token checks; CMS credentials are the only requirement."""

    try:
        settings = _client().settings
        return bool(
            str(getattr(settings, "cms_base_url", "") or "").strip()
            and str(getattr(settings, "cms_username", "") or "").strip()
            and getattr(settings, "cms_password", None)
        )
    except Exception:
        return False


def _legacy_api_path(url: Any) -> str:
    try:
        parsed = urlsplit(str(url or ""))
    except Exception:
        return ""
    path = parsed.path or ""
    if parsed.hostname in _LEGACY_HOSTS:
        if path == "/hdhive/api" or path.startswith("/hdhive/api/"):
            relative = path[len("/hdhive/api") :]
        elif path == "/hdhive/oauth" or path.startswith("/hdhive/oauth/"):
            relative = path[len("/hdhive") :]
        elif path.startswith("/api/hdhive/"):
            relative = path[len("/api/hdhive") :]
        else:
            return ""
        return relative or "/"
    if path.startswith("/api/hdhive/"):
        return path[len("/api/hdhive") :]
    return path if path.startswith("/") else ""


def _json_response(
    status: int,
    payload: dict[str, Any],
    *,
    url: str = "",
    sanitize: bool = True,
) -> requests.Response:
    response = requests.Response()
    response.status_code = int(status)
    response._content = json.dumps(
        sanitize_payload(payload) if sanitize else payload,
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    response.encoding = "utf-8"
    response.headers["Content-Type"] = "application/json; charset=utf-8"
    response.url = url
    return response


def _managed_oauth_token_response(payload: dict[str, Any]) -> requests.Response:
    """Keep the vendor callback contract without returning real credentials."""

    data = payload.get("data")
    if not isinstance(data, dict):
        data = {}
    synthetic = {
        key: value
        for key, value in data.items()
        if key not in {"access_token", "refresh_token"}
    }
    synthetic.update(
        {
            "access_token": MANAGED_ACCESS_SENTINEL,
            "refresh_token": MANAGED_REFRESH_SENTINEL,
        }
    )
    return _json_response(
        200,
        {
            "success": True,
            "status": "success",
            "data": synthetic,
        },
        sanitize=False,
    )


def _sync_vendor_oauth_contract(payload: dict[str, Any]) -> None:
    """Use the CMS-issued client id and callback while keeping CMS ownership."""

    data = payload.get("data")
    if not isinstance(data, dict):
        return
    client_id = str(data.get("client_id") or "").strip()
    redirect_uri = str(data.get("redirect_uri") or "").strip()
    if client_id and not re.fullmatch(r"app_[A-Za-z0-9_-]{1,256}", client_id):
        return
    parsed = urlsplit(redirect_uri)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
    ):
        return
    module = sys.modules.get("app.plugins.hdhive.routes")
    if module is None:
        return
    if client_id:
        setattr(module, "DEFAULT_CLIENT_ID", client_id)
    setattr(module, "RELAY_URL", redirect_uri)


def route_request(
    method: str,
    path_or_url: str,
    body: dict[str, Any] | None = None,
    *,
    headers: dict[str, Any] | None = None,
) -> requests.Response:
    """Serve a vendor transport path using CMS ownership only."""

    del headers  # Authorization is never forwarded from MediaHub.
    method_u = str(method or "GET").strip().upper()
    clean = _legacy_api_path(path_or_url).rstrip("/") or "/"
    request_body = sanitize_payload(body or {})
    if not isinstance(request_body, dict):
        request_body = {}

    try:
        if method_u == "POST" and clean in {"/oauth/init", "/init"}:
            callback_url = str(
                request_body.get("callback_url")
                or request_body.get("redirect_uri")
                or ""
            ).strip()
            payload = proxy_call(
                "oauth_init",
                {"redirect_uri": callback_url},
            )
            _sync_vendor_oauth_contract(payload)
            return _json_response(200, payload, url=clean)

        if method_u == "POST" and clean in {"/oauth/token", "/token"}:
            payload = proxy_call(
                "oauth_token",
                {
                    "code": request_body.get("code"),
                    "redirect_uri": request_body.get("redirect_uri"),
                },
            )
            return _managed_oauth_token_response(payload)

        if method_u == "POST" and clean in {"/oauth/refresh", "/refresh"}:
            return _json_response(
                401,
                {
                    "success": False,
                    "code": _REAUTH_CODE,
                    "message": "影巢授权由 CMS 统一维护，请在 CMS 重新授权",
                },
            )

        if method_u == "GET" and clean == "/resources":
            payload = proxy_call(
                "resources",
                {
                    "resource_type": request_body.get("resource_type"),
                    "tmdb_id": request_body.get("tmdb_id"),
                },
            )
            return _json_response(200, payload)

        match = _RESOURCE_SEARCH_RE.fullmatch(clean)
        if method_u == "GET" and match:
            payload = proxy_call(
                "resources",
                {
                    "resource_type": match.group(1),
                    "tmdb_id": match.group(2),
                },
            )
            return _json_response(200, payload)

        if method_u == "POST" and clean in {"/resources/unlock", "/unlock"}:
            payload = proxy_call(
                "unlock",
                {
                    "slug": request_body.get("slug"),
                    "slugs": request_body.get("slugs"),
                },
            )
            return _json_response(200, payload)

        if method_u == "POST" and clean == "/checkin":
            payload = proxy_call(
                "checkin",
                {
                    "is_gambler": bool(
                        request_body.get("gambler")
                        or request_body.get("is_gambler")
                    )
                },
            )
            return _json_response(200, payload)

        if method_u == "POST" and clean == "/check/resource":
            return _json_response(
                200,
                {"success": True, "data": {"website": "115"}},
            )

        if method_u == "GET" and clean in _PASSTHROUGH_GET_PATHS:
            payload = proxy_call(
                "request",
                {"method": "GET", "path": clean, "body": {}},
            )
            return _json_response(200, payload)

        if (
            method_u == "GET"
            and (
                clean.startswith("/shares/")
                or clean.startswith("/resources/file-list/")
            )
        ):
            payload = proxy_call(
                "request",
                {"method": "GET", "path": clean, "body": {}},
            )
            return _json_response(200, payload)
    except HDHiveCMSGatewayError as exc:
        return _json_response(
            exc.status,
            {
                "success": False,
                "code": exc.code or "HDHIVE_CMS_GATEWAY_ERROR",
                "message": str(exc),
            },
            url=clean,
        )

    return _json_response(
        400,
        {
            "success": False,
            "code": "HDHIVE_PATH_NOT_ALLOWED",
            "message": "该影巢操作不在 CMS 统一代理白名单内",
        },
        url=clean,
    )


def request_dict(
    method: str,
    path_or_url: str,
    body: dict[str, Any] | None = None,
    *,
    account_id: Any = None,
) -> dict[str, Any]:
    """Vendor-compatible dict request; ``account_id`` is metadata only."""

    del account_id
    response = route_request(method, path_or_url, body)
    try:
        data = response.json()
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {"data": data}
    if response.status_code != 200 or data.get("success") is False:
        code = str(data.get("code") or "")
        message = str(data.get("message") or "").strip()
        if code == _REAUTH_CODE:
            message = message or "影巢授权已失效，请在 CMS 重新授权"
        raise HDHiveCMSGatewayError(
            message or f"影巢请求失败: HTTP {response.status_code}",
            status=response.status_code,
            code=code,
        )
    return data


def verify_account() -> dict[str, Any]:
    """Verify CMS-owned HDHive access without returning credentials."""

    return proxy_call("me")


def reset_for_tests() -> None:
    global _CLIENT
    with _INSTALL_LOCK:
        _CLIENT = None


__all__ = [
    "HDHiveCMSGatewayError",
    "MANAGED_ACCESS_SENTINEL",
    "MANAGED_REFRESH_SENTINEL",
    "is_configured",
    "owner_enabled",
    "proxy_call",
    "request_dict",
    "route_request",
    "sanitize_payload",
    "verify_account",
]
