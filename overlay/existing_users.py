from __future__ import annotations

import inspect
import logging
import secrets
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Annotated
from urllib.parse import quote, urlparse

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, StringConstraints, field_validator

from .clients import clients_for_apps
from .sessions import RateLimitExceeded

logger = logging.getLogger(__name__)

PROFILE_CSRF_KEY = "ep115_profile_csrf"
ADMIN_CSRF_KEY = "ep115_admin_csrf"


class ExistingUserAPIRoute(APIRoute):
    """Do not echo request data in validation errors for binding endpoints."""

    def get_route_handler(self):
        original = super().get_route_handler()

        async def handler(request: Request):
            try:
                return await original(request)
            except RequestValidationError:
                return JSONResponse(
                    status_code=422,
                    content={"detail": "请求格式无效"},
                    headers={"Cache-Control": "no-store"},
                )

        return handler


class EmptySessionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


TargetUserId = Annotated[
    str,
    StringConstraints(strip_whitespace=True, min_length=1, max_length=128),
]


class AdminSessionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    target_user_id: TargetUserId

    @field_validator("target_user_id", mode="before")
    @classmethod
    def reject_non_strings(cls, value: Any) -> Any:
        if not isinstance(value, str):
            raise ValueError("invalid target user id")
        return value


def _no_store(payload: Mapping[str, Any], status_code: int = 200) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content=dict(payload),
        headers={"Cache-Control": "no-store"},
    )


def _same_origin(settings: Any) -> Callable[[Request], None]:
    """Require a browser Origin matching the request Host and trusted origins."""

    trusted = {
        str(origin).rstrip("/")
        for origin in getattr(settings, "trusted_origins", ())
        if isinstance(origin, str) and origin.strip()
    }
    trusted_hosts = {urlparse(origin).netloc.lower() for origin in trusted}

    def enforce(request: Request) -> None:
        host = request.headers.get("host", "").lower()
        origin = request.headers.get("origin", "").rstrip("/")
        if not host or any(char in host for char in "\r\n/\\"):
            raise HTTPException(status_code=403, detail="invalid host")
        if trusted_hosts and host not in trusted_hosts:
            raise HTTPException(status_code=403, detail="untrusted host")
        if not origin:
            raise HTTPException(status_code=403, detail="origin required")
        if origin in trusted:
            return
        parsed = urlparse(origin)
        if parsed.scheme not in {"http", "https"} or parsed.netloc.lower() != host:
            raise HTTPException(status_code=403, detail="cross-origin request denied")

    return enforce


def _client_ip(request: Request) -> str:
    if request.client is None or not request.client.host:
        raise HTTPException(status_code=400, detail="client identity unavailable")
    return request.client.host


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _mapping(value: Any) -> Mapping[str, Any] | None:
    if isinstance(value, Mapping):
        return value
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        result = model_dump()
        return result if isinstance(result, Mapping) else None
    return None


def _response_payload(response: Any) -> Mapping[str, Any] | None:
    direct = _mapping(response)
    if direct is not None:
        return direct
    if getattr(response, "status_code", 500) != 200:
        return None
    json_method = getattr(response, "json", None)
    if not callable(json_method):
        return None
    try:
        return _mapping(json_method())
    except Exception:
        return None


async def _profile_identity(check_profile_auth: Callable[..., Any], request: Request) -> tuple[str, str]:
    try:
        auth = await _maybe_await(check_profile_auth(request))
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=401, detail="未登录") from None
    payload = _mapping(auth)
    user = _mapping(payload.get("user")) if payload else None
    if not payload or payload.get("status") != "success" or not user:
        raise HTTPException(status_code=401, detail="未登录")
    return _identity_fields(user)


def _identity_fields(user: Mapping[str, Any]) -> tuple[str, str]:
    user_id = user.get("Id", user.get("id"))
    name = user.get("Name", user.get("name"))
    if user_id is None or not str(user_id).strip() or name is None or not str(name).strip():
        raise HTTPException(status_code=404, detail="用户不存在或不可用")
    return str(user_id), str(name).strip()


async def _exact_user(media_api: Any, user_id: str) -> tuple[str, str]:
    try:
        response = await _maybe_await(media_api.get(f"/Users/{quote(user_id, safe='')}"))
    except Exception:
        raise HTTPException(status_code=404, detail="用户不存在或不可用") from None
    payload = _response_payload(response)
    if not payload:
        raise HTTPException(status_code=404, detail="用户不存在或不可用")
    returned_id = payload.get("Id", payload.get("id"))
    returned_name = payload.get("Name", payload.get("name"))
    policy = _mapping(payload.get("Policy")) or {}
    if (
        returned_id is None
        or str(returned_id) != user_id
        or returned_name is None
        or not str(returned_name).strip()
    ):
        raise HTTPException(status_code=404, detail="用户不存在或不可用")
    return user_id, str(returned_name).strip()


def _catalog(settings: Any) -> dict[str, list[dict[str, str]]]:
    def public_clients(apps: Any) -> list[dict[str, str]]:
        return [{"id": client.id, "label": client.label} for client in clients_for_apps(apps)]

    return {
        "qr_clients": public_clients(getattr(settings, "qr_devices", ())),
        "cookie_clients": public_clients(getattr(settings, "cookie_devices", ())),
    }


def _csrf(request: Request, key: str, *, rotate: bool = True) -> str:
    session = request.session
    current = session.get(key)
    if not isinstance(current, str) or len(current) < 32 or rotate:
        current = secrets.token_urlsafe(32)
        session[key] = current
    return current


def _require_csrf(request: Request, key: str) -> None:
    supplied = request.headers.get("x-ep115-csrf")
    expected = request.session.get(key)
    if (
        not isinstance(supplied, str)
        or not isinstance(expected, str)
        or not secrets.compare_digest(supplied, expected)
    ):
        raise HTTPException(status_code=403, detail="CSRF 校验失败")


def _actor_fields(actor: Any) -> tuple[str, str]:
    values = _mapping(actor) or {}
    user_id = getattr(actor, "user_id", values.get("user_id", values.get("id", "")))
    name = getattr(actor, "username", values.get("username", values.get("name", "")))
    return str(user_id or ""), str(name or "")


async def _audit(audit_writer: Callable[..., Any] | None, metadata: dict[str, str]) -> None:
    if audit_writer is None:
        return
    try:
        await _maybe_await(audit_writer(dict(metadata)))
    except Exception:
        logger.warning("[EP115] audit writer failed")


def build_existing_user_router(
    store: Any,
    settings: Any,
    *,
    check_profile_auth: Callable[..., Any],
    require_admin_dependency: Callable[..., Any],
    media_api: Any,
    audit_writer: Callable[..., Any] | None = None,
):
    router = APIRouter(route_class=ExistingUserAPIRoute)
    same_origin = _same_origin(settings)

    @router.get("/api/profile/115-binding/context")
    async def profile_context(request: Request) -> JSONResponse:
        auth_id, _ = await _profile_identity(check_profile_auth, request)
        target_id, target_name = await _exact_user(media_api, auth_id)
        return _no_store(
            {
                "csrf_token": _csrf(request, PROFILE_CSRF_KEY),
                "target_name": target_name,
                **_catalog(settings),
            }
        )

    @router.post(
        "/api/profile/115-binding/session",
        dependencies=[Depends(same_origin)],
    )
    async def profile_session(request: Request, _body: EmptySessionRequest) -> JSONResponse:
        _require_csrf(request, PROFILE_CSRF_KEY)
        auth_id, _ = await _profile_identity(check_profile_auth, request)
        target_id, target_name = await _exact_user(media_api, auth_id)
        try:
            token = store.issue(target_id, target_name, _client_ip(request))
        except RateLimitExceeded:
            raise HTTPException(status_code=429, detail="操作过于频繁，请稍后重试") from None
        request.session.pop(PROFILE_CSRF_KEY, None)
        await _audit(audit_writer, {"channel": "profile", "actor_id": target_id, "actor_name": target_name, "target_id": target_id, "target_name": target_name, "event": "issued"})
        return _no_store({"token": token, "expires_in": int(getattr(settings, "session_ttl_seconds", 600)), "target_name": target_name})

    @router.get(
        "/api/admin/115-binding/context",
        dependencies=[Depends(require_admin_dependency)],
    )
    async def admin_context(request: Request) -> JSONResponse:
        return _no_store({"csrf_token": _csrf(request, ADMIN_CSRF_KEY), **_catalog(settings)})

    @router.post(
        "/api/admin/115-binding/session",
        dependencies=[Depends(same_origin), Depends(require_admin_dependency)],
    )
    async def admin_session(
        request: Request,
        body: AdminSessionRequest,
        admin: Any = Depends(require_admin_dependency),
    ) -> JSONResponse:
        _require_csrf(request, ADMIN_CSRF_KEY)
        target_id, target_name = await _exact_user(media_api, body.target_user_id)
        try:
            token = store.issue(target_id, target_name, _client_ip(request))
        except RateLimitExceeded:
            raise HTTPException(status_code=429, detail="操作过于频繁，请稍后重试") from None
        request.session.pop(ADMIN_CSRF_KEY, None)
        actor_id, actor_name = _actor_fields(admin)
        await _audit(audit_writer, {"channel": "admin", "actor_id": actor_id, "actor_name": actor_name, "target_id": target_id, "target_name": target_name, "event": "issued"})
        return _no_store({"token": token, "expires_in": int(getattr(settings, "session_ttl_seconds", 600)), "target_name": target_name})

    return router
