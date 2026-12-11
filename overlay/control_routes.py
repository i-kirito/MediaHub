from __future__ import annotations

import base64
import hashlib
import re
import secrets
import time
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .activation import (
    BindingActivationError,
    activate_verified_binding,
    repair_verified_binding,
)
from .clients import (
    DEFAULT_COOKIE_CLIENT_ID,
    DEFAULT_QR_CLIENT_ID,
    Invalid115Client,
    clients_for_apps,
    resolve_client,
)
from .cms_client import (
    CMSClient,
    CMSClientError,
    CMSTransientError,
    QRBusyError,
    QRExpiredError,
    qr_expires_in,
)
from .config import Settings
from .community_access import gate_record_allows_disabled_binding
from .gate_store import ACTIVATED, PENDING_STATES
from .sessions import (
    BindingClientMismatch,
    BindingInProgress,
    BindingSessionCancelled,
    BindingSessionConsumed,
    BindingSessionError,
    BindingSessionExpired,
    BindingSessionStore,
    InvalidBindingToken,
    RateLimitExceeded,
)

_EMBY_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
ActorDependency = Callable[..., Any]
UserResolver = Callable[[str], Mapping[str, Any] | None]
UserLister = Callable[[], list[Mapping[str, Any]]]
AuditCallback = Callable[..., None]
ActivationAllowed = Callable[[str], bool]


class ControlAPIRoute(APIRoute):
    """Never echo submitted tokens or Cookie values in validation responses."""

    def get_route_handler(self):
        original_handler = super().get_route_handler()

        async def handler(request: Request):
            try:
                return await original_handler(request)
            except RequestValidationError:
                return JSONResponse(
                    status_code=422,
                    content={"detail": "请求格式无效"},
                    headers={"Cache-Control": "no-store"},
                )

        return handler


class EmptyRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TargetSessionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    emby_user_id: str = Field(min_length=1, max_length=128)

    @field_validator("emby_user_id", mode="before")
    @classmethod
    def reject_invalid_id(cls, value: Any) -> Any:
        if not isinstance(value, str) or not _EMBY_ID_RE.fullmatch(value):
            raise ValueError("invalid Emby user")
        return value


class TokenRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    token: str = Field(min_length=32, max_length=256)

    @field_validator("token", mode="before")
    @classmethod
    def reject_non_string_token(cls, value: Any) -> Any:
        if not isinstance(value, str):
            raise ValueError("invalid token")
        return value


def _normalize_cid_value(value: Any) -> Any:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("invalid CID")
    text = value.strip()
    if not text:
        return None
    if len(text) > 128 or any(ord(ch) < 32 for ch in text):
        raise ValueError("invalid CID")
    return text


class QRStartRequest(TokenRequest):
    client_id: str = Field(min_length=3, max_length=8)
    cid: str | None = Field(default=None, max_length=128)
    sid: str | None = Field(default=None, max_length=128)  # legacy alias

    @field_validator("client_id", mode="before")
    @classmethod
    def reject_non_string_client(cls, value: Any) -> Any:
        if not isinstance(value, str):
            raise ValueError("invalid client")
        return value

    @field_validator("cid", "sid", mode="before")
    @classmethod
    def normalize_cid_fields(cls, value: Any) -> Any:
        return _normalize_cid_value(value)

    def resolved_cid(self) -> str | None:
        return self.cid if self.cid is not None else self.sid


class QRStatusRequest(TokenRequest):
    """Optional CID update while a QR session is still pending."""

    cid: str | None = Field(default=None, max_length=128)
    sid: str | None = Field(default=None, max_length=128)  # legacy alias

    @field_validator("cid", "sid", mode="before")
    @classmethod
    def normalize_status_cid(cls, value: Any) -> Any:
        return _normalize_cid_value(value)

    def resolved_cid(self) -> str | None:
        return self.cid if self.cid is not None else self.sid


class CidUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    cid: str | None = Field(default=None, max_length=128)
    sid: str | None = Field(default=None, max_length=128)  # legacy alias
    emby_user_id: str | None = Field(default=None, max_length=128)

    @field_validator("cid", "sid", mode="before")
    @classmethod
    def normalize_update_cid(cls, value: Any) -> Any:
        return _normalize_cid_value(value)

    @field_validator("emby_user_id", mode="before")
    @classmethod
    def normalize_emby_user_id(cls, value: Any) -> Any:
        if value is None:
            return None
        if not isinstance(value, str):
            raise ValueError("invalid emby user")
        text = value.strip()
        return text or None

    def resolved_cid(self) -> str | None:
        return self.cid if self.cid is not None else self.sid


class CookieBindingRequest(QRStartRequest):
    cookie: str = Field(min_length=8, max_length=32768)

    @field_validator("cookie", mode="before")
    @classmethod
    def reject_non_string_cookie(cls, value: Any) -> Any:
        if not isinstance(value, str):
            raise ValueError("invalid Cookie")
        return value


def _netloc(origin: str) -> str:
    return urlparse(origin).netloc.lower()


def _same_origin_dependency(settings: Settings):
    allowed_origins = {origin.rstrip("/") for origin in settings.trusted_origins}
    allowed_hosts = {_netloc(origin) for origin in allowed_origins}

    def enforce(request: Request) -> None:
        host = request.headers.get("host", "").lower()
        origin = request.headers.get("origin", "").rstrip("/")
        if not host or any(character in host for character in "\r\n/\\"):
            raise HTTPException(status_code=403, detail="invalid host")
        if allowed_hosts and host not in allowed_hosts:
            raise HTTPException(status_code=403, detail="untrusted host")
        if not origin:
            raise HTTPException(status_code=403, detail="origin required")
        if origin in allowed_origins:
            return
        parsed = urlparse(origin)
        if parsed.scheme not in {"http", "https"}:
            raise HTTPException(status_code=403, detail="invalid origin")
        if parsed.netloc.lower() != host:
            raise HTTPException(status_code=403, detail="cross-origin request denied")

    return enforce


def _binding_http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, HTTPException):
        return exc
    if isinstance(exc, RateLimitExceeded):
        return HTTPException(status_code=429, detail="操作过于频繁，请稍后重试")
    if isinstance(exc, BindingClientMismatch):
        return HTTPException(status_code=403, detail="绑定会话与当前登录不匹配")
    if isinstance(
        exc,
        (
            InvalidBindingToken,
            BindingSessionExpired,
            BindingSessionConsumed,
            BindingSessionCancelled,
            QRExpiredError,
        ),
    ):
        return HTTPException(status_code=410, detail="绑定会话已失效")
    if isinstance(exc, (BindingInProgress, QRBusyError)):
        return HTTPException(
            status_code=409,
            detail="已有绑定操作正在进行，请关闭弹窗后重试",
        )
    if isinstance(exc, BindingActivationError):
        return HTTPException(status_code=502, detail=str(exc) or "账号激活失败，请重试")
    if isinstance(exc, Invalid115Client):
        return HTTPException(status_code=422, detail="115 客户端无效")
    if isinstance(exc, CMSTransientError):
        return HTTPException(
            status_code=503,
            detail="CMS 正在处理 115 请求，系统会自动重试",
        )
    if isinstance(exc, CMSClientError):
        message = str(exc).strip() or "绑定服务暂时不可用"
        if "尚未绑定" in message or "未绑定" in message:
            return HTTPException(status_code=409, detail=message)
        return HTTPException(status_code=502, detail="绑定服务暂时不可用，请稍后重试")
    if isinstance(exc, BindingSessionError):
        return HTTPException(status_code=400, detail=str(exc) or "绑定请求无效")
    return HTTPException(status_code=500, detail="绑定服务暂时不可用")


def _binding_status_http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, HTTPException):
        return exc
    if isinstance(exc, CMSClientError):
        return HTTPException(status_code=502, detail="当前 115 绑定状态暂不可用")
    return HTTPException(status_code=502, detail="当前 115 绑定状态暂不可用")


def _public_binding_status(
    target: Mapping[str, str], status: Mapping[str, Any]
) -> dict[str, Any]:
    bound = bool(status.get("bound"))
    cid = status.get("cid", status.get("sid")) if bound else None
    if cid is not None:
        cid = str(cid).strip() or None
    account_status = status.get("account_status") if bound else "unbound"
    account_ok = status.get("account_ok") if bound else None
    return {
        "bound": bound,
        "emby_name": target["name"],
        "115_user_name": status.get("115_user_name") if bound else None,
        "client_label": status.get("client_label") if bound else None,
        "cid": cid,
        "sid": cid,  # backward-compatible alias
        "account_ok": account_ok,
        "account_status": account_status or ("unbound" if not bound else "unknown"),
        "account_message": status.get("account_message") if bound else None,
        "is_placeholder": bool(status.get("is_placeholder")) if bound else False,
        "healthy": bool(bound and account_ok is True),
        "anomaly": bool(bound and account_ok is False),
        "playback_allowed": bool(status.get("playback_allowed"))
        if status.get("playback_allowed") is not None
        else bool(bound and account_ok is True),
        "playback_enforced": bool(status.get("playback_enforced"))
        if status.get("playback_enforced") is not None
        else False,
        "emby_disabled": status.get("emby_disabled"),
        "gated_user": bool(status.get("gated_user")),
        "gate_state": status.get("gate_state"),
    }


def _binding_status_response(
    cms: CMSClient,
    target: Mapping[str, str],
    *,
    account_gate: Any | None = None,
    gate_store: Any | None = None,
    enforce_playback: bool = False,
) -> dict[str, Any]:
    try:
        status = cms.get_binding_status(target["id"], check_account=True)
    except Exception as exc:
        raise _binding_status_http_error(exc) from exc
    if not isinstance(status, Mapping):
        raise _binding_status_http_error(CMSClientError("invalid status"))

    status = dict(status)
    # Only gated/new-registered users are playback-enforced.
    # Legacy accounts without gate records are left untouched.
    gated = False
    gate_state = None
    if gate_store is not None:
        try:
            record = gate_store.get_by_emby_id(target["id"])
        except Exception as exc:
            raise _binding_status_http_error(exc) from exc
        if record is not None:
            gated = True
            gate_state = getattr(record, "state", None)
    status["gated_user"] = gated
    status["gate_state"] = gate_state

    # A healthy 115 account is diagnostic once activation is complete. Only
    # pending/failed onboarding states are actively locked; an expired 115
    # account must not cause a post-activation Emby policy write.
    allow_playback = bool(
        gate_state == ACTIVATED
        and status.get("bound")
        and status.get("account_ok") is True
    )
    if not gated:
        # Old users: report state only, never auto-disable/enable.
        status["playback_allowed"] = True if status.get("bound") else False
        status["playback_enforced"] = False
        status["emby_disabled"] = None
        return {"status": "success", "data": _public_binding_status(target, status)}

    status["playback_allowed"] = bool(allow_playback)
    if (
        enforce_playback
        and account_gate is not None
        and gate_state in PENDING_STATES
        # v296+ owns playback permissions separately. A status read must not
        # reapply the old whole-account lock and log pending users out.
        and getattr(account_gate, "playback_binding_gate", None) is None
    ):
        try:
            gate_result = account_gate.enforce_playback_by_115(
                target["id"],
                target["name"],
                allow_playback=allow_playback,
            )
            status["playback_enforced"] = True
            status["emby_disabled"] = bool(gate_result.get("disabled"))
        except Exception as exc:
            raise _binding_status_http_error(exc) from exc
    else:
        # Activated users are read-only here. Keep these fields for API
        # compatibility, but do not claim that a CMS health check changed
        # Emby's policy.
        status["playback_enforced"] = False
        status["emby_disabled"] = None

    return {"status": "success", "data": _public_binding_status(target, status)}


def _qr_image(context: Mapping[str, Any]) -> str | None:
    image_bytes = context.get("image_bytes")
    if not isinstance(image_bytes, bytes):
        return None
    mime = context.get("image_mime")
    if not isinstance(mime, str) or not mime.startswith("image/"):
        mime = "image/png"
    return f"data:{mime};base64,{base64.b64encode(image_bytes).decode('ascii')}"


def _actor_value(actor: Any, name: str, default: str = "") -> str:
    value = getattr(actor, name, None)
    if value is None and isinstance(actor, Mapping):
        value = actor.get(name)
    return str(value) if value is not None else default


def _client_identity(request: Request, actor: Any, surface: str) -> str:
    actor_id = _actor_value(actor, "user_id")
    session_key = _actor_value(actor, "session_key", "user")
    if not actor_id:
        raise HTTPException(status_code=401, detail="登录状态无效")
    client_host = request.client.host if request.client is not None else ""
    session_id = request.cookies.get("session_id", "")
    if not client_host or not session_id:
        raise HTTPException(status_code=401, detail="登录会话无效")
    material = "\x1f".join(
        (surface, session_key, actor_id, client_host, session_id)
    )
    return f"{surface}:{hashlib.sha256(material.encode('utf-8')).hexdigest()}"


def _target_user(
    resolver: UserResolver,
    expected_id: str,
) -> dict[str, str]:
    if not _EMBY_ID_RE.fullmatch(expected_id):
        raise HTTPException(status_code=404, detail="Emby 用户不存在")
    try:
        row = resolver(expected_id)
    except Exception as exc:
        raise HTTPException(status_code=502, detail="Emby 用户查询失败") from exc
    if not isinstance(row, Mapping):
        raise HTTPException(status_code=404, detail="Emby 用户不存在")
    actual_id = row.get("Id", row.get("id"))
    username = row.get("Name", row.get("name"))
    # Pending-gate accounts stay IsDisabled=true until 115 activation. Do not
    # treat that temporary lock as "user missing" or binding can never finish.
    if str(actual_id or "") != expected_id or not str(username or "").strip():
        raise HTTPException(status_code=404, detail="Emby 用户不存在")
    return {"id": expected_id, "name": str(username).strip()}


def _safe_user_list(lister: UserLister) -> list[dict[str, str]]:
    try:
        rows = lister()
    except Exception as exc:
        raise HTTPException(status_code=502, detail="Emby 用户列表查询失败") from exc
    users: dict[str, dict[str, str]] = {}
    for row in rows:
        if not isinstance(row, Mapping):
            continue
        user_id = str(row.get("Id", row.get("id")) or "")
        username = str(row.get("Name", row.get("name")) or "").strip()
        policy = row.get("Policy", row.get("policy"))
        policy = policy if isinstance(policy, Mapping) else {}
        # Keep disabled pending-bind users selectable for admin 115 binding.
        if _EMBY_ID_RE.fullmatch(user_id) and username:
            users[user_id] = {"id": user_id, "name": username}
    return sorted(users.values(), key=lambda item: item["name"].casefold())


def _client_payload(settings: Settings) -> dict[str, Any]:
    def serialize(apps: tuple[str, ...]) -> list[dict[str, str]]:
        return [
            {"id": client.id, "label": client.label}
            for client in clients_for_apps(apps)
        ]

    return {
        "status": "success",
        "qr": serialize(settings.qr_devices),
        "cookie": serialize(settings.cookie_devices),
        "defaults": {
            "qr": DEFAULT_QR_CLIENT_ID,
            "cookie": DEFAULT_COOKIE_CLIENT_ID,
        },
    }


def _audit(
    callback: AuditCallback | None,
    action: str,
    *,
    actor: Any,
    target: Mapping[str, str] | None,
    request: Request,
    status: str,
    details: Mapping[str, Any] | None = None,
) -> None:
    if callback is None:
        return
    safe_details = {
        key: value
        for key, value in dict(details or {}).items()
        if key
        in {
            "mode",
            "client_id",
            "verified",
            "request_id",
            "error_type",
            "error_code",
            "relogin",
        }
    }
    try:
        callback(
            action=action,
            actor=actor,
            target=target,
            request=request,
            status=status,
            details=safe_details,
        )
    except Exception:
        # Auditing must never expose a Cookie or turn a completed CMS bind into
        # a client-visible failure.
        return


def _snapshot_target(
    store: BindingSessionStore,
    token: str,
    identity: str,
) -> dict[str, str]:
    snapshot = store.snapshot(token, identity, touch_rate=False)
    return {
        "id": str(snapshot["emby_id"]),
        "name": str(snapshot["username"]),
    }


def _activation_is_allowed(
    predicate: ActivationAllowed | None,
    emby_id: str,
) -> bool:
    if predicate is None:
        return True
    try:
        return bool(predicate(emby_id))
    except Exception:
        return False


def _best_effort_fail_active_binding(
    store: BindingSessionStore,
    token: str,
    identity: str,
    session: Any,
    message: str,
    *,
    operation: str,
) -> bool:
    """Fail only the operation that is still actively binding."""

    lock = getattr(session, "lock", None)
    try:
        if lock is None:
            if getattr(session, "status", None) != "binding":
                return False
            return bool(
                store.fail_binding(
                    token,
                    identity,
                    message,
                    operation=operation,
                )
            )
        with lock:
            if getattr(session, "status", None) != "binding":
                return False
            return bool(
                store.fail_binding(
                    token,
                    identity,
                    message,
                    operation=operation,
                )
            )
    except Exception:
        return False


def _gate_session_context(
    gate_store: Any | None,
    emby_id: str,
    *,
    activation_allowed: ActivationAllowed | None,
) -> tuple[bool, bool, dict[str, Any] | None]:
    activation_required = False
    repair_requires_enable = False
    original_policy = None
    if gate_store is None:
        return activation_required, repair_requires_enable, original_policy
    try:
        record = gate_store.get_by_emby_id(emby_id)
    except Exception:
        record = None
    if record is None:
        return activation_required, repair_requires_enable, original_policy

    policy = getattr(record, "original_policy", None)
    if isinstance(policy, Mapping):
        original_policy = dict(policy)
    state = getattr(record, "state", None)
    if state in PENDING_STATES:
        activation_required = True
    elif (
        state == ACTIVATED
        and gate_record_allows_disabled_binding(record)
        and _activation_is_allowed(activation_allowed, emby_id)
    ):
        # Persist the repair edge in the server-side session. The reconciler may
        # clear last_error while a QR is open, but that must not lose the user's
        # already-authorized request to restore a legacy gate-disabled account.
        repair_requires_enable = True
    return activation_required, repair_requires_enable, original_policy


def _register_binding_operations(
    router: APIRouter,
    *,
    prefix: str,
    surface: str,
    actor_dependency: ActorDependency,
    store: BindingSessionStore,
    cms: CMSClient,
    settings: Settings,
    audit_callback: AuditCallback | None,
    admin_response: bool,
    account_gate: Any | None = None,
    gate_store: Any | None = None,
    activation_allowed: ActivationAllowed | None = None,
) -> None:
    same_origin = _same_origin_dependency(settings)

    @router.get(f"{prefix}/clients")
    def clients(actor: Any = Depends(actor_dependency)) -> dict[str, Any]:
        del actor
        return _client_payload(settings)

    @router.post(
        f"{prefix}/qr/start",
        dependencies=[Depends(same_origin)],
    )
    def qr_start(
        body: QRStartRequest,
        request: Request,
        actor: Any = Depends(actor_dependency),
    ) -> dict[str, Any]:
        identity = _client_identity(request, actor, surface)
        target: dict[str, str] | None = None
        request_id = secrets.token_hex(6)
        try:
            target = _snapshot_target(store, body.token, identity)
            client = resolve_client(
                client_id=body.client_id,
                allowed_apps=settings.qr_devices,
                default_client_id=DEFAULT_QR_CLIENT_ID,
            )
            store.set_sid(body.token, identity, body.resolved_cid() if hasattr(body, "resolved_cid") else getattr(body, "cid", None) or getattr(body, "sid", None))
            old_context = store.release_qr(body.token, identity)
            if old_context is not None:
                cms.cancel_qr(old_context)
            context = cms.start_qr(
                client.cms_app,
                ttl_seconds=store.remaining_ttl(body.token, identity),
            )
            # If this Emby user already has a CMS 115 row, treat QR completion as
            # console-style "重新登录"/client switch against that same bind_id.
            try:
                existing = cms.get_binding_status(target["id"], check_account=False)
            except Exception:
                existing = None
            if isinstance(existing, Mapping) and existing.get("bound"):
                bind_id = existing.get("115_bind_id")
                try:
                    if bind_id is not None:
                        context["relogin_bind_id"] = int(bind_id)
                        context["relogin"] = True
                except (TypeError, ValueError):
                    pass
            try:
                store.set_qr(body.token, identity, context)
            except Exception:
                cms.cancel_qr(context)
                raise
            _audit(
                audit_callback,
                "ep115_qr_started",
                actor=actor,
                target=target,
                request=request,
                status="success",
                details={
                    "mode": "qr",
                    "client_id": client.id,
                    "request_id": request_id,
                    "relogin": bool(context.get("relogin")),
                },
            )
            return {
                "status": "pending",
                "qr_image": _qr_image(context),
                "relogin": bool(context.get("relogin")),
                "qr_expires_in": qr_expires_in(
                    context,
                    clock=(
                        cms._clock
                        if callable(getattr(cms, "_clock", None))
                        else time.monotonic
                    ),
                ),
                "expires_in": store.snapshot(
                    body.token, identity, touch_rate=False
                )["expires_in"],
            }
        except Exception as exc:
            http_exc = _binding_http_error(exc)
            _audit(
                audit_callback,
                "ep115_qr_started",
                actor=actor,
                target=target,
                request=request,
                status="failed",
                details={
                    "mode": "qr",
                    "request_id": request_id,
                    "error_type": type(exc).__name__,
                    "error_code": getattr(http_exc, "status_code", None),
                },
            )
            raise http_exc from exc

    @router.post(
        f"{prefix}/qr/status",
        dependencies=[Depends(same_origin)],
    )
    def qr_status(
        body: QRStatusRequest,
        request: Request,
        actor: Any = Depends(actor_dependency),
    ) -> dict[str, Any]:
        identity = _client_identity(request, actor, surface)
        context: dict[str, Any] | None = None
        target: dict[str, str] | None = None
        try:
            target = _snapshot_target(store, body.token, identity)
            # Allow filling CID after the QR was generated.
            late_cid = body.resolved_cid() if hasattr(body, "resolved_cid") else getattr(body, "cid", None) or getattr(body, "sid", None)
            if late_cid:
                store.set_sid(body.token, identity, late_cid)
            context = store.get_qr(body.token, identity, touch_rate=True)
            try:
                status = cms.poll_qr(context)
            except CMSTransientError:
                # A temporary CMS/115 outage must not invalidate a still-live QR.
                # The browser retries with backoff while this exact context remains
                # available for the next status request.
                store.update_qr(body.token, identity, context)
                raise
            except Exception:
                if store.fail_qr(
                    body.token,
                    identity,
                    context,
                    "二维码状态查询失败",
                ):
                    cms.cancel_qr(context)
                raise
            if status["status"] == "ready":
                session = store.claim_qr_binding(
                    body.token, identity, context
                )
                try:
                    result = cms.complete_qr(
                        context,
                        session.emby_id,
                        cid=getattr(session, "sid", None),
                    )
                    # QR and Cookie binding must share the same activation
                    # path. A successful CMS QR bind alone must not leave a
                    # mandatory-115 account permanently disabled.
                    finished = _finish_bound_session(
                        store=store,
                        cms=cms,
                        token=body.token,
                        identity=identity,
                        session=session,
                        result=result,
                        account_gate=account_gate,
                        gate_store=gate_store,
                        activation_allowed=activation_allowed,
                    )
                except Exception as exc:
                    _best_effort_fail_active_binding(
                        store,
                        body.token,
                        identity,
                        session,
                        str(exc),
                        operation="qr",
                    )
                    raise
                _audit(
                    audit_callback,
                    "ep115_bound",
                    actor=actor,
                    target=target,
                    request=request,
                    status="success",
                    details={
                        "mode": "qr",
                        "verified": bool(finished.get("verified", True)),
                        "status": finished.get("status"),
                    },
                )
                response: dict[str, Any] = {
                    "status": finished.get("status") or "bound",
                    "username": finished.get("username") or result.get("username"),
                    "verified": bool(finished.get("verified", True)),
                }
                if finished.get("sid"):
                    response["sid"] = finished.get("sid")
                if admin_response and target is not None:
                    response["target"] = target
                return response
            if status["status"] == "expired":
                if not store.fail_qr(
                    body.token,
                    identity,
                    context,
                    "二维码已失效",
                ):
                    raise BindingInProgress("QR binding session changed")
                cms.cancel_qr(context)
            else:
                store.update_qr(body.token, identity, context)
            return status
        except Exception as exc:
            if context is not None:
                _audit(
                    audit_callback,
                    "ep115_bound",
                    actor=actor,
                    target=target,
                    request=request,
                    status="failed",
                    details={"mode": "qr"},
                )
            raise _binding_http_error(exc) from exc

    @router.post(
        f"{prefix}/qr/abandon",
        dependencies=[Depends(same_origin)],
    )
    def qr_abandon(
        body: TokenRequest,
        request: Request,
        actor: Any = Depends(actor_dependency),
    ) -> dict[str, str]:
        identity = _client_identity(request, actor, surface)
        try:
            context = store.release_qr(body.token, identity)
            if context is not None:
                cms.cancel_qr(context)
            return {"status": "ready"}
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    @router.post(
        f"{prefix}/cancel",
        dependencies=[Depends(same_origin)],
    )
    def cancel(
        body: TokenRequest,
        request: Request,
        actor: Any = Depends(actor_dependency),
    ) -> dict[str, str]:
        identity = _client_identity(request, actor, surface)
        try:
            context = store.cancel(body.token, identity)
            if context is not None:
                cms.cancel_qr(context)
            return {"status": "cancelled"}
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    @router.post(
        f"{prefix}/cookie",
        dependencies=[Depends(same_origin)],
    )
    def cookie_binding(
        body: CookieBindingRequest,
        request: Request,
        actor: Any = Depends(actor_dependency),
    ) -> dict[str, Any]:
        identity = _client_identity(request, actor, surface)
        target: dict[str, str] | None = None
        client_id = ""
        try:
            target = _snapshot_target(store, body.token, identity)
            client = resolve_client(
                client_id=body.client_id,
                allowed_apps=settings.cookie_devices,
                default_client_id=DEFAULT_COOKIE_CLIENT_ID,
            )
            client_id = client.id
            store.set_sid(body.token, identity, body.resolved_cid() if hasattr(body, "resolved_cid") else getattr(body, "cid", None) or getattr(body, "sid", None))
            session, qr_context = store.claim_cookie_binding(
                body.token, identity
            )
            if qr_context is not None:
                cms.cancel_qr(qr_context)
            try:
                result = cms.bind_cookie(
                    body.cookie,
                    client.cms_app,
                    session.emby_id,
                    cid=(body.resolved_cid() if hasattr(body, "resolved_cid") else getattr(body, "cid", None) or getattr(body, "sid", None)) or getattr(session, "sid", None),
                )
                finished = _finish_bound_session(
                    store=store,
                    cms=cms,
                    token=body.token,
                    identity=identity,
                    session=session,
                    result=result,
                    account_gate=account_gate,
                    gate_store=gate_store,
                    activation_allowed=activation_allowed,
                )
            except Exception as exc:
                _best_effort_fail_active_binding(
                    store,
                    body.token,
                    identity,
                    session,
                    str(exc),
                    operation="cookie",
                )
                raise
            _audit(
                audit_callback,
                "ep115_bound",
                actor=actor,
                target=target,
                request=request,
                status="success",
                details={
                    "mode": "cookie",
                    "client_id": client.id,
                    "verified": bool(finished.get("verified", True)),
                    "status": finished.get("status"),
                },
            )
            response: dict[str, Any] = {
                "status": finished.get("status") or "bound",
                "username": finished.get("username") or result.get("username"),
                "verified": bool(finished.get("verified", True)),
            }
            if finished.get("sid"):
                response["sid"] = finished.get("sid")
            if admin_response and target is not None:
                response["target"] = target
            return response
        except Exception as exc:
            _audit(
                audit_callback,
                "ep115_bound",
                actor=actor,
                target=target,
                request=request,
                status="failed",
                details={"mode": "cookie", "client_id": client_id},
            )
            raise _binding_http_error(exc) from exc



def _finish_bound_session(
    *,
    store: BindingSessionStore,
    cms: CMSClient,
    token: str,
    identity: str,
    session: Any,
    result: Mapping[str, Any],
    account_gate: Any | None = None,
    gate_store: Any | None = None,
    activation_allowed: ActivationAllowed | None = None,
) -> dict[str, Any]:
    """Mark bound, and activate Emby only for a pending gate record."""

    details = dict(result or {})
    emby_id = str(getattr(session, "emby_id", "") or "")
    emby_name = str(getattr(session, "username", "") or "")
    activation_required = bool(getattr(session, "activation_required", False))
    repair_requires_enable = bool(
        getattr(session, "repair_requires_enable", False)
    )
    original_policy = getattr(session, "original_policy", None)
    if isinstance(original_policy, Mapping):
        original_policy = dict(original_policy)
    else:
        original_policy = None

    if gate_store is not None and emby_id:
        try:
            record = gate_store.get_by_emby_id(emby_id)
        except Exception:
            record = None
        if record is not None:
            record_state = getattr(record, "state", None)
            if record_state in PENDING_STATES:
                activation_required = True
                repair_requires_enable = False
                if original_policy is None and getattr(record, "original_policy", None):
                    original_policy = dict(record.original_policy)
            elif record_state == ACTIVATED:
                # Existing healthy/previously activated users are repairing an
                # established binding, not entering the one-way activation flow.
                activation_required = False
                record_policy = getattr(record, "original_policy", None)
                repair_requires_enable = bool(
                    repair_requires_enable
                    and isinstance(record_policy, Mapping)
                    and record_policy.get("IsDisabled") is False
                    and _activation_is_allowed(activation_allowed, emby_id)
                )
            else:
                repair_requires_enable = False

    if activation_required:
        activated = activate_verified_binding(
            cms=cms,
            gate=account_gate,
            gates=gate_store,
            sessions=store,
            token=token,
            client_key=identity,
            emby_id=emby_id,
            emby_name=emby_name,
            original_policy=original_policy,
            activation_required=True,
            activation_allowed=activation_allowed,
            details=details,
        )
        payload = {
            "status": str(activated.get("status") or "activated"),
            "username": details.get("username"),
            "verified": bool(activated.get("verified", True)),
        }
        cid_value = details.get("cid", details.get("sid"))
        if cid_value:
            payload["cid"] = cid_value
            payload["sid"] = cid_value
        return payload

    if repair_requires_enable:
        repaired = repair_verified_binding(
            cms=cms,
            gate=account_gate,
            gates=gate_store,
            sessions=store,
            token=token,
            client_key=identity,
            emby_id=emby_id,
            emby_name=emby_name,
            details=details,
        )
        payload = {
            "status": str(repaired.get("status") or "activated"),
            "username": details.get("username"),
            "verified": bool(repaired.get("verified", True)),
        }
        cid_value = details.get("cid", details.get("sid"))
        if cid_value:
            payload["cid"] = cid_value
            payload["sid"] = cid_value
        return payload

    store.mark_bound(token, details, identity)
    payload = {
        "status": "bound",
        "username": details.get("username"),
        "verified": bool(details.get("verified", True)),
    }
    cid_value = details.get("cid", details.get("sid"))
    if cid_value:
        payload["cid"] = cid_value
        payload["sid"] = cid_value
    return payload


def build_admin_router(
    store: BindingSessionStore,
    cms: CMSClient,
    settings: Settings,
    *,
    require_admin: ActorDependency,
    resolve_user: UserResolver,
    list_users: UserLister,
    audit_callback: AuditCallback | None = None,
    account_gate: Any | None = None,
    gate_store: Any | None = None,
    activation_allowed: ActivationAllowed | None = None,
) -> APIRouter:
    router = APIRouter(route_class=ControlAPIRoute)
    prefix = "/api/manage/115-binding"
    same_origin = _same_origin_dependency(settings)

    @router.get(f"{prefix}/users")
    def users(actor: Any = Depends(require_admin)) -> dict[str, Any]:
        del actor
        return {"status": "success", "data": _safe_user_list(list_users)}

    @router.get(f"{prefix}/status/{{emby_user_id}}")
    def binding_status(
        emby_user_id: str,
        response: Response,
        actor: Any = Depends(require_admin),
    ) -> dict[str, Any]:
        del actor
        target = _target_user(resolve_user, emby_user_id)
        response.headers["Cache-Control"] = "no-store"
        return _binding_status_response(
            cms,
            target,
            account_gate=account_gate,
            gate_store=gate_store,
            enforce_playback=True,
        )

    @router.get(f"{prefix}/overview")
    def binding_overview(
        response: Response,
        actor: Any = Depends(require_admin),
    ) -> dict[str, Any]:
        del actor
        response.headers["Cache-Control"] = "no-store"
        try:
            rows = cms.list_binding_overview()
        except Exception as exc:
            raise _binding_status_http_error(exc) from exc
        if not isinstance(rows, list):
            raise _binding_status_http_error(CMSClientError("invalid overview"))
        return {"status": "success", "data": rows}

    @router.get(f"{prefix}/gate-states")
    def binding_gate_states(
        response: Response,
        actor: Any = Depends(require_admin),
    ) -> dict[str, Any]:
        del actor
        response.headers["Cache-Control"] = "no-store"
        if gate_store is None:
            return {"status": "success", "data": []}
        try:
            records = gate_store.list_records()
        except Exception as exc:
            raise _binding_status_http_error(exc) from exc
        rows: list[dict[str, Any]] = [
            {
                "emby_id": record.emby_id,
                "username": record.username,
                "state": record.state,
                "last_error": record.last_error,
                "version": record.version,
                "updated_at": record.updated_at,
            }
            for record in records
        ]
        return {"status": "success", "data": rows}

    @router.post(
        f"{prefix}/session",
        dependencies=[Depends(same_origin)],
    )
    def create_session(
        body: TargetSessionRequest,
        request: Request,
        actor: Any = Depends(require_admin),
    ) -> dict[str, Any]:
        target = _target_user(resolve_user, body.emby_user_id)
        identity = _client_identity(request, actor, "admin")
        try:
            (
                activation_required,
                repair_requires_enable,
                original_policy,
            ) = _gate_session_context(
                gate_store,
                target["id"],
                activation_allowed=activation_allowed,
            )
            token = store.issue(
                target["id"],
                target["name"],
                identity,
                original_policy=original_policy,
                activation_required=activation_required,
                repair_requires_enable=repair_requires_enable,
            )
        except Exception as exc:
            raise _binding_http_error(exc) from exc
        _audit(
            audit_callback,
            "ep115_session_created",
            actor=actor,
            target=target,
            request=request,
            status="success",
            details={"request_id": secrets.token_hex(6)},
        )
        return {
            "status": "ready",
            "token": token,
            "expires_in": settings.session_ttl_seconds,
            "target": target,
        }

    @router.post(
        f"{prefix}/cid",
        dependencies=[Depends(same_origin)],
    )
    def update_cid(
        body: CidUpdateRequest,
        request: Request,
        actor: Any = Depends(require_admin),
    ) -> dict[str, Any]:
        if not body.emby_user_id:
            raise HTTPException(status_code=422, detail="缺少 Emby 用户")
        target = _target_user(resolve_user, body.emby_user_id)
        cid = body.resolved_cid()
        try:
            result = cms.update_binding_cid(target["id"], cid)
        except Exception as exc:
            raise _binding_http_error(exc) from exc
        _audit(
            audit_callback,
            "ep115_cid_updated",
            actor=actor,
            target=target,
            request=request,
            status="success",
            details={"has_cid": bool(cid)},
        )
        return {
            "status": "saved",
            "cid": result.get("cid") or result.get("sid"),
            "sid": result.get("cid") or result.get("sid"),
            "target": target,
        }

    _register_binding_operations(
        router,
        prefix=prefix,
        surface="admin",
        actor_dependency=require_admin,
        store=store,
        cms=cms,
        settings=settings,
        audit_callback=audit_callback,
        admin_response=True,
        account_gate=account_gate,
        gate_store=gate_store,
        activation_allowed=activation_allowed,
    )
    return router


def build_user_router(
    store: BindingSessionStore,
    cms: CMSClient,
    settings: Settings,
    *,
    require_login: ActorDependency,
    resolve_user: UserResolver,
    audit_callback: AuditCallback | None = None,
    account_gate: Any | None = None,
    gate_store: Any | None = None,
    activation_allowed: ActivationAllowed | None = None,
) -> APIRouter:
    router = APIRouter(route_class=ControlAPIRoute)
    prefix = "/api/user/115-binding"
    same_origin = _same_origin_dependency(settings)

    @router.post(
        f"{prefix}/session",
        dependencies=[Depends(same_origin)],
    )
    def create_session(
        body: EmptyRequest,
        request: Request,
        actor: Any = Depends(require_login),
    ) -> dict[str, Any]:
        del body
        actor_id = _actor_value(actor, "user_id")
        target = _target_user(resolve_user, actor_id)
        identity = _client_identity(request, actor, "user")
        try:
            (
                activation_required,
                repair_requires_enable,
                original_policy,
            ) = _gate_session_context(
                gate_store,
                target["id"],
                activation_allowed=activation_allowed,
            )
            token = store.issue(
                target["id"],
                target["name"],
                identity,
                original_policy=original_policy,
                activation_required=activation_required,
                repair_requires_enable=repair_requires_enable,
            )
        except Exception as exc:
            raise _binding_http_error(exc) from exc
        _audit(
            audit_callback,
            "ep115_self_session_created",
            actor=actor,
            target=target,
            request=request,
            status="success",
        )
        return {
            "status": "ready",
            "token": token,
            "expires_in": settings.session_ttl_seconds,
            "username": target["name"],
        }

    @router.get(f"{prefix}/status")
    def binding_status(
        response: Response,
        actor: Any = Depends(require_login),
    ) -> dict[str, Any]:
        response.headers["Cache-Control"] = "no-store"
        target = _target_user(resolve_user, _actor_value(actor, "user_id"))
        return _binding_status_response(
            cms,
            target,
            account_gate=account_gate,
            gate_store=gate_store,
            enforce_playback=True,
        )

    @router.post(
        f"{prefix}/cid",
        dependencies=[Depends(same_origin)],
    )
    def update_cid(
        body: CidUpdateRequest,
        request: Request,
        actor: Any = Depends(require_login),
    ) -> dict[str, Any]:
        target = _target_user(resolve_user, _actor_value(actor, "user_id"))
        cid = body.resolved_cid()
        try:
            result = cms.update_binding_cid(target["id"], cid)
        except Exception as exc:
            raise _binding_http_error(exc) from exc
        _audit(
            audit_callback,
            "ep115_cid_updated",
            actor=actor,
            target=target,
            request=request,
            status="success",
            details={"has_cid": bool(cid)},
        )
        return {
            "status": "saved",
            "cid": result.get("cid") or result.get("sid"),
            "sid": result.get("cid") or result.get("sid"),
        }

    _register_binding_operations(
        router,
        prefix=prefix,
        surface="user",
        actor_dependency=require_login,
        store=store,
        cms=cms,
        settings=settings,
        audit_callback=audit_callback,
        admin_response=False,
        account_gate=account_gate,
        gate_store=gate_store,
        activation_allowed=activation_allowed,
    )
    return router
