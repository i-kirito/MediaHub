from __future__ import annotations

import base64
import html
import time
from typing import Any
from urllib.parse import urlparse

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .activation import (
    BindingActivationError,
    activate_verified_binding,
    retry_activation,
)
from .clients import (
    DEFAULT_COOKIE_CLIENT_ID,
    DEFAULT_QR_CLIENT_ID,
    Client115,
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
from .tg_integration import TelegramMenuError


class BindingAPIRoute(APIRoute):
    """Return a fixed validation error for binding endpoints only."""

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


class TokenRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    token: str = Field(min_length=32, max_length=256)


class QRStartRequest(TokenRequest):
    client_id: str | None = Field(default=None, min_length=3, max_length=8)
    # Compatibility for the already-deployed registration template.  It is
    # resolved through the same server-side whitelist and never forwarded
    # directly to CMS.
    app: str | None = Field(default=None, min_length=2, max_length=32)

    @field_validator("token", "client_id", "app", mode="before")
    @classmethod
    def reject_non_strings(cls, value: Any) -> Any:
        if value is not None and not isinstance(value, str):
            raise ValueError("invalid binding request")
        return value


class CookieBindingRequest(TokenRequest):
    cookie: str = Field(min_length=8, max_length=32768)
    client_id: str | None = Field(default=None, min_length=3, max_length=8)
    app: str | None = Field(default=None, min_length=2, max_length=32)

    @field_validator("token", "cookie", "client_id", "app", mode="before")
    @classmethod
    def reject_non_strings(cls, value: Any) -> Any:
        if value is not None and not isinstance(value, str):
            raise ValueError("invalid binding request")
        return value


class ExistingTelegramMenuRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    tg_user_id: str = Field(min_length=1, max_length=64)
    expected_emby_id: str = Field(min_length=1, max_length=128)

    @field_validator("tg_user_id", "expected_emby_id", mode="before")
    @classmethod
    def reject_non_strings(cls, value: Any) -> Any:
        if not isinstance(value, str):
            raise ValueError("invalid existing-user menu request")
        return value


def _validate_token(token: str) -> None:
    if not 32 <= len(token) <= 256:
        raise InvalidBindingToken("invalid binding token")


def _validate_qr_request(
    body: QRStartRequest, settings: Settings
) -> Client115:
    _validate_token(body.token)
    return resolve_client(
        client_id=body.client_id,
        legacy_app=body.app,
        allowed_apps=settings.qr_devices,
        default_client_id=DEFAULT_QR_CLIENT_ID,
    )


def _validate_cookie_request(
    body: CookieBindingRequest, settings: Settings
) -> Client115:
    _validate_token(body.token)
    if not 8 <= len(body.cookie) <= 32768:
        raise CMSClientError("invalid 115 cookie")
    return resolve_client(
        client_id=body.client_id,
        legacy_app=body.app,
        allowed_apps=settings.cookie_devices,
        default_client_id=DEFAULT_COOKIE_CLIENT_ID,
    )


def _client_identity(request: Request) -> str:
    if request.client is None or not request.client.host:
        raise HTTPException(status_code=400, detail="client identity unavailable")
    # Deliberately do not trust X-Forwarded-For unless the ASGI server itself
    # has been configured with a trusted proxy list.
    return request.client.host


def _loopback_only(request: Request) -> None:
    if request.client is None or request.client.host not in {"127.0.0.1", "::1"}:
        raise HTTPException(status_code=403, detail="loopback access required")


def _netloc(origin: str) -> str:
    parsed = urlparse(origin)
    return parsed.netloc.lower()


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
        if parsed.scheme not in {"http", "https"} or parsed.netloc.lower() != host:
            raise HTTPException(status_code=403, detail="cross-origin request denied")

    return enforce


def _binding_http_error(exc: Exception) -> HTTPException:
    if isinstance(exc, HTTPException):
        return exc
    if isinstance(exc, Invalid115Client):
        return HTTPException(status_code=422, detail="不支持的 115 客户端")
    if isinstance(exc, RateLimitExceeded):
        return HTTPException(status_code=429, detail="操作过于频繁，请稍后重试")
    if isinstance(exc, BindingClientMismatch):
        return HTTPException(status_code=403, detail="绑定会话与当前设备不匹配")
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
        return HTTPException(status_code=409, detail="已有绑定操作正在进行")
    if isinstance(exc, CMSTransientError):
        return HTTPException(
            status_code=503,
            detail="CMS 正在处理 115 请求，系统会自动重试",
        )
    if isinstance(exc, CMSClientError):
        return HTTPException(status_code=502, detail="绑定服务暂时不可用，请稍后重试")
    if isinstance(exc, (BindingSessionError, BindingActivationError)):
        return HTTPException(status_code=502, detail=str(exc))
    return HTTPException(status_code=500, detail="绑定服务暂时不可用")


def _qr_image(context: dict[str, Any]) -> str | None:
    image_bytes = context.get("image_bytes")
    if isinstance(image_bytes, bytes):
        mime = context.get("image_mime")
        if not isinstance(mime, str) or not mime.startswith("image/"):
            mime = "image/png"
        return f"data:{mime};base64,{base64.b64encode(image_bytes).decode('ascii')}"
    # Never expose CMS' QR URL or its uid/time/sign parameters to the client.
    # If CMS returned a URL, CMSClient fetched the bitmap server-side.
    return None


def _client_options(
    clients: tuple[Client115, ...], default_client_id: str
) -> str:
    selected_id = (
        default_client_id
        if any(client.id == default_client_id for client in clients)
        else clients[0].id if clients else ""
    )
    return "".join(
        '<option value="{}"{}>{}</option>'.format(
            html.escape(client.id, quote=True),
            " selected" if client.id == selected_id else "",
            html.escape(client.label),
        )
        for client in clients
    )


def _restore_web_session(
    store: BindingSessionStore,
    gate_store: Any | None,
    token: str,
    client_ip: str,
) -> None:
    try:
        store.get(token, client_ip, touch_rate=False)
        return
    except (InvalidBindingToken, BindingSessionExpired):
        pass
    if gate_store is None:
        raise InvalidBindingToken("binding token not found")
    record = gate_store.get_by_recovery_token(token, f"web:{client_ip}")
    if record is None or record.channel != "web":
        raise InvalidBindingToken("binding token not found")
    if record.resume_expires_at is None or record.resume_expires_at <= time.time():
        raise BindingSessionExpired("binding token expired")
    if record.state not in {
        "disabled_pending_bind",
        "cms_bound_pending_activation",
        "activation_failed",
    }:
        raise BindingSessionConsumed("binding token already used")
    store.restore(
        token,
        record.emby_id,
        record.username,
        client_ip,
        record.resume_expires_at - time.time(),
        original_policy=record.original_policy,
        activation_required=True,
        status=(
            "pending_activation"
            if record.state in {"cms_bound_pending_activation", "activation_failed"}
            else "ready"
        ),
    )


def _best_effort_fail_binding(
    store: BindingSessionStore,
    token: str,
    client_key: str,
    message: str,
    *,
    operation: str | None = None,
) -> None:
    """Record an active-operation failure without replacing the root error."""

    try:
        if operation is None:
            store.fail_binding(token, client_key, message)
        else:
            store.fail_binding(
                token,
                client_key,
                message,
                operation=operation,
            )
    except Exception:
        return


def _page(username: str, settings: Settings) -> str:
    safe_username = html.escape(username, quote=True)
    qr_options = _client_options(
        clients_for_apps(settings.qr_devices),
        DEFAULT_QR_CLIENT_ID,
    )
    cookie_options = _client_options(
        clients_for_apps(settings.cookie_devices),
        DEFAULT_COOKIE_CLIENT_ID,
    )
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width,initial-scale=1">
  <meta name="referrer" content="no-referrer">
  <title>绑定 115 账号</title>
  <style>
    :root {{ color-scheme: light; font-family: system-ui,-apple-system,sans-serif; }}
    body {{ margin:0; min-height:100vh; display:grid; place-items:center; background:#f4f5fb; color:#202234; }}
    main {{ width:min(92vw,560px); background:white; border-radius:22px; padding:28px; box-shadow:0 18px 60px #2222; }}
    h1 {{ margin:0 0 8px; }} .muted {{ color:#70758b; }} .tabs {{ display:flex; gap:10px; margin:22px 0; }}
    button,select,input {{ font:inherit; }} button {{ cursor:pointer; border:0; border-radius:12px; padding:12px 16px; }}
    .primary {{ color:white; background:#5755d9; }} .secondary {{ background:#ececf8; color:#343451; }}
    section {{ border:1px solid #e4e5ef; border-radius:16px; padding:18px; }}
    #qr-image {{ display:none; width:min(70vw,280px); height:min(70vw,280px); object-fit:contain; margin:16px auto; }}
    textarea {{ box-sizing:border-box; width:100%; min-height:125px; resize:vertical; border:1px solid #ccd0df; border-radius:12px; padding:12px; }}
    .row {{ display:flex; gap:10px; align-items:center; flex-wrap:wrap; }} #message {{ min-height:24px; margin-top:16px; }}
    [hidden] {{ display:none !important; }}
  </style>
</head>
<body>
<main>
  <h1>绑定 115 账号</h1>
  <p class="muted">Emby 用户：<strong>{safe_username}</strong>。可扫码，或直接填写 Cookie。</p>
  <div class="tabs">
    <button id="show-qr" class="primary">扫码绑定</button>
    <button id="show-cookie" class="secondary">Cookie 绑定</button>
  </div>
  <section id="qr-panel">
    <label>设备类型
      <select id="qr-client">{qr_options}</select>
    </label>
    <div class="row"><button id="qr-start" class="primary">生成二维码</button><button id="cancel" class="secondary">取消</button></div>
    <img id="qr-image" alt="115 登录二维码">
    <p id="qr-tip" class="muted">二维码只用于本次绑定，10 分钟后失效。</p>
  </section>
  <section id="cookie-panel" hidden>
    <label>设备类型
      <select id="cookie-client">{cookie_options}</select>
    </label>
    <p><textarea id="cookie" autocomplete="off" spellcheck="false" placeholder="填写完整 115 Cookie"></textarea></p>
    <button id="cookie-submit" class="primary">验证并绑定</button>
  </section>
  <div id="message" role="status" aria-live="polite"></div>
</main>
<script>
(() => {{
  const token = decodeURIComponent(location.pathname.split('/').pop());
  const message = document.querySelector('#message');
  const qrImage = document.querySelector('#qr-image');
  let pollTimer = null;
  const call = async (path, body) => {{
    const response = await fetch(path, {{method:'POST', headers:{{'Content-Type':'application/json'}}, body:JSON.stringify({{token,...body}})}});
    const data = await response.json().catch(() => ({{detail:'服务响应异常'}}));
    if (!response.ok) throw new Error(data.detail || '操作失败');
    return data;
  }};
  const stop = () => {{ if (pollTimer) clearTimeout(pollTimer); pollTimer = null; }};
  const poll = async () => {{
    try {{
      const data = await call('/api/115-binding/qr/status', {{}});
      if (data.status === 'bound') {{ stop(); qrImage.style.display='none'; message.textContent='绑定成功，可以关闭本页。'; return; }}
      if (data.status === 'expired') throw new Error('二维码已失效，请重新生成');
      message.textContent = data.scanned ? '已扫码，请在 115 中确认…' : '等待扫码…';
      pollTimer = setTimeout(poll, 3000);
    }} catch (error) {{ stop(); message.textContent = error.message; }}
  }};
  document.querySelector('#show-qr').onclick = () => {{ document.querySelector('#qr-panel').hidden=false; document.querySelector('#cookie-panel').hidden=true; }};
  document.querySelector('#show-cookie').onclick = async () => {{
    stop();
    try {{ await call('/api/115-binding/qr/abandon', {{}}); }} catch (error) {{
      if (!/失效/.test(error.message)) {{ message.textContent=error.message; return; }}
    }}
    qrImage.removeAttribute('src'); qrImage.style.display='none';
    document.querySelector('#qr-panel').hidden=true; document.querySelector('#cookie-panel').hidden=false;
  }};
  document.querySelector('#qr-start').onclick = async () => {{
    stop(); message.textContent='正在生成二维码…';
    try {{ const data=await call('/api/115-binding/qr/start', {{client_id:document.querySelector('#qr-client').value}}); if(!data.qr_image) throw new Error('CMS 未返回可显示的二维码'); qrImage.src=data.qr_image; qrImage.style.display='block'; message.textContent='请使用 115 扫码'; poll(); }}
    catch(error) {{ message.textContent=error.message; }}
  }};
  document.querySelector('#cookie-submit').onclick = async () => {{
    const cookie=document.querySelector('#cookie').value; message.textContent='正在验证并绑定…';
    try {{ const data=await call('/api/115-binding/cookie', {{cookie,client_id:document.querySelector('#cookie-client').value}}); document.querySelector('#cookie').value=''; message.textContent=data.status==='bound'?'绑定成功，可以关闭本页。':'绑定未完成'; }}
    catch(error) {{ message.textContent=error.message; }}
  }};
  document.querySelector('#cancel').onclick = async () => {{ stop(); try {{ await call('/api/115-binding/qr/cancel', {{}}); location.replace('/'); }} catch(error) {{ message.textContent=error.message; }} }};
}})();
</script>
</body>
</html>"""


def build_router(
    store: BindingSessionStore,
    cms: CMSClient,
    settings: Settings,
    tg_integration: Any | None = None,
    account_gate: Any | None = None,
    gate_store: Any | None = None,
) -> APIRouter:
    router = APIRouter(route_class=BindingAPIRoute)
    same_origin = _same_origin_dependency(settings)

    @router.post(
        "/api/115-binding/tg-menu-test",
        dependencies=[Depends(_loopback_only)],
    )
    def telegram_menu_test(
        body: ExistingTelegramMenuRequest,
    ) -> dict[str, Any]:
        if tg_integration is None:
            raise HTTPException(
                status_code=503, detail="telegram integration unavailable"
            )
        try:
            result = tg_integration.send_binding_menu_for_existing_user(
                body.tg_user_id,
                body.expected_emby_id,
            )
            safe_result: dict[str, Any] = {
                "status": "sent",
                "tg_user_id": body.tg_user_id,
                "emby_id": body.expected_emby_id,
            }
            message_id = result.get("message_id")
            if isinstance(message_id, int) and not isinstance(message_id, bool):
                safe_result["message_id"] = message_id
            return safe_result
        except TelegramMenuError as exc:
            if exc.code in {"binding_mismatch", "emby_verification_failed"}:
                raise HTTPException(
                    status_code=403, detail="binding verification failed"
                ) from None
            if exc.code == "binding_in_progress":
                raise HTTPException(
                    status_code=409, detail="binding operation in progress"
                ) from None
            raise HTTPException(
                status_code=502, detail="telegram menu send failed"
            ) from None

    @router.get("/115-bind/{token}", response_class=HTMLResponse)
    def binding_page(token: str, request: Request) -> HTMLResponse:
        try:
            _restore_web_session(store, gate_store, token, _client_identity(request))
            snapshot = store.snapshot(token, _client_identity(request))
        except Exception as exc:
            raise _binding_http_error(exc) from exc
        if snapshot["status"] == "bound":
            body = _page(snapshot["username"], settings).replace(
                "绑定 115 账号</h1>", "115 账号已绑定</h1>"
            )
        else:
            body = _page(snapshot["username"], settings)
        return HTMLResponse(
            body,
            headers={
                "Cache-Control": "no-store",
                "Referrer-Policy": "no-referrer",
                "Content-Security-Policy": (
                    "default-src 'self'; img-src 'self' data: http: https:; "
                    "style-src 'unsafe-inline'; script-src 'unsafe-inline'; "
                    "connect-src 'self'; frame-ancestors 'none'"
                ),
                "X-Content-Type-Options": "nosniff",
            },
        )

    @router.post(
        "/api/115-binding/qr/start",
        dependencies=[Depends(same_origin)],
    )
    def qr_start(body: QRStartRequest, request: Request) -> dict[str, Any]:
        client_ip = _client_identity(request)
        try:
            _restore_web_session(store, gate_store, body.token, client_ip)
            selected_client = _validate_qr_request(body, settings)
            session = store.get(body.token, client_ip)
            old_context = store.release_qr(body.token, client_ip)
            if old_context is not None:
                cms.cancel_qr(old_context)
            context = cms.start_qr(
                selected_client.cms_app,
                ttl_seconds=store.remaining_ttl(
                    body.token,
                    client_ip,
                ),
            )
            try:
                store.set_qr(body.token, client_ip, context)
            except Exception:
                cms.cancel_qr(context)
                raise
            return {
                "status": "pending",
                "qr_image": _qr_image(context),
                "qr_expires_in": qr_expires_in(
                    context,
                    clock=(
                        cms._clock
                        if callable(getattr(cms, "_clock", None))
                        else time.monotonic
                    ),
                ),
                "expires_in": max(
                    0, int(session.expires_at - store._clock())  # noqa: SLF001
                ),
            }
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    @router.post(
        "/api/115-binding/qr/status",
        dependencies=[Depends(same_origin)],
    )
    def qr_status(body: TokenRequest, request: Request) -> dict[str, Any]:
        client_ip = _client_identity(request)
        context: dict[str, Any] | None = None
        try:
            _restore_web_session(store, gate_store, body.token, client_ip)
            _validate_token(body.token)
            context = store.get_qr(
                body.token, client_ip, touch_rate=True
            )
            try:
                status = cms.poll_qr(context)
            except CMSTransientError:
                # Preserve the live QR and let the browser retry with backoff.
                store.update_qr(body.token, client_ip, context)
                raise
            except Exception:
                failed_current_qr = store.fail_qr(
                    body.token,
                    client_ip,
                    context,
                    "二维码状态查询失败",
                )
                if failed_current_qr:
                    cms.cancel_qr(context)
                raise
            if status["status"] == "ready":
                session = store.claim_qr_binding(
                    body.token, client_ip, context
                )
                try:
                    result = cms.complete_qr(context, session.emby_id, cid=getattr(session, "sid", None))
                    activated = activate_verified_binding(
                        cms=cms,
                        gate=account_gate,
                        gates=gate_store,
                        sessions=store,
                        token=body.token,
                        client_key=client_ip,
                        emby_id=session.emby_id,
                        emby_name=session.username,
                        original_policy=session.original_policy,
                        activation_required=session.activation_required,
                        details=result,
                    )
                except Exception as exc:
                    _best_effort_fail_binding(
                        store,
                        body.token,
                        client_ip,
                        str(exc),
                    )
                    raise
                return activated
            if status["status"] == "expired":
                if not store.fail_qr(
                    body.token,
                    client_ip,
                    context,
                    "二维码已失效",
                ):
                    raise BindingInProgress("QR binding session changed")
                cms.cancel_qr(context)
            else:
                store.update_qr(body.token, client_ip, context)
            return status
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    @router.post(
        "/api/115-binding/qr/abandon",
        dependencies=[Depends(same_origin)],
    )
    def qr_abandon(body: TokenRequest, request: Request) -> dict[str, str]:
        client_ip = _client_identity(request)
        try:
            _restore_web_session(store, gate_store, body.token, client_ip)
            _validate_token(body.token)
            context = store.release_qr(body.token, client_ip)
            if context is not None:
                cms.cancel_qr(context)
            return {"status": "ready"}
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    @router.post(
        "/api/115-binding/qr/cancel",
        dependencies=[Depends(same_origin)],
    )
    def qr_cancel(body: TokenRequest, request: Request) -> dict[str, str]:
        client_ip = _client_identity(request)
        try:
            _restore_web_session(store, gate_store, body.token, client_ip)
            _validate_token(body.token)
            context = store.cancel(body.token, client_ip)
            if context is not None:
                cms.cancel_qr(context)
            return {"status": "cancelled"}
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    @router.post(
        "/api/115-binding/cookie",
        dependencies=[Depends(same_origin)],
    )
    def cookie_binding(
        body: CookieBindingRequest, request: Request
    ) -> dict[str, Any]:
        client_ip = _client_identity(request)
        try:
            _restore_web_session(store, gate_store, body.token, client_ip)
            selected_client = _validate_cookie_request(body, settings)
            session, qr_context = store.claim_cookie_binding(
                body.token, client_ip
            )
            if qr_context is not None:
                cms.cancel_qr(qr_context)
            try:
                result = cms.bind_cookie(
                    body.cookie,
                    selected_client.cms_app,
                    session.emby_id,
                    cid=getattr(session, "sid", None),
                )
                activated = activate_verified_binding(
                    cms=cms,
                    gate=account_gate,
                    gates=gate_store,
                    sessions=store,
                    token=body.token,
                    client_key=client_ip,
                    emby_id=session.emby_id,
                    emby_name=session.username,
                    original_policy=session.original_policy,
                    activation_required=session.activation_required,
                    details=result,
                )
            except Exception as exc:
                _best_effort_fail_binding(
                    store,
                    body.token,
                    client_ip,
                    str(exc),
                    operation="cookie",
                )
                raise
            return activated
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    @router.post(
        "/api/115-binding/activate",
        dependencies=[Depends(same_origin)],
    )
    def activate(body: TokenRequest, request: Request) -> dict[str, Any]:
        client_ip = _client_identity(request)
        try:
            _restore_web_session(store, gate_store, body.token, client_ip)
            return retry_activation(
                cms=cms,
                gate=account_gate,
                gates=gate_store,
                sessions=store,
                token=body.token,
                client_key=client_ip,
            )
        except Exception as exc:
            raise _binding_http_error(exc) from exc

    return router
