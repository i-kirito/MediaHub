"""Read-only onboarding reminder scoped to each community login."""

from collections.abc import Mapping
from functools import wraps
import inspect
import json
import secrets

from fastapi import HTTPException, Request
from starlette.responses import JSONResponse


SESSION_KEY = "ep115_login_reminder"
ROUTE = "/api/user/115-binding/login-reminder"


def community_user_id(request):
    user = request.session.get("req_user")
    if not isinstance(user, Mapping):
        return ""
    return str(user.get("Id") or user.get("id") or "").strip()


def _record_login(original, args, kwargs, result):
    payload = result
    if not isinstance(payload, Mapping):
        try:
            payload = json.loads(result.body)
        except (AttributeError, ValueError, TypeError):
            return result
    if not isinstance(payload, Mapping) or payload.get("status") != "success":
        return result
    bound = inspect.signature(original).bind_partial(*args, **kwargs)
    request = bound.arguments.get("request")
    if request is not None:
        user_id = community_user_id(request)
        if user_id:
            request.session[SESSION_KEY] = {
                "user_id": user_id,
                "id": secrets.token_hex(16),
            }
    return result


def _wrap_login(original):
    if inspect.iscoroutinefunction(original):
        @wraps(original)
        async def wrapped(*args, **kwargs):
            result = await original(*args, **kwargs)
            return _record_login(original, args, kwargs, result)
    else:
        @wraps(original)
        def wrapped(*args, **kwargs):
            result = original(*args, **kwargs)
            return _record_login(original, args, kwargs, result)
    return wrapped


def install_community_login_reminder(app, gate_store):
    if getattr(app.state, "ep115_login_reminder_installed", False):
        return
    paths = {"/api/requests/auth", "/api/requests/register"}
    found = set()
    for route in app.routes:
        if getattr(route, "path", None) in paths and "POST" in route.methods:
            route.endpoint = route.dependant.call = _wrap_login(route.dependant.call)
            found.add(route.path)
    if found != paths:
        raise RuntimeError("Community login/register routes missing")

    def login_reminder(request: Request):
        user_id = community_user_id(request)
        if not user_id:
            raise HTTPException(status_code=401, detail="请先登录用户社区")
        try:
            record = gate_store.get_by_emby_id(user_id)
        except Exception as exc:
            raise HTTPException(status_code=503, detail="绑定提醒状态暂不可用") from exc
        # Match exactly the user-management badge. Legacy unbound users,
        # activated users and other onboarding states are not included.
        required = record is not None and record.state == "disabled_pending_bind"
        payload = {"required": required, "user_id": user_id}
        if required:
            login = request.session.get(SESSION_KEY)
            if not isinstance(login, Mapping) or login.get("user_id") != user_id or not login.get("id"):
                login = {"user_id": user_id, "id": secrets.token_hex(16)}
                request.session[SESSION_KEY] = login
            payload["reminder_id"] = login["id"]
        return JSONResponse(payload, headers={"Cache-Control": "private, no-store", "Vary": "Cookie"})

    app.add_api_route(ROUTE, login_reminder, methods=["GET"], include_in_schema=False)
    app.state.ep115_login_reminder_installed = True
