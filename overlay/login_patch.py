"""Allow passwordless Emby users to sign into the user-community portal.

The vendor ``request_system_login`` implementation intentionally rejects any
account with ``HasPassword=false``.  The public login UI advertises empty
passwords as supported, so this overlay restores that path without changing
password-protected accounts.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import date
from functools import wraps
from typing import Any, Callable

logger = logging.getLogger(__name__)
DisabledLoginAllowed = Callable[[str], bool]


def _cfg_get(key: str, default: Any = None) -> Any:
    candidates: list[Any] = []
    try:
        from app.routers import media_request as mr

        candidates.append(getattr(mr, "cfg", None))
    except Exception:
        pass
    try:
        from app.core import config as cfg_mod

        candidates.append(getattr(cfg_mod, "cfg", None))
    except Exception:
        pass

    for cfg in candidates:
        if cfg is None:
            continue
        # Vendor ConfigManager exposes .get / __getitem__.
        getter = getattr(cfg, "get", None)
        if callable(getter):
            try:
                value = getter(key, default)
                if value is not None or default is None:
                    return value
            except TypeError:
                try:
                    value = getter(key)
                    return default if value is None else value
                except Exception:
                    pass
            except Exception:
                pass
        try:
            value = cfg[key]  # type: ignore[index]
            return default if value is None else value
        except Exception:
            pass
        if callable(cfg):
            try:
                return cfg(key)
            except Exception:
                continue
        if isinstance(cfg, Mapping):
            return cfg.get(key, default)
    return default


def _as_mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _user_list_payload(payload: Any) -> list[Mapping[str, Any]]:
    if isinstance(payload, Mapping):
        items = payload.get("Items", payload.get("items", payload.get("Users")))
        if isinstance(items, list):
            return [item for item in items if isinstance(item, Mapping)]
        return []
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, Mapping)]
    return []


def _match_user(users: list[Mapping[str, Any]], username: str) -> Mapping[str, Any] | None:
    needle = str(username or "").strip().lower()
    if not needle:
        return None
    for user in users:
        name = str(user.get("Name") or user.get("name") or "").strip().lower()
        if name == needle:
            return user
    return None


def _is_expired(expire_date: Any) -> bool:
    if not expire_date:
        return False
    try:
        return date.fromisoformat(str(expire_date)) < date.today()
    except Exception:
        return False


def _meta_for_user(user_id: str) -> tuple[Any, Any]:
    try:
        from app.routers.media_request import SYSTEM_DB_PATH, get_db_connection
    except Exception:
        return 0, None
    conn = None
    try:
        conn = get_db_connection(SYSTEM_DB_PATH)
        cur = conn.cursor()
        cur.execute(
            "SELECT admin_disabled, expire_date FROM users_meta WHERE user_id = ?",
            (user_id,),
        )
        row = cur.fetchone()
        if not row:
            return 0, None
        return row[0], row[1]
    except Exception as exc:
        logger.error("[EP115-LOGIN] meta_lookup_failed: %s", exc)
        return 0, None
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def _fail(
    *,
    client_ip: str,
    username: str,
    record_login_fail: Callable[..., Any] | None,
    get_login_delay: Callable[..., Any] | None,
    ip_user_max_fails: int,
    message: str = "登录失败",
) -> dict[str, Any]:
    remaining = -1
    if callable(record_login_fail):
        try:
            remaining = record_login_fail(client_ip, username)
        except Exception:
            remaining = -1
    if callable(get_login_delay) and isinstance(remaining, int) and remaining >= 0:
        try:
            delay = get_login_delay(ip_user_max_fails - remaining)
            if isinstance(delay, (int, float)) and delay > 0:
                import time as _time

                _time.sleep(float(delay))
        except Exception:
            pass
    return {"status": "error", "message": message}


def _disabled_response() -> dict[str, Any]:
    return {
        "status": "error",
        "message": "您的账号已被禁用，如需启用请联系管理员",
        "disabled": True,
    }


def _disabled_login_allowed(
    user_id: str,
    callback: DisabledLoginAllowed | None,
) -> bool:
    if not callable(callback):
        return False
    try:
        return bool(callback(user_id))
    except Exception:
        return False


def passwordless_community_login(
    data: Any,
    request: Any,
    *,
    media_api: Any,
    get_client_ip: Callable[[Any], str],
    check_login_locked: Callable[[str, str], tuple[bool, int, Any]],
    record_login_fail: Callable[[str, str], int],
    clear_login_fail: Callable[[str, str], Any],
    get_login_delay: Callable[[int], Any] | None = None,
    ip_user_max_fails: int = 5,
    cfg_get: Callable[[str], Any] | None = None,
    disabled_login_allowed: DisabledLoginAllowed | None = None,
) -> dict[str, Any] | None:
    """Handle passwordless login and preflight disabled password accounts.

    Returns ``None`` when the request should continue through the vendor login
    implementation.  Password-protected accounts remain vendor-authenticated,
    but gate-ineligible disabled accounts are rejected before the vendor can
    temporarily enable them.
    """

    username = str(getattr(data, "username", "") or "").strip()
    password = getattr(data, "password", "")
    password_text = "" if password is None else str(password)
    if not username:
        return None
    is_passwordless_request = password_text == ""

    client_ip = str(get_client_ip(request) or "")
    if is_passwordless_request:
        is_locked, remaining, _reason = check_login_locked(client_ip, username)
        if is_locked:
            minutes = max(1, int(remaining or 0) // 60 + 1)
            return {
                "status": "error",
                "message": f"登录失败次数过多，请 {minutes} 分钟后再试",
            }

        server = getattr(request, "scope", {}).get("server", ("", 0))
        server_port = (
            server[1]
            if isinstance(server, (list, tuple)) and len(server) > 1
            else 0
        )
        if server_port == 10307:
            return {"status": "error", "message": "请从用户社区端口(10308)登录"}

        getter = cfg_get or (lambda key: _cfg_get(key))
        host = getter("emby_host")
        if not host:
            return {"status": "error", "message": "未配置 Emby 服务器"}

    try:
        users_res = media_api.get("/Users", timeout=5)
    except Exception as exc:
        logger.error("[EP115-LOGIN] list_users_failed: %s", exc)
        if not is_passwordless_request:
            return None
        return _fail(
            client_ip=client_ip,
            username=username,
            record_login_fail=record_login_fail,
            get_login_delay=get_login_delay,
            ip_user_max_fails=ip_user_max_fails,
        )
    if getattr(users_res, "status_code", 500) != 200:
        if not is_passwordless_request:
            return None
        return _fail(
            client_ip=client_ip,
            username=username,
            record_login_fail=record_login_fail,
            get_login_delay=get_login_delay,
            ip_user_max_fails=ip_user_max_fails,
        )
    try:
        users = _user_list_payload(users_res.json())
    except Exception as exc:
        logger.error("[EP115-LOGIN] list_users_parse_failed: %s", exc)
        if not is_passwordless_request:
            return None
        return _fail(
            client_ip=client_ip,
            username=username,
            record_login_fail=record_login_fail,
            get_login_delay=get_login_delay,
            ip_user_max_fails=ip_user_max_fails,
        )

    matched = _match_user(users, username)
    if matched is None:
        if not is_passwordless_request:
            return None
        return _fail(
            client_ip=client_ip,
            username=username,
            record_login_fail=record_login_fail,
            get_login_delay=get_login_delay,
            ip_user_max_fails=ip_user_max_fails,
        )

    user_id = str(matched.get("Id") or matched.get("id") or "")
    user_name = str(matched.get("Name") or matched.get("name") or username)
    has_password = bool(matched.get("HasPassword", matched.get("has_password", False)))
    policy = _as_mapping(matched.get("Policy", matched.get("policy")))
    is_emby_disabled = bool(policy.get("IsDisabled", policy.get("is_disabled", False)))
    if not user_id:
        if not is_passwordless_request:
            return None
        return _fail(
            client_ip=client_ip,
            username=username,
            record_login_fail=record_login_fail,
            get_login_delay=get_login_delay,
            ip_user_max_fails=ip_user_max_fails,
        )

    if has_password:
        # Password authentication remains vendor-owned, but every disabled
        # password account must pass the repair eligibility preflight first.
        if not is_emby_disabled:
            return None
        admin_disabled, expire_date = _meta_for_user(user_id)
        if admin_disabled == 1 or _is_expired(expire_date):
            return _disabled_response()
        if not _disabled_login_allowed(user_id, disabled_login_allowed):
            return _disabled_response()
        return None

    if not is_passwordless_request:
        # A password submitted for a passwordless/unknown account remains
        # entirely vendor-owned.
        return None

    admin_disabled, expire_date = _meta_for_user(user_id)
    if admin_disabled == 1:
        return _disabled_response()
    if is_emby_disabled:
        if not _disabled_login_allowed(user_id, disabled_login_allowed):
            return _disabled_response()

    expired = _is_expired(expire_date)
    try:
        clear_login_fail(client_ip, username)
    except Exception:
        pass

    session = getattr(request, "session", None)
    if session is not None:
        try:
            session.clear()
        except Exception:
            pass
        try:
            regenerate = getattr(session, "regenerate_id", None)
            if callable(regenerate):
                regenerate()
        except Exception:
            pass
        session["req_user"] = {
            "Id": user_id,
            "Name": user_name,
            "expired": expired,
        }

    logger.info(
        "[EP115-LOGIN] passwordless_login_ok user=%s id=%s expired=%s",
        user_name,
        user_id,
        expired,
    )
    if expired:
        return {
            "status": "success",
            "expired": True,
            "message": f"您的账号已于 {expire_date} 过期，请及时续费",
        }
    return {"status": "success"}


def install_passwordless_login_patch(
    *,
    disabled_login_allowed: DisabledLoginAllowed | None = None,
) -> bool:
    """Replace the vendor community-login endpoint with a compatible wrapper."""

    try:
        from app.main import app
        from app.routers import media_request
    except Exception as exc:
        logger.warning("[EP115-LOGIN] import_failed: %s", exc)
        return False

    current = getattr(media_request, "request_system_login", None)
    if current is None:
        logger.warning("[EP115-LOGIN] vendor_login_missing")
        return False
    if getattr(current, "__ep115_passwordless_wrapped__", False):
        current.__ep115_disabled_login_allowed__ = disabled_login_allowed
        return True

    media_api = getattr(media_request, "media_api", None)
    if media_api is None:
        try:
            from app.core.media_adapter import media_api as shared_media_api

            media_api = shared_media_api
        except Exception:
            media_api = None
    if media_api is None:
        logger.warning("[EP115-LOGIN] media_api_missing")
        return False

    get_client_ip = getattr(media_request, "get_client_ip", None)
    check_login_locked = getattr(media_request, "check_login_locked", None)
    record_login_fail = getattr(media_request, "record_login_fail", None)
    clear_login_fail = getattr(media_request, "clear_login_fail", None)
    get_login_delay = getattr(media_request, "_get_login_delay", None)
    ip_user_max_fails = int(getattr(media_request, "IP_USER_MAX_FAILS", 5) or 5)
    if not all(
        callable(fn)
        for fn in (get_client_ip, check_login_locked, record_login_fail, clear_login_fail)
    ):
        logger.warning("[EP115-LOGIN] vendor_helpers_missing")
        return False

    @wraps(current)
    def wrapped(data: Any, request: Any, *args: Any, **kwargs: Any) -> Any:
        try:
            patched = passwordless_community_login(
                data,
                request,
                media_api=media_api,
                get_client_ip=get_client_ip,
                check_login_locked=check_login_locked,
                record_login_fail=record_login_fail,
                clear_login_fail=clear_login_fail,
                get_login_delay=get_login_delay if callable(get_login_delay) else None,
                ip_user_max_fails=ip_user_max_fails,
                cfg_get=_cfg_get,
                disabled_login_allowed=getattr(
                    wrapped,
                    "__ep115_disabled_login_allowed__",
                    None,
                ),
            )
        except Exception as exc:
            logger.error("[EP115-LOGIN] patch_failed: %s", exc)
            patched = None
        if patched is not None:
            return patched
        return current(data, request, *args, **kwargs)

    wrapped.__ep115_passwordless_wrapped__ = True
    wrapped.__ep115_disabled_login_allowed__ = disabled_login_allowed
    media_request.request_system_login = wrapped

    replaced = 0
    for route in getattr(app, "routes", ()):
        path = getattr(route, "path", None)
        endpoint = getattr(route, "endpoint", None)
        methods = getattr(route, "methods", None) or set()
        is_auth_route = path == "/api/requests/auth" and (
            not methods or "POST" in methods
        )
        is_same_endpoint = endpoint is current
        is_login_name = getattr(endpoint, "__name__", "") == "request_system_login"
        if not (is_auth_route or is_same_endpoint or is_login_name):
            continue
        route.endpoint = wrapped
        dependant = getattr(route, "dependant", None)
        if dependant is not None:
            dependant.call = wrapped
        replaced += 1

    logger.warning(
        "[EP115-LOGIN] passwordless_patch_installed routes=%s wrapped=%s",
        replaced,
        getattr(media_request.request_system_login, "__ep115_passwordless_wrapped__", False),
    )
    return True


def ensure_passwordless_login_patch(
    app: Any | None = None,
    *,
    disabled_login_allowed: DisabledLoginAllowed | None = None,
) -> bool:
    """Install now and register a startup hook so worker boot always rebinds."""

    ok = install_passwordless_login_patch(
        disabled_login_allowed=disabled_login_allowed
    )
    try:
        from app.main import app as main_app
    except Exception:
        main_app = None
    target = app or main_app
    if target is None:
        return ok

    if getattr(target.state, "ep115_passwordless_login_hooked", False):
        return ok

    @target.on_event("startup")
    async def _ep115_passwordless_login_startup() -> None:
        installed = install_passwordless_login_patch(
            disabled_login_allowed=disabled_login_allowed
        )
        target.state.ep115_passwordless_login = (
            "installed" if installed else "failed"
        )
        logger.warning(
            "[EP115-LOGIN] startup_hook status=%s",
            target.state.ep115_passwordless_login,
        )

    target.state.ep115_passwordless_login_hooked = True
    target.state.ep115_passwordless_login = "installed" if ok else "failed"
    return ok


__all__ = [
    "ensure_passwordless_login_patch",
    "install_passwordless_login_patch",
    "passwordless_community_login",
]
