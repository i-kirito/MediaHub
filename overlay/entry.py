from __future__ import annotations

from .starlette_compat import install as _install_starlette_compat

_install_starlette_compat()

import hashlib
import inspect
import json
import logging
import secrets
import threading
import time
from collections.abc import Mapping
from copy import deepcopy
from functools import wraps
from typing import Any
from urllib.parse import quote

from fastapi import Request
from fastapi.responses import JSONResponse

from .library_notify_runtime_patch import install_library_notify_runtime_patch
from .gap_movie_collection_source_patch import install_gap_movie_collection_source_patch

# Patch the bytecode-only notification daemon before ``app.main`` starts it in
# the FastAPI lifespan handler.
install_library_notify_runtime_patch()
install_gap_movie_collection_source_patch()

from app.core.audit_logger import log_audit
from app.core.deps import require_admin, require_login
from .download_center_compat import install_download_center_compat
from .download_center_gap_bridge import install_download_center_gap_bridge
from .download_center_fake_seed_patch import install_download_center_fake_seed_patch
from .official_gap_adapter import install_before_main as install_official_gaps_before_main
install_official_gaps_before_main()
from .private_pro_free_patch import install_before_main as install_private_pro_before_main
install_private_pro_before_main()

from app.main import app
from .remove_user_operations_patch import install as install_remove_user_operations
install_remove_user_operations(app)
from .user_access_group_patch import install as install_user_access_group
install_user_access_group()
from .private_pro_free_patch import install_after_main as install_private_pro_after_main
install_private_pro_after_main(app)
from .mediahub_branding_patch import install as install_mediahub_branding
install_mediahub_branding()
from .pwa_cache_reset_patch import install as install_pwa_cache_reset
install_pwa_cache_reset(app)
from .session_restart_persistence import install as install_session_restart_persistence
install_session_restart_persistence(app)
from .official_runtime_compat import install_official_runtime_compat
install_official_runtime_compat()
install_download_center_compat(app)
install_download_center_gap_bridge(app)
install_download_center_fake_seed_patch(app)
from app.routers import views
from app.routers import stats as stats_router
from .emby_links_patch import install_emby_links_patch
install_emby_links_patch(views)
from app.routers.users import get_emby_users_cached

from .cms_client import CMSClient
from .community_access import (
    account_can_be_enabled,
    gate_allows_disabled_binding,
)
from .config import Settings
from .control_routes import build_admin_router, build_user_router
from .account_gate import AccountGateError, EmbyAccountGate
from .gate_store import GateStore, GateStoreError
from .gate_reconciler import install_gate_reconciler
from .routes import build_router
from .sessions import BindingSessionStore
from .tg_integration import (
    install_tg_integration,
    install_tg_registration_blocker,
)
from .login_patch import ensure_passwordless_login_patch
from .password_patch import ensure_password_patch
from .library_settings_patch import install_library_settings_patch
from .user_config_patch import install_user_config_patch
from .portal_poster_patch import install_portal_poster_patch
from .portal_service_worker_patch import install_portal_service_worker_patch
from .portal_routes_patch import install_portal_routes_patch
from .refiner_native import install_refiner_native
from .user_bot_proxy_patch import install_user_bot_proxy_patch
from .dashboard_speed_patch import install_dashboard_speed_patch
from .calendar_fix_patch import install_calendar_fix_patch
from .quality_speed_patch import install_quality_speed_patch
from .system_monitor_patch import install_system_monitor_patch
from .readonly_subaccount_patch import install_readonly_subaccount_patch
from .image_proxy_speed_patch import install_image_proxy_speed_patch
from .notification_fix_patch import install_notification_fix_patch
from .library_block_notify_patch import install_library_block_notify_patch
from .notify_name_patch import install_notify_name_patch
from .notify_transfer_template_patch import install_notify_transfer_template_patch
from .playback_library_filter_patch import install_playback_library_filter_patch
from .ping_speed_patch import install_ping_speed_patch
from .hdhive_cms_plugin_patch import install_hdhive_cms_plugin_patch
from .hdhive_relay_cms_patch import install_hdhive_cms_relay_patch
from .hdhive_oauth_callback_patch import install_hdhive_oauth_callback_patch
from .view_report_user_map_patch import install_view_report_user_map_patch
from .poster_rank_alignment_patch import install_report_poster_rank_alignment
from .hdhive_request_link_patch import install_hdhive_request_link_patch
from .webhook_log_limit_patch import install_webhook_log_limit_patch
from .hdhive_request_sync_patch import install_hdhive_request_sync_patch
from .transfer_notification_patch import install_transfer_notification_patch
from .transfer_settings_patch import install_transfer_settings_patch
from .refiner_official_hdhive_patch import install_refiner_official_hdhive_patch
from .request_poster_proxy import install_request_poster_proxy
from .request_auto_volume_priority_patch import install_request_auto_volume_priority_patch
from .request_auto_bdmv_guard import install_request_auto_bdmv_guard
from .request_auto_hdhive_season_patch import install_request_auto_hdhive_season_patch
from .request_auto_admin_notify_patch import install_request_auto_admin_notify_patch
from .request_overdue_auto_retry import install_request_overdue_auto_retry
from .request_quick_import_patch import install_request_quick_import
from .request_admin_hdhive_files_patch import install_request_admin_hdhive_files_patch
from .request_page_size_patch import install_request_page_size_patch
from .request_admin_emby_link_patch import install_request_admin_emby_link_patch
from .request_admin_links_swap_patch import install_request_admin_links_swap_patch
from .request_admin_auto_status_patch import install_request_admin_auto_status_patch
from .request_admin_emby_refresh_patch import install_request_admin_emby_refresh_patch
from .request_admin_manual_push_mp_patch import install_request_admin_manual_push_mp_patch
from .request_admin_row_key_patch import install_request_admin_row_key_patch
from .download_search_patch import install_download_search_patch
# RE0插件导入移到调用处以避免循环导入
from .route_hygiene import install_route_hygiene
from .ui_integration import install_ui_integration, register_ui_asset_routes
from .admin_notification import notify_admin_registration


logger = logging.getLogger(__name__)
settings = Settings.from_env()
binding_sessions = BindingSessionStore(
    ttl_seconds=settings.session_ttl_seconds,
    rate_window_seconds=settings.rate_limit_window_seconds,
    rate_max_requests=settings.rate_limit_max_requests,
)
cms_client = CMSClient(settings)
account_gate = EmbyAccountGate(views.media_api)
try:
    gate_store = GateStore(settings.gate_db_path)
except GateStoreError:
    # A missing durable store is a fail-closed deployment condition.  Keep the
    # app importable for health checks, but registration will not be accepted.
    gate_store = None

_REGISTER_CAPTURE_LOCK = threading.RLock()
from .playback_binding_gate import install_playback_gate
from .login_patch import _cfg_get as _playback_cfg_get
if gate_store is not None:
    playback_binding_gate = install_playback_gate(
        app, gate_store, account_gate,
        lambda: _playback_cfg_get("emby_host"),
    )
_GATE_PREFLIGHT_ID = "ep115-web-preflight"


def _response_payload(response: Any) -> dict[str, Any] | None:
    if isinstance(response, Mapping):
        return dict(response)
    body = getattr(response, "body", None)
    if isinstance(body, bytes):
        try:
            payload = json.loads(body)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        return dict(payload) if isinstance(payload, Mapping) else None
    if hasattr(response, "model_dump"):
        payload = response.model_dump()
        return dict(payload) if isinstance(payload, Mapping) else None
    return None


def _register_context(
    args: tuple[Any, ...], kwargs: dict[str, Any]
) -> tuple[Request | None, str | None]:
    request = kwargs.get("request")
    safe_name = kwargs.get("safe_name")
    if request is None:
        request = next((arg for arg in args if isinstance(arg, Request)), None)
    if safe_name is None and len(args) >= 3:
        safe_name = args[2]
    return (
        request if isinstance(request, Request) else None,
        str(safe_name) if safe_name is not None else None,
    )


def _safe_ref(value: Any) -> str:
    raw = str(value or "")
    if not raw:
        return "none"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:12]


def _registration_log(
    level: int,
    event: str,
    *,
    request_id: str,
    safe_name: str | None,
    client_ip: str | None,
    reason: str,
    emby_id: str | None = None,
) -> None:
    record = {
        "event": event,
        "request_id": request_id,
        "reason": reason,
        "user_ref": _safe_ref(safe_name),
        "client_ref": _safe_ref(client_ip),
    }
    if emby_id:
        record["emby_ref"] = _safe_ref(emby_id)
    logger.log(
        level,
        "[EP115-WEB-GATE] %s",
        json.dumps(record, ensure_ascii=True, sort_keys=True),
    )


def _registration_error(message: str) -> JSONResponse:
    return JSONResponse(
        {"status": "error", "message": message},
        headers={"Cache-Control": "no-store"},
    )


def _notify_admin_web_registration_success(
    *,
    username: str,
    emby_id: str,
    request_id: str,
) -> bool:
    """Send a best-effort admin notice without affecting registration."""

    try:
        # Resolve the administrator bot explicitly at the event boundary.  A
        # plain ``notify_admin_registration(...)`` call can fall back to a
        # freshly imported service module, which is not guaranteed to carry
        # the same proxy/config object that the running app uses.
        from app.services import bot_service as admin_bot_module

        delivered = bool(
            notify_admin_registration(
                channel="web",
                username=username,
                emby_id=emby_id,
                request_id=request_id,
                module=admin_bot_module,
            )
        )
    except Exception as exc:
        logger.warning(
            "[EP115-WEB-GATE] registration_admin_notify_failed error=%s",
            type(exc).__name__,
        )
        return False
    if not delivered:
        logger.warning("[EP115-WEB-GATE] registration_admin_notify_not_delivered")
    return delivered


def _media_get(path: str, *, timeout: int = 5) -> Any:
    try:
        return views.media_api.get(path, timeout=timeout)
    except TypeError:
        return views.media_api.get(path)


def _media_delete(path: str, *, timeout: int = 5) -> Any:
    try:
        return views.media_api.delete(path, timeout=timeout)
    except TypeError:
        return views.media_api.delete(path)


def _emby_user_snapshot() -> dict[str, str]:
    try:
        response = _media_get("/Users")
    except Exception as exc:
        raise AccountGateError("Emby 用户列表读取失败") from exc
    if getattr(response, "status_code", 500) != 200:
        raise AccountGateError("Emby 用户列表读取失败")
    try:
        payload = response.json()
    except Exception as exc:
        raise AccountGateError("Emby 用户列表响应无效") from exc
    if isinstance(payload, Mapping):
        payload = payload.get("Items", payload.get("items", []))
    if not isinstance(payload, list):
        raise AccountGateError("Emby 用户列表响应无效")

    users: dict[str, str] = {}
    for item in payload:
        if not isinstance(item, Mapping):
            continue
        user_id = str(item.get("Id", item.get("id")) or "").strip()
        username = str(item.get("Name", item.get("name")) or "").strip()
        if user_id and username:
            users[user_id] = username
    return users


def _emby_user_id(safe_name: str) -> str | None:
    try:
        snapshot = _emby_user_snapshot()
    except AccountGateError:
        return None
    matches = [
        user_id for user_id, username in snapshot.items() if username == safe_name
    ]
    return matches[0] if len(matches) == 1 else None


class _RegistrationMediaApiCapture:
    """Pin and lock the exact new user while vendor registration is running."""

    def __init__(
        self,
        target: Any,
        expected_name: str,
        gate: EmbyAccountGate,
    ) -> None:
        self._target = target
        self._expected_name = expected_name
        self._gate = gate
        self.created_id: str | None = None
        self.created_name: str | None = None
        self.original_policy: dict[str, Any] | None = None
        self.create_attempted = False
        self.create_accepted = False
        self.create_outcome_unknown = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)

    def post(self, path: str, *args: Any, **kwargs: Any) -> Any:
        body = kwargs.get("json")
        requested_name = (
            str(body.get("Name") or "").strip()
            if isinstance(body, Mapping)
            else ""
        )
        if path == "/Users/New" and requested_name == self._expected_name:
            self.create_attempted = True
        if (
            self.created_id
            and path == f"/Users/{quote(self.created_id, safe='')}/Policy"
            and isinstance(body, Mapping)
        ):
            intended_policy = deepcopy(dict(body))
            forced_policy = deepcopy(intended_policy)
            forced_policy["IsDisabled"] = True
            call_kwargs = dict(kwargs)
            call_kwargs["json"] = forced_policy
            response = self._target.post(path, *args, **call_kwargs)
            self.original_policy = intended_policy
            return response

        try:
            response = self._target.post(path, *args, **kwargs)
        except Exception:
            if path == "/Users/New" and requested_name == self._expected_name:
                self.create_outcome_unknown = True
            raise
        if (
            path == "/Users/New"
            and requested_name == self._expected_name
            and getattr(response, "status_code", 500) in {200, 201}
        ):
            self.create_accepted = True
            try:
                payload = response.json()
            except Exception:
                payload = None
            if isinstance(payload, Mapping):
                created_id = str(
                    payload.get("Id", payload.get("id")) or ""
                ).strip()
                if created_id:
                    self.created_id = created_id
                    self.created_name = requested_name
                    self.original_policy = self._gate.disable_new_user(
                        created_id,
                        requested_name,
                    )
        return response


def _base_media_api(media_api: Any) -> Any:
    seen: set[int] = set()
    while isinstance(media_api, _RegistrationMediaApiCapture):
        marker = id(media_api)
        if marker in seen:
            return None
        seen.add(marker)
        media_api = media_api._target
    return media_api


def _vendor_media_api(current: Any) -> Any | None:
    namespace = getattr(current, "__globals__", None)
    if not isinstance(namespace, dict):
        return None
    media_api = _base_media_api(namespace.get("media_api"))
    if media_api is None or not callable(getattr(media_api, "post", None)):
        return None
    return media_api


def _call_vendor_registration(
    current: Any,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    capture: _RegistrationMediaApiCapture,
) -> Any:
    namespace = current.__globals__
    with _REGISTER_CAPTURE_LOCK:
        previous = namespace.get("media_api")
        if _base_media_api(previous) is not capture._target:
            raise RuntimeError("vendor media adapter changed")
        namespace["media_api"] = capture
        try:
            return current(*args, **kwargs)
        finally:
            namespace["media_api"] = previous


def _resolve_created_user(
    capture: _RegistrationMediaApiCapture,
    before_users: Mapping[str, str],
    safe_name: str,
) -> str | None:
    if (
        capture.created_id
        and capture.created_name == safe_name
        and capture.created_id not in before_users
    ):
        return capture.created_id
    if not (capture.create_accepted or capture.create_outcome_unknown):
        return None
    try:
        after_users = _emby_user_snapshot()
    except Exception:
        return None
    matches = [
        user_id
        for user_id, username in after_users.items()
        if username == safe_name and user_id not in before_users
    ]
    return matches[0] if len(matches) == 1 else None


def _user_state(user_id: str, expected_name: str) -> str:
    try:
        response = _media_get(f"/Users/{quote(user_id, safe='')}")
    except Exception:
        return "unknown"
    status_code = getattr(response, "status_code", 500)
    if status_code == 404:
        return "missing"
    if status_code != 200:
        return "unknown"
    try:
        payload = response.json()
    except Exception:
        return "unknown"
    if not isinstance(payload, Mapping):
        return "unknown"
    actual_id = str(payload.get("Id", payload.get("id")) or "")
    actual_name = str(payload.get("Name", payload.get("name")) or "").strip()
    if actual_id != user_id or actual_name != expected_name:
        return "identity_mismatch"
    policy = payload.get("Policy", payload.get("policy"))
    if not isinstance(policy, Mapping):
        return "unknown"
    return "disabled" if policy.get("IsDisabled") is True else "enabled"


def _user_absent(user_id: str, expected_name: str) -> bool:
    state = _user_state(user_id, expected_name)
    if state == "missing":
        return True
    if state in {"disabled", "enabled", "identity_mismatch"}:
        return False
    try:
        return user_id not in _emby_user_snapshot()
    except Exception:
        return False


def _delete_created_user(
    user_id: str,
    expected_name: str,
    before_users: Mapping[str, str],
    *,
    identity_pinned: bool = False,
) -> bool:
    if user_id in before_users:
        return False
    state = _user_state(user_id, expected_name)
    if state == "missing":
        return True
    if state == "identity_mismatch":
        return False
    if state == "unknown":
        try:
            snapshot = _emby_user_snapshot()
        except Exception:
            if not identity_pinned:
                return False
        else:
            if user_id not in snapshot:
                return True
            if snapshot[user_id] != expected_name:
                return False
    try:
        response = _media_delete(f"/Users/{quote(user_id, safe='')}")
    except Exception:
        return False
    if getattr(response, "status_code", 500) not in {200, 204, 404}:
        return False
    if getattr(response, "status_code", 500) == 404:
        return True
    confirmation_unknown = True
    for _ in range(2):
        state = _user_state(user_id, expected_name)
        if state == "missing":
            return True
        if state != "unknown":
            confirmation_unknown = False
        time.sleep(0.05)
    return confirmation_unknown


def _close_created_user(
    user_id: str,
    expected_name: str,
    before_users: Mapping[str, str],
) -> str:
    if user_id in before_users:
        return "identity_rejected"
    if _user_state(user_id, expected_name) == "disabled":
        return "disabled"
    try:
        account_gate.disable_new_user(user_id, expected_name)
    except Exception:
        pass
    if _user_state(user_id, expected_name) == "disabled":
        return "disabled"
    if _delete_created_user(
        user_id,
        expected_name,
        before_users,
        identity_pinned=True,
    ):
        return "deleted"
    return "unconfirmed"


def _gate_store_ready() -> bool:
    if gate_store is None:
        return False
    try:
        gate_store.get_by_emby_id(_GATE_PREFLIGHT_ID)
    except Exception:
        return False
    return callable(getattr(gate_store, "create_pending", None))


def _discard_gate_record(user_id: str) -> None:
    if gate_store is None or not callable(getattr(gate_store, "delete", None)):
        return
    try:
        gate_store.delete(user_id)
    except Exception:
        pass


def _post_creation_error(outcome: str) -> JSONResponse:
    if outcome == "deleted":
        return _registration_error("注册初始化失败，账号已回滚，请重试")
    if outcome == "disabled":
        return _registration_error(
            "账号已安全锁定，但绑定初始化失败，请联系管理员"
        )
    return _registration_error("注册状态异常，请联系管理员")


def _actor_value(actor: Any, name: str) -> str:
    value = getattr(actor, name, None)
    if value is None and isinstance(actor, Mapping):
        value = actor.get(name)
    return str(value) if value is not None else ""


def _gate_allows_disabled_binding(user_id: str) -> bool:
    """Allow gate-managed disabled users to repair their 115 binding."""

    return gate_allows_disabled_binding(gate_store, user_id)


def _account_can_be_enabled(user_id: str) -> bool:
    """Block automatic enablement for admin-disabled or expired accounts."""

    return account_can_be_enabled(user_id)


def _resolve_emby_user(user_id: str) -> dict[str, Any] | None:
    """Resolve one exact Emby user for 115 binding control paths.

    Newly registered accounts are intentionally disabled until 115 binding
    activates them. Those pending-gate users must still resolve so status,
    session, QR and Cookie endpoints can finish activation.
    """

    if not isinstance(user_id, str) or not user_id:
        return None
    try:
        response = views.media_api.get(f"/Users/{quote(user_id, safe='')}")
        if getattr(response, "status_code", 500) != 200:
            return None
        payload = response.json()
    except Exception:
        return None
    if not isinstance(payload, Mapping):
        return None
    actual_id = payload.get("Id", payload.get("id"))
    username = payload.get("Name", payload.get("name"))
    policy = payload.get("Policy", payload.get("policy"))
    policy = policy if isinstance(policy, Mapping) else {}
    disabled = bool(
        policy.get("IsDisabled", policy.get("is_disabled", False))
    )
    if str(actual_id or "") != user_id or not str(username or "").strip():
        return None
    if disabled and not _gate_allows_disabled_binding(user_id):
        return None
    return dict(payload)


def _list_emby_users() -> list[Mapping[str, Any]]:
    """Use the vendor user cache for the admin selector."""

    payload = get_emby_users_cached()
    if isinstance(payload, Mapping):
        payload = payload.get("Items", payload.get("items", []))
    if not isinstance(payload, list):
        return []
    return [item for item in payload if isinstance(item, Mapping)]


def _audit_adapter(
    *,
    action: str,
    actor: Any,
    target: Mapping[str, str] | None,
    request: Request,
    status: str,
    details: Mapping[str, Any] | None = None,
) -> None:
    """Forward only allowlisted non-secret fields to the vendor audit log."""

    actor_id = _actor_value(actor, "user_id") or _actor_value(actor, "id")
    actor_name = (
        _actor_value(actor, "username")
        or _actor_value(actor, "user_name")
        or _actor_value(actor, "name")
    )
    target_id = str((target or {}).get("id") or "")
    safe_details = {
        key: value
        for key, value in dict(details or {}).items()
        if key in {"mode", "client_id", "verified", "request_id"}
    }
    try:
        log_audit(
            action,
            user_id=actor_id or None,
            user_name=actor_name or None,
            resource_type="emby_user",
            resource_id=target_id or None,
            ip_address=request.client.host if request.client else None,
            user_agent=request.headers.get("user-agent"),
            details=safe_details,
            status=status,
        )
    except Exception:
        logger.warning("[EP115] audit_failed")


def _install_register_wrapper() -> None:
    current = views._do_register
    if getattr(current, "__emby_pulse_115_wrapped__", False):
        return

    @wraps(current)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        request_id = secrets.token_hex(8)
        request, safe_name = _register_context(args, kwargs)
        client_ip = (
            str(request.client.host or "").strip()
            if request is not None and request.client is not None
            else ""
        )
        if (
            request is None
            or request.client is None
            or not client_ip
            or not safe_name
            or safe_name != safe_name.strip()
        ):
            _registration_log(
                logging.WARNING,
                "registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="invalid_context",
            )
            return _registration_error("注册服务暂不可用，请稍后重试")

        if not _gate_store_ready():
            _registration_log(
                logging.ERROR,
                "registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="gate_store_unavailable",
            )
            return _registration_error("注册服务暂不可用，请联系管理员")

        if not callable(getattr(binding_sessions, "issue", None)):
            _registration_log(
                logging.ERROR,
                "registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="session_store_unavailable",
            )
            return _registration_error("注册服务暂不可用，请联系管理员")

        vendor_media_api = _vendor_media_api(current)
        if vendor_media_api is None:
            _registration_log(
                logging.CRITICAL,
                "registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="vendor_adapter_unavailable",
            )
            return _registration_error("注册服务暂不可用，请联系管理员")

        try:
            before_users = _emby_user_snapshot()
        except Exception:
            _registration_log(
                logging.ERROR,
                "registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="emby_preflight_failed",
            )
            return _registration_error("注册服务暂不可用，请联系管理员")

        capture = _RegistrationMediaApiCapture(
            vendor_media_api,
            safe_name,
            account_gate,
        )
        try:
            original_response = _call_vendor_registration(
                current, args, kwargs, capture
            )
        except Exception:
            emby_id = _resolve_created_user(capture, before_users, safe_name)
            outcome = (
                _close_created_user(emby_id, safe_name, before_users)
                if emby_id
                else "not_created"
            )
            if outcome == "deleted" and emby_id:
                _discard_gate_record(emby_id)
            _registration_log(
                (
                    logging.ERROR
                    if outcome in {"disabled", "deleted", "not_created"}
                    else logging.CRITICAL
                ),
                "vendor_registration_failed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason=f"vendor_exception_{outcome}",
                emby_id=emby_id,
            )
            return _registration_error("注册失败，请稍后重试")

        payload = _response_payload(original_response)
        if not payload or payload.get("status") != "success":
            emby_id = _resolve_created_user(
                capture, before_users, safe_name
            )
            if emby_id:
                outcome = (
                    _close_created_user(emby_id, safe_name, before_users)
                )
                if outcome == "deleted" and emby_id:
                    _discard_gate_record(emby_id)
                _registration_log(
                    (
                        logging.WARNING
                        if outcome in {"disabled", "deleted"}
                        else logging.CRITICAL
                    ),
                    "vendor_error_closed",
                    request_id=request_id,
                    safe_name=safe_name,
                    client_ip=client_ip,
                    reason=f"vendor_error_{outcome}",
                    emby_id=emby_id,
                )
            elif capture.create_attempted:
                _registration_log(
                    logging.CRITICAL,
                    "vendor_error_closed",
                    request_id=request_id,
                    safe_name=safe_name,
                    client_ip=client_ip,
                    reason="vendor_error_identity_unresolved",
                )
            return original_response

        emby_id = _resolve_created_user(capture, before_users, safe_name)
        if not emby_id:
            _registration_log(
                logging.CRITICAL,
                "registration_failed_closed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="created_identity_unresolved",
            )
            return _registration_error(
                "注册账号无法安全锁定，请联系管理员"
            )

        original_policy = (
            deepcopy(capture.original_policy)
            if isinstance(capture.original_policy, Mapping)
            else None
        )
        if _user_state(emby_id, safe_name) != "disabled":
            try:
                account_gate.disable_new_user(emby_id, safe_name)
            except Exception:
                pass
        if (
            original_policy is None
            or _user_state(emby_id, safe_name) != "disabled"
        ):
            outcome = _close_created_user(emby_id, safe_name, before_users)
            if outcome == "deleted":
                _discard_gate_record(emby_id)
            _registration_log(
                (
                    logging.ERROR
                    if outcome in {"disabled", "deleted"}
                    else logging.CRITICAL
                ),
                "registration_failed_closed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason=f"disable_failed_{outcome}",
                emby_id=emby_id,
            )
            return _post_creation_error(outcome)

        token = secrets.token_urlsafe(32)
        try:
            gate_store.create_pending(
                emby_id,
                safe_name,
                "web",
                client_ip,
                token,
                f"web:{client_ip}",
                original_policy=original_policy,
                resume_expires_at=time.time() + settings.session_ttl_seconds,
            )
        except Exception:
            outcome = _close_created_user(emby_id, safe_name, before_users)
            if outcome == "deleted":
                _discard_gate_record(emby_id)
            _registration_log(
                (
                    logging.ERROR
                    if outcome in {"disabled", "deleted"}
                    else logging.CRITICAL
                ),
                "registration_failed_closed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason=f"gate_record_failed_{outcome}",
                emby_id=emby_id,
            )
            return _post_creation_error(outcome)

        try:
            token = binding_sessions.issue(
                emby_id,
                safe_name,
                client_ip,
                original_policy=original_policy,
                activation_required=True,
                token=token,
            )
            controller = getattr(account_gate, "playback_binding_gate", None)
            if controller is not None:
                controller.restrict_pending(gate_store.get_by_emby_id(emby_id))
        except Exception:
            outcome = _close_created_user(emby_id, safe_name, before_users)
            if outcome == "deleted":
                _discard_gate_record(emby_id)
            _registration_log(
                (
                    logging.ERROR
                    if outcome in {"disabled", "deleted"}
                    else logging.CRITICAL
                ),
                "registration_failed_closed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason=f"binding_session_failed_{outcome}",
                emby_id=emby_id,
            )
            return _post_creation_error(outcome)

        payload.update(
            {
                "status": "pending_binding",
                "binding_available": True,
                "binding_token": token,
                "binding_expires_in": settings.session_ttl_seconds,
            }
        )
        _registration_log(
            logging.INFO,
            "registration_gated",
            request_id=request_id,
            safe_name=safe_name,
            client_ip=client_ip,
            reason="pending_binding",
            emby_id=emby_id,
        )
        _notify_admin_web_registration_success(
            username=safe_name,
            emby_id=emby_id,
            request_id=request_id,
        )
        return JSONResponse(payload, headers={"Cache-Control": "no-store"})

    wrapped.__emby_pulse_115_wrapped__ = True
    views._do_register = wrapped

    # Usually `/api/register` calls `views._do_register` by global name.  If a
    # vendor release exposes `_do_register` directly as a route, update the
    # already-built FastAPI route as well.
    for route in app.routes:
        if getattr(route, "endpoint", None) is current:
            route.endpoint = wrapped
            dependant = getattr(route, "dependant", None)
            if dependant is not None:
                dependant.call = wrapped


def _community_register_context(
    args: tuple[Any, ...], kwargs: dict[str, Any]
) -> tuple[Request | None, Any | None, str | None, str | None]:
    """Extract the community registration request and model safely."""

    request = kwargs.get("request")
    if request is None:
        request = next((arg for arg in args if isinstance(arg, Request)), None)
    data = kwargs.get("data")
    if data is None:
        data = next(
            (
                arg
                for arg in args
                if hasattr(arg, "username") and hasattr(arg, "password")
            ),
            None,
        )
    raw_name = getattr(data, "username", None)
    raw_name = str(raw_name) if raw_name is not None else None
    safe_name = raw_name.strip() if raw_name is not None else None
    return (
        request if isinstance(request, Request) else None,
        data,
        raw_name,
        safe_name or None,
    )


def _community_created_candidates(
    capture: _RegistrationMediaApiCapture,
    before_users: Mapping[str, str],
    safe_name: str,
    payload: Mapping[str, Any] | None = None,
) -> tuple[list[str], bool]:
    """Find only users safely attributable to this registration attempt."""

    candidates: list[str] = []

    def add(user_id: Any, username: Any) -> None:
        user_id = str(user_id or "").strip()
        username = str(username or "").strip()
        if user_id and user_id not in before_users and username == safe_name:
            if user_id not in candidates:
                candidates.append(user_id)

    if capture.created_id and capture.created_name == safe_name:
        add(capture.created_id, capture.created_name)
    user = payload.get("user") if isinstance(payload, Mapping) else None
    if isinstance(user, Mapping):
        add(user.get("Id", user.get("id")), user.get("Name", user.get("name")))

    snapshot_ok = True
    if (
        capture.create_attempted
        or capture.create_accepted
        or capture.create_outcome_unknown
        or candidates
    ):
        try:
            after_users = _emby_user_snapshot()
        except Exception:
            snapshot_ok = False
        else:
            for user_id, username in after_users.items():
                add(user_id, username)
    return candidates, snapshot_ok


def _community_close_candidates(
    candidates: list[str],
    safe_name: str,
    before_users: Mapping[str, str],
) -> dict[str, str]:
    outcomes: dict[str, str] = {}
    for user_id in candidates:
        outcome = _close_created_user(user_id, safe_name, before_users)
        outcomes[user_id] = outcome
        if outcome == "deleted":
            _discard_gate_record(user_id)
    return outcomes


def _install_community_register_wrapper() -> None:
    """Apply the same fail-closed 115 gate to invite-code web registration.

    The community page owns a separate ``/api/requests/register`` endpoint;
    wrapping only ``views._do_register`` leaves that path able to create an
    enabled Emby account with no durable gate record.
    """

    from app.routers import media_request

    current = media_request.user_community_register
    if getattr(current, "__emby_pulse_115_community_wrapped__", False):
        return

    if inspect.iscoroutinefunction(current):
        # The current vendor endpoint is synchronous.  Refuse to install a
        # partial wrapper if a future vendor changes that contract, rather
        # than silently returning an un-awaited coroutine and bypassing the
        # registration gate.
        raise RuntimeError("community registration endpoint must be synchronous")

    @wraps(current)
    def wrapped(*args: Any, **kwargs: Any) -> Any:
        request, data, raw_name, safe_name = _community_register_context(args, kwargs)
        request_id = secrets.token_hex(8)
        client_ip = (
            str(request.client.host or "").strip()
            if request is not None and request.client is not None
            else ""
        )
        if (
            request is None
            or request.client is None
            or not client_ip
            or raw_name != safe_name
            or not safe_name
        ):
            _registration_log(
                logging.WARNING,
                "community_registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="invalid_context",
            )
            return _registration_error("注册服务暂不可用，请稍后重试")
        if not _gate_store_ready() or not callable(
            getattr(binding_sessions, "issue", None)
        ):
            _registration_log(
                logging.ERROR,
                "community_registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="gate_store_unavailable",
            )
            return _registration_error("注册服务暂不可用，请联系管理员")

        try:
            before_users = _emby_user_snapshot()
        except Exception:
            _registration_log(
                logging.ERROR,
                "community_registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="emby_preflight_failed",
            )
            return _registration_error("注册服务暂不可用，请联系管理员")

        vendor_media_api = _vendor_media_api(current)
        if vendor_media_api is None:
            _registration_log(
                logging.CRITICAL,
                "community_registration_rejected",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="vendor_adapter_unavailable",
            )
            return _registration_error("注册服务暂不可用，请联系管理员")

        capture = _RegistrationMediaApiCapture(
            vendor_media_api,
            safe_name,
            account_gate,
        )
        try:
            original_response = _call_vendor_registration(
                current, args, kwargs, capture
            )
        except Exception:
            candidates, snapshot_ok = _community_created_candidates(
                capture, before_users, safe_name
            )
            outcomes = _community_close_candidates(
                candidates, safe_name, before_users
            )
            _registration_log(
                logging.ERROR if outcomes else logging.CRITICAL,
                "community_registration_failed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="vendor_exception",
                emby_id=candidates[0] if len(candidates) == 1 else None,
                cleanup=outcomes,
                snapshot_ok=snapshot_ok,
            )
            return _registration_error("注册失败，请稍后重试")

        payload = _response_payload(original_response)
        if not payload or payload.get("status") != "success":
            candidates, snapshot_ok = _community_created_candidates(
                capture, before_users, safe_name, payload
            )
            outcomes = _community_close_candidates(
                candidates, safe_name, before_users
            )
            _registration_log(
                logging.WARNING if outcomes else logging.CRITICAL,
                "community_vendor_error_closed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="vendor_error",
                emby_id=candidates[0] if len(candidates) == 1 else None,
                cleanup=outcomes,
                snapshot_ok=snapshot_ok,
                create_attempted=capture.create_attempted,
            )
            return original_response
        user = payload.get("user")
        candidates, snapshot_ok = _community_created_candidates(
            capture, before_users, safe_name, payload
        )
        emby_id = ""
        if isinstance(user, Mapping):
            returned_id = str(user.get("Id", user.get("id")) or "").strip()
            returned_name = str(
                user.get("Name", user.get("name")) or ""
            ).strip()
            if returned_id in candidates and returned_name == safe_name:
                emby_id = returned_id
        if not emby_id and capture.created_id in candidates:
            emby_id = capture.created_id
        if not emby_id and len(candidates) == 1:
            emby_id = candidates[0]
        returned_name = (
            str(user.get("Name", user.get("name")) or "").strip()
            if isinstance(user, Mapping)
            else ""
        )
        if (
            not emby_id
            or not returned_name
            or returned_name != safe_name
        ):
            outcomes = _community_close_candidates(
                candidates, safe_name, before_users
            )
            _registration_log(
                logging.CRITICAL,
                "community_registration_failed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason="created_identity_unresolved",
                emby_id=emby_id or None,
                cleanup=outcomes,
                snapshot_ok=snapshot_ok,
            )
            return _registration_error("注册账号无法安全锁定，请联系管理员")

        response = None
        try:
            response = views.media_api.get(
                f"/Users/{quote(emby_id, safe='')}", timeout=5
            )
            if getattr(response, "status_code", 500) != 200:
                raise RuntimeError("created_user_read_failed")
            created = response.json()
            policy = created.get("Policy") if isinstance(created, Mapping) else None
            if not isinstance(policy, Mapping):
                raise RuntimeError("created_user_policy_missing")
            original_policy = deepcopy(dict(policy))
            if isinstance(capture.original_policy, Mapping):
                original_policy = deepcopy(dict(capture.original_policy))
            if _user_state(emby_id, safe_name) != "disabled":
                account_gate.disable_new_user(emby_id, safe_name)
            if _user_state(emby_id, safe_name) != "disabled":
                raise RuntimeError("created_user_disable_failed")
            token = secrets.token_urlsafe(32)
            gate_store.create_pending(
                emby_id,
                safe_name,
                "web",
                client_ip,
                token,
                f"web:{client_ip}",
                original_policy=original_policy,
                resume_expires_at=time.time() + settings.session_ttl_seconds,
            )
            token = binding_sessions.issue(
                emby_id,
                safe_name,
                client_ip,
                original_policy=original_policy,
                activation_required=True,
                token=token,
            )
            controller = getattr(account_gate, "playback_binding_gate", None)
            if controller is not None:
                controller.restrict_pending(gate_store.get_by_emby_id(emby_id))
        except Exception as exc:
            outcome = _close_created_user(emby_id, safe_name, before_users)
            if outcome == "deleted":
                _discard_gate_record(emby_id)
            _registration_log(
                logging.ERROR if outcome in {"disabled", "deleted"} else logging.CRITICAL,
                "community_registration_failed",
                request_id=request_id,
                safe_name=safe_name,
                client_ip=client_ip,
                reason=f"gate_setup_failed_{outcome}_{type(exc).__name__}",
                emby_id=emby_id,
            )
            return _post_creation_error(outcome)

        payload.update(
            {
                "binding_required": True,
                "binding_available": True,
                "binding_token": token,
                "binding_expires_in": settings.session_ttl_seconds,
                "message": "注册成功，请先绑定115后观看",
            }
        )
        _registration_log(
            logging.INFO,
            "community_registration_gated",
            request_id=request_id,
            safe_name=safe_name,
            client_ip=client_ip,
            reason="pending_binding",
            emby_id=emby_id,
        )
        return JSONResponse(payload, headers={"Cache-Control": "no-store"})

    wrapped.__emby_pulse_115_community_wrapped__ = True
    media_request.user_community_register = wrapped
    for route in app.routes:
        if getattr(route, "endpoint", None) is current:
            route.endpoint = wrapped
            dependant = getattr(route, "dependant", None)
            if dependant is not None:
                dependant.call = wrapped


_install_register_wrapper()
_install_community_register_wrapper()
ensure_passwordless_login_patch(
    app,
    disabled_login_allowed=_gate_allows_disabled_binding,
)

try:
    tg_integration = install_tg_integration(
        cms_client,
        binding_sessions,
        settings,
        account_gate=account_gate,
        gate_store=gate_store,
    )
except Exception:
    logger.exception("[EP115-TG] integration_install_failed")
    tg_integration = None
    if not install_tg_registration_blocker():
        raise RuntimeError(
            "TG registration gate and fail-closed blocker are unavailable"
        ) from None

app.state.ep115_tg_integration_status = (
    "installed" if tg_integration is not None else "registration_blocked"
)

gate_reconciler = install_gate_reconciler(
    app,
    gates=gate_store,
    cms=cms_client,
    account_gate=account_gate,
    interval_seconds=settings.gate_reconcile_interval_seconds,
    notifier=(
        getattr(tg_integration, "notify_binding_unhealthy", None)
        if tg_integration is not None else None
    ),
)
from .cms_binding_health import install_binding_health_monitor
try:
    binding_health_monitor = install_binding_health_monitor(
        app, cms=cms_client, integration=tg_integration, settings=settings,
    )
except Exception:
    binding_health_monitor = None
    logger.warning("[EP115-HEALTH] install_unavailable")
if binding_health_monitor is not None and gate_reconciler is not None:
    # One durable notifier covers every CMS binding, including legacy users.
    # Existing onboarding and account policy reconciliation remain unchanged.
    gate_reconciler.notifier = None

app.include_router(
    build_router(
        binding_sessions,
        cms_client,
        settings,
        tg_integration=tg_integration,
        account_gate=account_gate,
        gate_store=gate_store,
    )
)
app.include_router(
    build_admin_router(
        binding_sessions,
        cms_client,
        settings,
        require_admin=require_admin,
        resolve_user=_resolve_emby_user,
        list_users=_list_emby_users,
        audit_callback=_audit_adapter,
        account_gate=account_gate,
        gate_store=gate_store,
        activation_allowed=_account_can_be_enabled,
    )
)
app.include_router(
    build_user_router(
        binding_sessions,
        cms_client,
        settings,
        require_login=require_login,
        resolve_user=_resolve_emby_user,
        audit_callback=_audit_adapter,
        account_gate=account_gate,
        gate_store=gate_store,
        activation_allowed=_account_can_be_enabled,
    )
)
register_ui_asset_routes(app)
install_ui_integration(app, views)
install_library_settings_patch(app)
install_user_config_patch(app)
install_portal_poster_patch()
install_portal_service_worker_patch()
install_portal_routes_patch(app)
install_refiner_native(app)
install_transfer_settings_patch(app)
install_refiner_official_hdhive_patch(app)
install_user_bot_proxy_patch(app)
install_notification_fix_patch(app)
install_notify_name_patch()
install_notify_transfer_template_patch(app)
from .library_notify_card_patch import install_library_notify_card_patch
install_library_notify_card_patch(app)
install_playback_library_filter_patch(app)
install_library_block_notify_patch(app)
install_ping_speed_patch(app)
ensure_password_patch(app)
install_dashboard_speed_patch(app)
install_system_monitor_patch(app, stats_router)
install_readonly_subaccount_patch(app)
install_calendar_fix_patch(app)
install_quality_speed_patch(app)
install_image_proxy_speed_patch(app)
install_library_notify_runtime_patch(app)
install_hdhive_oauth_callback_patch(app)
install_view_report_user_map_patch(app)
install_report_poster_rank_alignment()
install_hdhive_cms_plugin_patch(app)
install_hdhive_cms_relay_patch()
# Official HDHive transport: keep the vendor fixed gateway and OAuth flow.
install_hdhive_request_sync_patch(app)
install_transfer_notification_patch(app)
install_hdhive_request_link_patch(app)
install_webhook_log_limit_patch(app)
install_request_poster_proxy(app)
from .avatar_fallback_patch import install_avatar_fallback_patch
install_avatar_fallback_patch(app)
install_request_auto_hdhive_season_patch(app)
install_request_auto_volume_priority_patch(app)
install_request_auto_admin_notify_patch(app)
install_request_auto_bdmv_guard(app)
install_request_overdue_auto_retry(app)
install_request_quick_import(app)
install_request_admin_hdhive_files_patch()
install_request_page_size_patch()
install_request_admin_emby_link_patch()
if not install_request_admin_auto_status_patch(app):
    raise RuntimeError("request admin auto-status patch did not install")
if not install_request_admin_emby_refresh_patch(app):
    raise RuntimeError("request admin Emby refresh patch did not install")
if not install_request_admin_manual_push_mp_patch(app):
    raise RuntimeError("request admin manual MoviePilot push patch did not install")
install_request_admin_links_swap_patch()
if not install_request_admin_row_key_patch():
    raise RuntimeError("request admin row-key patch did not install")
if not install_download_search_patch():
    raise RuntimeError("download-center search patch did not install")
from .request_completion_guard import install as install_request_completion_guard
install_request_completion_guard(app)
# Studio/FCloudPan 已从私人版移除；保留其配置与历史数据，便于回滚恢复。
install_route_hygiene(app)

# MOMO 番号搜索是独立的常驻入口，与 Studio/快速入库补丁同时注册。
from .momo_code_search import install_momo_code_search
install_momo_code_search(app)

from .subaccount_read_permissions import install as install_subaccount_read_permissions
from .gaps_speed_patch import install_gaps_speed_patch
from .gap_series_poster_link_patch import install_gap_series_poster_link_patch
install_gaps_speed_patch(app)
install_gap_series_poster_link_patch()
install_subaccount_read_permissions(app)
from .gap_transfer_marks_patch import install_gap_transfer_marks_route
install_gap_transfer_marks_route(app)
from .gaps_quick_import import install as install_gaps_quick_import
install_gaps_quick_import(app)
from .gap_pipeline_consistency import install as install_gap_pipeline_consistency
if not install_gap_pipeline_consistency():
    raise RuntimeError("gap pipeline consistency patch did not install")
from .gap_series_autorefresh import install as install_gap_series_autorefresh
install_gap_series_autorefresh(app)
from .subaccount_request_permissions import install as install_subaccount_request_permissions
install_subaccount_request_permissions(app)
from .analytics_permissions import install as install_analytics_permissions
install_analytics_permissions()
from .dedupe_scan_patch import install_dedupe_scan_patch
install_dedupe_scan_patch(app)


from .community_login_reminder import install_community_login_reminder
install_community_login_reminder(app, gate_store)

# Durable Emby metadata observations (local beta v301).
from .scrape_history_routes import install_scrape_history
install_scrape_history(app)

# Request & Feedback AI Assistant + Unified AI LLM Settings (2026-12-05).
from .request_ai_assistant import install as install_request_ai_assistant
install_request_ai_assistant(app)

# Final read-only audit after every local installer (v243).
from .route_hygiene import finalize_route_hygiene
finalize_route_hygiene(app)

# Private deployment mode: public registration/store endpoints are disabled while
# existing login, 115 binding, playback gates, TG notifications and admin routes remain.
from .private_mode import install_private_mode
app = install_private_mode(app)

# Refresh after all local installers so newly-created routes and messages use MediaHub.
install_mediahub_branding()

# 2026-12-01 audit remediation: guards are applied to the assembled application
# (real routes + real middleware stack), never to a toy app.
from .remediation_security import install as install_remediation_security
app = install_remediation_security(app)

# Pre-parse body limits for both listeners: admin 10307 and portal 10308.
from .request_limits import install as install_request_limits
app = install_request_limits(app)
