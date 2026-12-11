"""Make user configuration writes truthful and Emby-compatible.

The vendor user routes discard Emby's response for Policy and Password writes,
so a rejected write is still reported as success. They also model
BlockUnratedItems as a boolean even though Emby expects an UnratedItem array,
and the dedicated library route ignores ExcludedSubFolders.
"""

from __future__ import annotations

import inspect
import json
import logging
from collections.abc import Mapping
from functools import wraps
from typing import Any

logger = logging.getLogger(__name__)

UNRATED_ITEMS = (
    "Movie",
    "Trailer",
    "Series",
    "Music",
    "Game",
    "Book",
    "LiveTvChannel",
    "LiveTvProgram",
    "ChannelContent",
    "Other",
)


class UserConfigWriteError(RuntimeError):
    """Raised when Emby rejects a user configuration write."""


class CheckedUserMediaApi:
    """Delegate media calls and reject failed user Policy/Password writes."""

    def __init__(self, target: Any) -> None:
        self._target = target

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)

    def post(self, path: str, *args: Any, **kwargs: Any) -> Any:
        response = self._target.post(path, *args, **kwargs)
        if _requires_write_check(path):
            status_code = int(getattr(response, "status_code", 500) or 500)
            if not 200 <= status_code < 300:
                raise UserConfigWriteError(f"Emby 拒绝保存 ({status_code})")
        return response


def _requires_write_check(path: str) -> bool:
    value = str(path or "")
    return value.startswith("/Users/") and (
        value.endswith("/Policy") or value.endswith("/Password")
    )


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


def _success(response: Any) -> bool:
    payload = _response_payload(response)
    return bool(payload and payload.get("status") == "success")


def _fetch_policy(media_api: Any, user_id: str) -> dict[str, Any]:
    response = media_api.get(f"/Users/{user_id}", timeout=5)
    if int(getattr(response, "status_code", 500) or 500) != 200:
        raise UserConfigWriteError("无法读取 Emby 用户策略")
    payload = response.json()
    if not isinstance(payload, Mapping):
        raise UserConfigWriteError("Emby 用户策略格式异常")
    policy = payload.get("Policy")
    if not isinstance(policy, Mapping):
        raise UserConfigWriteError("Emby 用户策略缺失")
    return dict(policy)


def _post_policy(media_api: Any, user_id: str, policy: Mapping[str, Any]) -> None:
    response = media_api.post(
        f"/Users/{user_id}/Policy",
        json=dict(policy),
        timeout=5,
    )
    status_code = int(getattr(response, "status_code", 500) or 500)
    if not 200 <= status_code < 300:
        raise UserConfigWriteError(f"Emby 拒绝保存 ({status_code})")


def normalize_block_unrated(requested: Any, current: Any) -> list[str]:
    """Convert the UI's all-or-none switch to Emby's UnratedItem array."""

    if not bool(requested):
        return []
    if isinstance(current, list):
        valid = [str(item) for item in current if str(item) in UNRATED_ITEMS]
        if valid:
            return list(dict.fromkeys(valid))
    return list(UNRATED_ITEMS)


def _error_response(exc: Exception) -> dict[str, str]:
    logger.error("[EP-USERS-CONFIG] %s", exc)
    message = str(exc).strip() or "用户配置保存失败"
    return {"status": "error", "message": message}


def run_verified_user_update(
    original: Any,
    data: Any,
    request: Any,
    user: Any,
    media_api: Any,
) -> Any:
    requested_unrated = getattr(data, "block_unrated_items", None)
    try:
        # Prevent the vendor route from sending a boolean to an array field.
        data.block_unrated_items = None
        response = original(data, request, user)
    except Exception as exc:
        return _error_response(exc)
    finally:
        data.block_unrated_items = requested_unrated

    if inspect.isawaitable(response):
        raise TypeError("async user update route is not supported by this patch")
    if not _success(response) or requested_unrated is None:
        return response

    try:
        user_id = str(data.user_id)
        policy = _fetch_policy(media_api, user_id)
        expected = normalize_block_unrated(
            requested_unrated,
            policy.get("BlockUnratedItems"),
        )
        current = policy.get("BlockUnratedItems")
        if current != expected:
            policy["BlockUnratedItems"] = expected
            _post_policy(media_api, user_id, policy)
        saved = _fetch_policy(media_api, user_id).get("BlockUnratedItems")
        if saved != expected:
            raise UserConfigWriteError("Emby 未保存未分级内容策略")
        return response
    except Exception as exc:
        return _error_response(exc)


def run_verified_library_update(
    original: Any,
    data: Any,
    user: Any,
    media_api: Any,
) -> Any:
    try:
        response = original(data, user)
    except Exception as exc:
        return _error_response(exc)
    if inspect.isawaitable(response):
        raise TypeError("async library update route is not supported by this patch")
    if not _success(response):
        return response

    try:
        user_id = str(data.user_id)
        requested = getattr(data, "excluded_sub_folders", None)
        if requested is not None:
            expected = [str(item) for item in requested if str(item)]
            policy = _fetch_policy(media_api, user_id)
            current = policy.get("ExcludedSubFolders")
            if current != expected:
                policy["ExcludedSubFolders"] = expected
                _post_policy(media_api, user_id, policy)
            saved = _fetch_policy(media_api, user_id).get("ExcludedSubFolders")
            if (saved or []) != expected:
                raise UserConfigWriteError("Emby 未保存子文件夹限制")

        _sync_admin_library_choice(data, user_id, media_api)
        return response
    except Exception as exc:
        return _error_response(exc)


def _sync_admin_library_choice(data: Any, user_id: str, media_api: Any) -> None:
    """Mirror admin library edits into user-center self-service metadata."""
    enable_all = getattr(data, "enable_all_folders", None)
    enabled_folders = getattr(data, "enabled_folders", None)
    if enable_all is None or enabled_folders is None:
        return

    from app.core.database import SYSTEM_DB_PATH, get_db_connection
    from overlay.library_settings_patch import (
        _fetch_virtual_folders,
        _library_guids,
        invalidate_user_access_cache,
        sync_admin_library_choice,
    )

    libs = _fetch_virtual_folders(media_api)
    all_guids = set(_library_guids(libs))
    conn = get_db_connection(SYSTEM_DB_PATH)
    try:
        sync_admin_library_choice(
            conn,
            user_id,
            enable_all=bool(enable_all),
            enabled_folders=[str(item) for item in enabled_folders],
            all_guids=all_guids,
        )
    finally:
        try:
            conn.close()
        except Exception:
            pass
    invalidate_user_access_cache()


def _patch_route(app: Any, current: Any, wrapped: Any, path: str) -> bool:
    patched = False
    for route in list(getattr(app, "routes", ()) or ()):
        if getattr(route, "endpoint", None) is current or getattr(route, "path", "") == path:
            route.endpoint = wrapped
            dependant = getattr(route, "dependant", None)
            if dependant is not None:
                dependant.call = wrapped
            patched = True
    return patched


def install_user_config_patch(app: Any | None = None) -> bool:
    try:
        from app.routers import users as users_mod

        if app is None:
            from app.main import app as main_app

            app = main_app
        if getattr(app.state, "ep_user_config_patch", "") == "installed":
            return True

        media_api = users_mod.media_api
        if not isinstance(media_api, CheckedUserMediaApi):
            media_api = CheckedUserMediaApi(media_api)
            users_mod.media_api = media_api

        current_update = users_mod.api_manage_user_update
        current_library = users_mod.api_manage_user_library

        @wraps(current_update)
        def update_wrapper(data: Any, request: Any, user: Any = None) -> Any:
            return run_verified_user_update(
                current_update,
                data,
                request,
                user,
                media_api,
            )

        @wraps(current_library)
        def library_wrapper(data: Any, user: Any = None) -> Any:
            return run_verified_library_update(
                current_library,
                data,
                user,
                media_api,
            )

        update_wrapper.__ep_user_config_wrapped__ = True
        library_wrapper.__ep_user_config_wrapped__ = True
        users_mod.api_manage_user_update = update_wrapper
        users_mod.api_manage_user_library = library_wrapper

        update_ok = _patch_route(
            app,
            current_update,
            update_wrapper,
            "/api/manage/user/update",
        )
        library_ok = _patch_route(
            app,
            current_library,
            library_wrapper,
            "/api/manage/user/library",
        )
        if not update_ok or not library_ok:
            raise RuntimeError(
                f"用户配置路由未找到 update={update_ok} library={library_ok}"
            )

        app.state.ep_user_config_patch = "installed"
        logger.info("[EP-USERS-CONFIG] patch_installed")
        return True
    except Exception as exc:
        logger.error("[EP-USERS-CONFIG] patch_install_failed: %s", exc)
        try:
            if app is not None:
                app.state.ep_user_config_patch = "failed"
        except Exception:
            pass
        return False


__all__ = [
    "CheckedUserMediaApi",
    "UNRATED_ITEMS",
    "UserConfigWriteError",
    "install_user_config_patch",
    "normalize_block_unrated",
    "run_verified_library_update",
    "run_verified_user_update",
]
