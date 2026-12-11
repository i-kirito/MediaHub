"""Connect the vendor HDHive plugin to CMS-owned credentials.

The vendor plugin keeps account metadata, queues, points history and unlock
results.  All OAuth secret reads, writes and refreshes are removed in this
mode.  Requests are sent through the authenticated CMS gateway and the vendor
database is explicitly stripped of legacy encrypted credentials.
"""

from __future__ import annotations

import logging
import re
import threading
import time
from contextlib import nullcontext
from functools import wraps
from typing import Any

from fastapi import APIRouter, Body, Depends, HTTPException

from . import hdhive_cms_gateway as gateway


logger = logging.getLogger(__name__)
_INSTALLED = False
_INSTALL_LOCK = threading.RLock()
_SEARCH_RE = re.compile(r"^(?:/\w+\s+)?(?:搜索|搜)\s+(.+)$", re.IGNORECASE)
_AUTH_CACHE_TTL = 3600.0
_AUTH_FAILURE_TTL = 60.0
_TRANSFER_FOLDER_ROUTE = "/api/plugins/hdhive/transfer-folder"


def _log(message: str) -> None:
    logger.info(message)
    print(message, flush=True)


def _normalize_transfer_media_type(value: Any) -> str:
    normalized = str(value or "").strip().lower()
    if normalized in {"movie", "film", "影片", "电影"}:
        return "movie"
    if normalized in {"tv", "series", "show", "episode", "剧集", "电视剧"}:
        return "tv"
    return ""


async def resolve_global_transfer_folder(
    media_type: Any,
    *,
    resolver: Any = None,
) -> dict[str, Any]:
    normalized = _normalize_transfer_media_type(media_type)
    if resolver is None:
        from overlay.hdhive_transfer_folders import resolve_hdhive_category_folder

        resolver = resolve_hdhive_category_folder
    from overlay.hdhive_transfer_folders import (
        HDHIVE_TRANSFER_ROOT,
        HDHIVE_TRANSFER_MOVIE,
        HDHIVE_TRANSFER_SERIES,
    )

    expected_path = HDHIVE_TRANSFER_MOVIE if normalized == "movie" else HDHIVE_TRANSFER_SERIES
    result = await resolver(normalized)
    if not isinstance(result, dict) or not result.get("ok"):
        raise RuntimeError("115 分类目录解析失败，已取消转存")
    folder_id = str(result.get("folder_id") or "").strip()
    path = str(result.get("path") or "").strip()
    resolved_type = str(result.get("media_type") or "").strip().lower()
    fallback = bool(result.get("fallback"))
    allowed_paths = {HDHIVE_TRANSFER_ROOT, HDHIVE_TRANSFER_MOVIE, HDHIVE_TRANSFER_SERIES}
    if (
        not folder_id
        or path not in allowed_paths
        or (normalized and path != expected_path and not fallback)
        or (normalized and resolved_type and resolved_type != normalized)
    ):
        raise RuntimeError("115 分类目录校验失败，已取消转存")
    return {
        "folder_id": folder_id,
        "path": path,
        "media_type": resolved_type,
        "fallback": fallback,
    }


def install_global_transfer_folder_route(app: Any) -> bool:
    if app is None:
        return False
    if any(getattr(route, "path", "") == _TRANSFER_FOLDER_ROUTE for route in app.routes):
        return True

    from app.core.deps import require_admin

    router = APIRouter()

    @router.post(_TRANSFER_FOLDER_ROUTE)
    async def transfer_folder(payload: dict[str, Any] = Body(...)):
        try:
            data = await resolve_global_transfer_folder(payload.get("media_type"))
        except Exception as exc:
            logger.warning("[EP-HDHIVE-CMS] transfer folder resolution failed: %s", type(exc).__name__)
            raise HTTPException(status_code=503, detail="115 转存目录暂不可用，未提交转存") from exc
        return {"status": "success", **data}

    app.include_router(router, dependencies=[Depends(require_admin)])
    return True


def _identity_from_cms(plugin: Any) -> tuple[str, str, str]:
    payload = gateway.verify_account()
    data = payload.get("data") if isinstance(payload, dict) else {}
    if not isinstance(data, dict):
        data = {}
    extractor = getattr(plugin, "_extract_identity", None)
    if callable(extractor):
        try:
            remote_user_id, nickname, account_hint = extractor(data)
            return (
                str(remote_user_id or ""),
                str(nickname or ""),
                str(account_hint or ""),
            )
        except Exception:
            pass
    user = data.get("user") if isinstance(data.get("user"), dict) else {}
    remote_user_id = str(
        user.get("id")
        or data.get("user_id")
        or data.get("id")
        or ""
    )
    nickname = str(
        user.get("nickname")
        or user.get("name")
        or data.get("nickname")
        or data.get("name")
        or ""
    )
    account_hint = str(
        user.get("username")
        or data.get("username")
        or data.get("email")
        or remote_user_id
        or ""
    )
    return remote_user_id, nickname, account_hint


def _primary_account(plugin: Any, account_id: int | None = None) -> dict[str, Any] | None:
    store = getattr(plugin, "store", None)
    if store is None:
        return None
    try:
        account = store.get_account(account_id, public=True)
    except Exception:
        return None
    return dict(account) if isinstance(account, dict) else None


def _sync_public_account(
    plugin: Any,
    *,
    target_account_id: int | None = None,
) -> int:
    """Persist public HDHive identity while keeping secret columns empty."""

    store = getattr(plugin, "store", None)
    if store is None:
        return 0
    remote_user_id, nickname, account_hint = _identity_from_cms(plugin)
    account = _primary_account(plugin, target_account_id)
    account_id = 0
    if account is not None:
        try:
            account_id = int(account.get("id") or 0)
        except (TypeError, ValueError):
            account_id = 0
    if account_id > 0 and callable(getattr(store, "update_profile", None)):
        store.update_profile(
            account_id,
            remote_user_id,
            nickname,
            account_hint,
        )
    elif callable(getattr(store, "save_account", None)):
        account_id = int(
            store.save_account(
                access_token="",
                refresh_token="",
                remote_user_id=remote_user_id,
                nickname=nickname,
                account_hint=account_hint,
                target_account_id=target_account_id,
            )
            or 0
        )
    if account_id > 0:
        if callable(getattr(store, "clear_tokens", None)):
            store.clear_tokens(account_id)
        if callable(getattr(store, "set_primary", None)):
            try:
                store.set_primary(account_id)
            except Exception:
                pass
    return account_id


def _sanitize_all_accounts(plugin: Any) -> int:
    """Clear legacy OAuth tokens without deleting account business records."""

    store = getattr(plugin, "store", None)
    if store is None:
        return 0
    try:
        accounts = store.list_accounts(public=True)
    except Exception:
        return 0
    cleared = 0
    for account in accounts if isinstance(accounts, list) else []:
        if not isinstance(account, dict):
            continue
        try:
            account_id = int(account.get("id") or 0)
        except (TypeError, ValueError):
            continue
        if account_id <= 0:
            continue
        try:
            store.clear_tokens(account_id)
            cleared += 1
        except Exception:
            continue
    return cleared


def _mark(function: Any, marker: str) -> Any:
    setattr(function, marker, True)
    return function


def _refresh_compatible_account(account: Any) -> Any:
    """Add a non-secret sentinel expected by the vendor refresh route.

    The vendor dashboard refresh endpoint predates CMS token ownership and
    skips accounts whose legacy ``access_token`` column is empty.  CMS-backed
    requests never use that column, but the route still requires a truthy
    value before it starts ``refresh_account_async``.  Return a copy with a
    synthetic sentinel only for non-public store reads so the real credential
    remains exclusively owned by CMS.
    """

    if not isinstance(account, dict):
        return account
    result = dict(account)
    if not result.get("access_token"):
        result["access_token"] = gateway.MANAGED_ACCESS_SENTINEL
    return result


def _quota_from_profile(profile: dict[str, Any]) -> dict[str, Any]:
    return {
        "weekly_free_quota": profile.get("weekly_free_quota"),
        "weekly_free_quota_remaining": profile.get(
            "weekly_free_quota_remaining"
        ),
        "weekly_free_quota_unlimited": profile.get(
            "weekly_free_quota_unlimited"
        ),
        "bonus_quota": profile.get("bonus_quota"),
        "remaining": profile.get("weekly_free_quota_remaining"),
    }


def _vip_from_profile(profile: dict[str, Any]) -> dict[str, Any]:
    return {
        "is_forever_vip": profile.get("is_forever_vip"),
        "bonus_quota": profile.get("bonus_quota"),
        "limit": profile.get("weekly_free_quota"),
        "remaining": profile.get("weekly_free_quota_remaining"),
        "unlimited": profile.get("weekly_free_quota_unlimited"),
    }


def _profile_lock(plugin: Any) -> Any:
    lock = getattr(plugin, "_ep_hdhive_cms_profile_lock", None)
    if lock is None:
        with _INSTALL_LOCK:
            lock = getattr(plugin, "_ep_hdhive_cms_profile_lock", None)
            if lock is None:
                lock = threading.RLock()
                plugin._ep_hdhive_cms_profile_lock = lock
    return lock


def _cached_authorization(plugin: Any, account_id: Any) -> bool | None:
    cache = getattr(plugin, "_ep_hdhive_cms_auth_cache", {})
    entry = cache.get(str(account_id), {})
    if float(entry.get("expires_at") or 0) > time.monotonic():
        return bool(entry.get("authorized"))
    return None


def _remember_authorization(plugin: Any, account_id: Any, authorized: bool) -> None:
    cache = getattr(plugin, "_ep_hdhive_cms_auth_cache", None)
    if cache is None:
        cache = {}
        plugin._ep_hdhive_cms_auth_cache = cache
    cache[str(account_id)] = {
        "authorized": authorized,
        "expires_at": time.monotonic()
        + (_AUTH_CACHE_TTL if authorized else _AUTH_FAILURE_TTL),
    }


def _save_profile_snapshot(plugin: Any, account_id: Any, response: dict) -> None:
    data = response.get("data")
    if not isinstance(data, dict) or not data:
        raise gateway.HDHiveCMSGatewayError(
            "CMS 影巢账号资料为空",
            code="HDHIVE_CMS_INVALID_RESPONSE",
        )
    _remember_authorization(plugin, account_id, True)
    store = getattr(plugin, "store", None)
    if store is None or not account_id:
        return
    store.set_cache(account_id, "profile", data, 900)
    store.set_cache(account_id, "quota", _quota_from_profile(data), 600)
    store.set_cache(account_id, "vip", _vip_from_profile(data), 1800)
    extractor = getattr(plugin, "_extract_identity", None)
    if callable(extractor):
        try:
            remote_id, nickname, hint = extractor(data)
        except Exception:
            remote_id, nickname, hint = "", "", ""
        if remote_id or nickname or hint:
            store.update_profile(
                account_id,
                str(remote_id or ""),
                str(nickname or ""),
                str(hint or ""),
            )


def _snapshots_fresh(plugin: Any, account_id: Any) -> bool:
    getter = getattr(getattr(plugin, "store", None), "get_cache", None)
    if not callable(getter):
        return False
    for key in ("profile", "quota", "vip"):
        snapshot = getter(account_id, key)
        if (
            not isinstance(snapshot, dict)
            or snapshot.get("stale", True)
            or not isinstance(snapshot.get("data"), dict)
            or not snapshot["data"]
        ):
            return False
    return True


def _patch_plugin(plugin_cls: type[Any]) -> dict[str, str]:
    statuses: dict[str, str] = {}

    original_request = getattr(plugin_cls, "_request_with_refresh", None)
    if original_request is not None and not getattr(
        original_request,
        "__ep_hdhive_cms_owner__",
        False,
    ):

        def _request_with_refresh(
            self: Any,
            method: str,
            path: str,
            body: dict | None = None,
            account_id: Any = None,
        ):
            is_profile = method.upper() == "GET" and path.rstrip("/") == "/me"
            account = _primary_account(self, account_id)
            resolved_id = account.get("id") if account else account_id
            with _profile_lock(self) if is_profile else nullcontext():
                try:
                    response = gateway.request_dict(
                        method,
                        path,
                        body,
                        account_id=account_id,
                    )
                    if is_profile:
                        _save_profile_snapshot(self, resolved_id, response)
                    return response
                except gateway.HDHiveCMSGatewayError as exc:
                    if is_profile or exc.status == 401 or exc.code in {
                        "OPENAPI_REAUTH_REQUIRED",
                        "HDHIVE_AUTH_FAILED",
                        "HDHIVE_CMS_AUTH_FAILED",
                    }:
                        with _profile_lock(self):
                            _remember_authorization(self, resolved_id, False)
                    raise

        plugin_cls._request_with_refresh = _mark(  # type: ignore[method-assign]
            _request_with_refresh,
            "__ep_hdhive_cms_owner__",
        )
        statuses["request"] = "patched"
    else:
        statuses["request"] = "missing" if original_request is None else "already"

    original_refresh = getattr(plugin_cls, "_refresh_token", None)
    if original_refresh is not None and not getattr(
        original_refresh,
        "__ep_hdhive_cms_owner_noop__",
        False,
    ):

        def _refresh_token(self: Any, account_id: Any = None) -> bool:
            del self, account_id
            return False

        plugin_cls._refresh_token = _mark(  # type: ignore[method-assign]
            _refresh_token,
            "__ep_hdhive_cms_owner_noop__",
        )
        statuses["refresh"] = "disabled"
    else:
        statuses["refresh"] = "missing" if original_refresh is None else "already"

    original_save = getattr(plugin_cls, "_save_tokens", None)
    if original_save is not None and not getattr(
        original_save,
        "__ep_hdhive_cms_owner_metadata__",
        False,
    ):

        def _save_tokens(
            self: Any,
            access_token: str,
            refresh_token: str,
            expires_in: Any = 0,
            refresh_expires_in: Any = 0,
            account_id: int | None = None,
            remote_user_id: str = "",
            nickname: str = "",
            account_hint: str = "",
        ) -> int:
            del (
                access_token,
                refresh_token,
                expires_in,
                refresh_expires_in,
                remote_user_id,
                nickname,
                account_hint,
            )
            return _sync_public_account(self, target_account_id=account_id)

        plugin_cls._save_tokens = _mark(  # type: ignore[method-assign]
            _save_tokens,
            "__ep_hdhive_cms_owner_metadata__",
        )
        statuses["save"] = "metadata-only"
    else:
        statuses["save"] = "missing" if original_save is None else "already"

    original_headers = getattr(plugin_cls, "_headers", None)
    if original_headers is not None and not getattr(
        original_headers,
        "__ep_hdhive_cms_owner_headers__",
        False,
    ):

        def _headers(self: Any, account_id: Any = None) -> dict[str, str]:
            del self, account_id
            return {"Content-Type": "application/json"}

        plugin_cls._headers = _mark(  # type: ignore[method-assign]
            _headers,
            "__ep_hdhive_cms_owner_headers__",
        )
        statuses["headers"] = "secret-free"
    else:
        statuses["headers"] = "missing" if original_headers is None else "already"

    original_authorized = getattr(plugin_cls, "_is_authorized", None)
    if original_authorized is not None and not getattr(
        original_authorized,
        "__ep_hdhive_cms_owner_auth__",
        False,
    ):

        def _is_authorized(self: Any, account_id: Any = None) -> bool:
            account = _primary_account(self, account_id)
            if account is None:
                return False
            resolved_id = account.get("id")
            with _profile_lock(self):
                authorized = _cached_authorization(self, resolved_id)
                if authorized is not None:
                    return authorized
                try:
                    self._request_with_refresh("GET", "/me", account_id=resolved_id)
                    return True
                except Exception:
                    _remember_authorization(self, resolved_id, False)
                    return False

        plugin_cls._is_authorized = _mark(  # type: ignore[method-assign]
            _is_authorized,
            "__ep_hdhive_cms_owner_auth__",
        )
        statuses["authorized"] = "cms"
    else:
        statuses["authorized"] = (
            "missing" if original_authorized is None else "already"
        )

    original_dashboard_account = getattr(plugin_cls, "_dashboard_account", None)
    if original_dashboard_account is not None and not getattr(
        original_dashboard_account,
        "__ep_hdhive_cms_owner_dashboard__",
        False,
    ):

        @wraps(original_dashboard_account)
        def _dashboard_account(self: Any, account: dict[str, Any]):
            result = original_dashboard_account(self, account)
            if isinstance(result, dict):
                try:
                    authorized = bool(self._is_authorized(account.get("id")))
                except Exception:
                    authorized = False
                result["authorized"] = authorized
                if authorized:
                    snapshot_keys = (
                        ("profile", "quota", "vip")
                        if account.get("is_primary")
                        else ("profile",)
                    )
                    snapshots = result.get("snapshots") or {}
                    result["stale"] = any(
                        not isinstance(snapshots.get(key), dict)
                        or bool(snapshots[key].get("stale", True))
                        for key in snapshot_keys
                    )
            return result

        plugin_cls._dashboard_account = _mark(  # type: ignore[method-assign]
            _dashboard_account,
            "__ep_hdhive_cms_owner_dashboard__",
        )
        statuses["dashboard"] = "cms-authorized"
    else:
        statuses["dashboard"] = (
            "missing" if original_dashboard_account is None else "already"
        )

    original_refresh_snapshot = getattr(
        plugin_cls,
        "_refresh_account_snapshot",
        None,
    )
    if original_refresh_snapshot is not None and not getattr(
        original_refresh_snapshot,
        "__ep_hdhive_cms_profile_snapshot__",
        False,
    ):

        def _refresh_account_snapshot(
            self: Any,
            account_id: int,
            force: bool = False,
        ) -> None:
            if getattr(self, "enabled", True) is False:
                return None
            if _primary_account(self, account_id) is None:
                return None
            with _profile_lock(self):
                if not force and (
                    _cached_authorization(self, account_id) is False
                    or _snapshots_fresh(self, account_id)
                ):
                    return None
                try:
                    self._request_with_refresh("GET", "/me", account_id=account_id)
                except Exception as exc:
                    _remember_authorization(self, account_id, False)
                    logger.warning(
                        "[影巢] 刷新账号资料失败: account=%s, error=%s",
                        account_id,
                        exc,
                    )
            return None

        plugin_cls._refresh_account_snapshot = _mark(  # type: ignore[method-assign]
            _refresh_account_snapshot,
            "__ep_hdhive_cms_profile_snapshot__",
        )
        statuses["snapshot"] = "profile-derived"
    else:
        statuses["snapshot"] = (
            "missing" if original_refresh_snapshot is None else "already"
        )
    return statuses


def _patch_store(store_cls: type[Any]) -> dict[str, str]:
    statuses: dict[str, str] = {}

    original_get = getattr(store_cls, "get_account", None)
    if original_get is not None and not getattr(
        original_get,
        "__ep_hdhive_cms_public_get__",
        False,
    ):

        @wraps(original_get)
        def get_account(self: Any, account_id: Any = None, public: bool = False):
            account = original_get(self, account_id, True)
            return account if public else _refresh_compatible_account(account)

        store_cls.get_account = _mark(  # type: ignore[method-assign]
            get_account,
            "__ep_hdhive_cms_public_get__",
        )
        statuses["get"] = "refresh-compatible"
    else:
        statuses["get"] = "missing" if original_get is None else "already"

    original_list = getattr(store_cls, "list_accounts", None)
    if original_list is not None and not getattr(
        original_list,
        "__ep_hdhive_cms_refresh_list__",
        False,
    ):

        @wraps(original_list)
        def list_accounts(self: Any, public: bool = True):
            accounts = original_list(self, True)
            if public:
                return accounts
            if not isinstance(accounts, list):
                return accounts
            return [_refresh_compatible_account(account) for account in accounts]

        store_cls.list_accounts = _mark(  # type: ignore[method-assign]
            list_accounts,
            "__ep_hdhive_cms_refresh_list__",
        )
        statuses["list"] = "refresh-compatible"
    else:
        statuses["list"] = "missing" if original_list is None else "already"

    original_save = getattr(store_cls, "save_account", None)
    if original_save is not None and not getattr(
        original_save,
        "__ep_hdhive_cms_no_secret_save__",
        False,
    ):

        @wraps(original_save)
        def save_account(self: Any, *args: Any, **kwargs: Any):
            kwargs.pop("access_token", None)
            kwargs.pop("refresh_token", None)
            account_id = original_save(
                self,
                *args,
                access_token="",
                refresh_token="",
                **kwargs,
            )
            try:
                self.clear_tokens(int(account_id))
            except Exception:
                pass
            return account_id

        store_cls.save_account = _mark(  # type: ignore[method-assign]
            save_account,
            "__ep_hdhive_cms_no_secret_save__",
        )
        statuses["save"] = "secret-free"
    else:
        statuses["save"] = "missing" if original_save is None else "already"

    original_update = getattr(store_cls, "update_tokens", None)
    if original_update is not None and not getattr(
        original_update,
        "__ep_hdhive_cms_no_secret_update__",
        False,
    ):

        def update_tokens(self: Any, account_id: int, *args: Any, **kwargs: Any) -> None:
            del args, kwargs
            self.clear_tokens(int(account_id))

        store_cls.update_tokens = _mark(  # type: ignore[method-assign]
            update_tokens,
            "__ep_hdhive_cms_no_secret_update__",
        )
        statuses["update"] = "disabled"
    else:
        statuses["update"] = "missing" if original_update is None else "already"
    return statuses


def _patch_admin_search_command(plugin_cls: type[Any]) -> str:
    original = getattr(plugin_cls, "_on_admin_message", None)
    if original is None:
        return "missing"
    if getattr(original, "__ep_hdhive_search_alias__", False):
        return "already-patched"

    def _on_admin_message(
        self: Any,
        text: str,
        chat_id: Any,
        platform: Any = None,
    ):
        message = str(text or "").strip()
        match = _SEARCH_RE.search(message)
        if match:
            keyword = match.group(1).strip()
            if keyword:
                message = f"搜索 {keyword}"
        return original(self, message, chat_id, platform)

    _on_admin_message.__ep_hdhive_search_alias__ = True  # type: ignore[attr-defined]
    plugin_cls._on_admin_message = _on_admin_message  # type: ignore[method-assign]
    return "patched"


def _ensure_plugin_enabled() -> str:
    try:
        from app.plugins import get_plugin, set_plugin_enabled

        plugin = get_plugin("hdhive")
        if plugin is None:
            return "missing"
        if not getattr(plugin, "enabled", False):
            if set_plugin_enabled("hdhive", True) is False:
                return "enable-rejected"
            return "enabled"
        if hasattr(plugin, "on_enable") and not getattr(plugin, "_subscribed", False):
            plugin.on_enable()
            return "resubscribed"
        return "already-enabled"
    except Exception as exc:
        _log(
            "[EP-HDHIVE-CMS] enable skipped: "
            f"{type(exc).__name__}: {exc}"
        )
        return "error"


def install_hdhive_cms_plugin_patch(app: Any | None = None) -> bool:
    """Install CMS ownership across the vendor plugin and its store."""

    global _INSTALLED
    with _INSTALL_LOCK:
        install_global_transfer_folder_route(app)
        if _INSTALLED:
            return True
        if not gateway.owner_enabled():
            _log("[EP-HDHIVE-CMS] skipped reason=owner-mode-disabled")
            _INSTALLED = True
            return True
        try:
            from app.plugins import get_plugin
            from app.plugins.hdhive.plugin import HDHivePlugin
            from app.plugins.hdhive.storage import HDHiveStore
        except Exception as exc:
            _log(
                "[EP-HDHIVE-CMS] plugin import failed: "
                f"{type(exc).__name__}: {exc}"
            )
            return False

        plugin_status = _patch_plugin(HDHivePlugin)
        store_status = _patch_store(HDHiveStore)
        search_alias = _patch_admin_search_command(HDHivePlugin)

        cleared = 0
        synced = "unavailable"
        plugin = get_plugin("hdhive")
        if plugin is not None:
            cleared = _sanitize_all_accounts(plugin)
            try:
                account_id = _sync_public_account(plugin)
                synced = f"account:{account_id}" if account_id > 0 else "no-primary"
            except Exception as exc:
                synced = f"error:{type(exc).__name__}"
            plugin_state = _ensure_plugin_enabled()
        else:
            plugin_state = "missing"

        _INSTALLED = True
        _log(
            "[EP-HDHIVE-CMS] installed "
            f"request={plugin_status['request']} "
            f"refresh={plugin_status['refresh']} "
            f"save={plugin_status['save']} "
            f"headers={plugin_status['headers']} "
            f"authorized={plugin_status['authorized']} "
            f"dashboard={plugin_status['dashboard']} "
            f"snapshot={plugin_status['snapshot']} "
            f"store_get={store_status['get']} "
            f"store_list={store_status['list']} "
            f"store_save={store_status['save']} "
            f"store_update={store_status['update']} "
            f"search_alias={search_alias} "
            f"tokens_cleared={cleared} "
            f"metadata_sync={synced} "
            f"plugin={plugin_state}"
        )
        return True


__all__ = ["install_hdhive_cms_plugin_patch"]
