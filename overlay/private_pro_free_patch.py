"""Unconditional full-free-edition capability layer for MediaHub.

This module is imported by ``overlay.entry`` before ``app.main`` (and therefore
before its lifespan handler) is imported.  It removes the vendor Pro entitlement
path locally: no startup verification, no heartbeat thread, no online request,
no downgrade, and no "Pro 授权已失效" notification.  It intentionally does not
read ``EP_PRIVATE_MODE``; the behaviour is identical whether that variable is
unset, false, or true.
"""
from __future__ import annotations

import importlib
import inspect
import logging
import os
import re
import sqlite3
import time
from typing import Any

log = logging.getLogger(__name__)

PRO_EXPIRED_TITLE = "⚠️ Pro 授权已失效"
FREE_EDITION = "full-free"


def _always_true(*_args: Any, **_kwargs: Any) -> bool:
    return True


def _allow_dependency(*_args: Any, **_kwargs: Any) -> None:
    return None


def _noop(*_args: Any, **_kwargs: Any) -> None:
    return None


def _verify_ok(*_args: Any, **_kwargs: Any) -> bool:
    return True


def _activate_ok(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
    return {
        "status": "success",
        "message": "完整免费版无需激活",
        "data": {"expire_date": None, "pro_token": None},
    }


def _empty_env_key(*_args: Any, **_kwargs: Any) -> tuple[str, None]:
    return "", None


def _empty_sync(*_args: Any, **_kwargs: Any) -> tuple[str, str, bool]:
    return "", "full-free", False


def _pro_status(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
    return {"status": "pro", "expire_date": None, "last_checked": 0}


def _pro_license(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
    return {
        "license_key": "FREE-LOCAL",
        "machine_id": "LOCAL",
        "status": "pro",
        "expire_date": None,
        "last_checked": 0,
    }


def _local_server(timeout: Any = None) -> dict[str, Any]:
    return {"url": "local://free-edition", "name": "本地完整免费版", "is_fallback": False}


def _offline_call(endpoint: Any = None, payload: Any = None, timeout: Any = None) -> dict[str, Any]:
    return {
        "success": False,
        "data": None,
        "error": "完整免费版不连接授权服务器",
        "server": {"url": "local://free-edition", "name": "本地完整免费版", "is_fallback": False},
    }


async def _get_pro_status(user: Any = None) -> dict[str, Any]:
    return {
        "status": "success",
        "data": {
            "license": {
                "license_key": "FREE-LOCAL",
                "machine_id": "LOCAL",
                "status": "pro",
                "expire_date": None,
                "max_devices": 0,
                "current_devices": 0,
            },
            "device": {"current_devices": 0, "max_devices": 0},
            "server": {"url": "local://free-edition", "name": "本地完整免费版", "is_fallback": False},
        },
    }


async def _activate_pro(data: Any = None, user: Any = None) -> dict[str, Any]:
    return {"status": "success", "message": "完整免费版无需激活，所有功能已开放"}


async def _test_auth_server(type: Any = None, user: Any = None) -> dict[str, Any]:
    return {
        "status": "success",
        "data": {"success": False, "message": "完整免费版不连接授权服务器", "server": {"url": "local://free-edition", "name": "本地完整免费版", "is_fallback": False}},
    }


def _patch_function(module: Any, name: str, replacement: Any) -> bool:
    current = getattr(module, name, None)
    if not callable(current):
        return False
    if getattr(current, "__free_edition__", False):
        return True
    original_signature = inspect.signature(current)
    try:
        current.__code__ = replacement.__code__
        current.__defaults__ = replacement.__defaults__
        current.__kwdefaults__ = replacement.__kwdefaults__
        current.__signature__ = original_signature
        current.__free_edition__ = True
    except Exception:
        def replacement_wrapper(*args: Any, **kwargs: Any) -> Any:
            return replacement(*args, **kwargs)

        replacement_wrapper.__name__ = getattr(current, "__name__", name)
        replacement_wrapper.__qualname__ = getattr(current, "__qualname__", name)
        replacement_wrapper.__doc__ = getattr(current, "__doc__", None)
        replacement_wrapper.__signature__ = original_signature  # type: ignore[attr-defined]
        replacement_wrapper.__free_edition__ = True  # type: ignore[attr-defined]
        setattr(module, name, replacement_wrapper)
    return True


def _install_notification_guard() -> bool:
    """Drop only the exact legacy Pro-expiry notification at the DB writer."""
    try:
        database = importlib.import_module("app.core.database")
    except Exception:
        return False
    original = getattr(database, "add_sys_notification", None)
    if not callable(original) or getattr(original, "__free_edition_guard__", False):
        return False

    def guarded_add_sys_notification(*args: Any, **kwargs: Any) -> Any:
        title = kwargs.get("title")
        if title is None and len(args) >= 2:
            title = args[1]
        if str(title or "") == PRO_EXPIRED_TITLE:
            log.warning("[FREE-EDITION] suppressed legacy Pro license notification")
            return None
        return original(*args, **kwargs)

    guarded_add_sys_notification.__free_edition_guard__ = True  # type: ignore[attr-defined]
    database.add_sys_notification = guarded_add_sys_notification
    return True


def _patch_license_verification() -> int:
    try:
        module = importlib.import_module("app.core.license_verification")
    except Exception as exc:
        log.error("[FREE-EDITION] license module import failed: %s", exc)
        return 0
    patched = 0
    for name, replacement in (
        ("init_license_verification", _noop),
        ("verify_on_startup", _noop),
        ("start_heartbeat", _noop),
        ("heartbeat_loop", _noop),
        ("verify_license_online", _verify_ok),
        ("activate_license_online", _activate_ok),
        ("downgrade_to_free", _noop),
        ("update_license_status", _noop),
        ("_save_license_record", _noop),
        ("is_license_cached_valid", _always_true),
        ("get_license_status", _pro_status),
        ("get_license_key", lambda *a, **k: "FREE-LOCAL"),
        ("get_environment_license_key", _empty_env_key),
        ("sync_environment_license_key", _empty_sync),
    ):
        if _patch_function(module, name, replacement):
            patched += 1
    try:
        module.LICENSE_CONFIG.update(
            {
                "verify_on_startup": False,
                "heartbeat_interval": 10**9,
                "pending_retry_interval": 10**9,
                "fallback_on_error": True,
            }
        )
    except Exception:
        pass
    try:
        module.AUTH_SERVERS[:] = [{"url": "local://free-edition", "name": "本地完整免费版"}]
    except Exception:
        pass
    return patched


def _patch_security() -> int:
    patched = 0
    try:
        security = importlib.import_module("app.core.security")
    except Exception:
        return 0
    if _patch_function(security, "is_pro_active", _always_true):
        patched += 1
    if _patch_function(security, "verify_pro_status", _allow_dependency):
        patched += 1
    return patched


def _force_local_pro_state() -> bool:
    """Make the local editable install permanently licensed (idempotent)."""
    try:
        database = importlib.import_module("app.core.database")
        path = getattr(database, "SYSTEM_DB_PATH")
    except Exception as exc:
        log.error("[FREE-EDITION] cannot resolve system DB: %s", exc)
        return False
    try:
        conn = sqlite3.connect(path, timeout=15)
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS sys_license ("
                "license_key TEXT, machine_id TEXT, pro_token TEXT, "
                "status TEXT DEFAULT 'free', expire_date DATETIME, "
                "last_checked DATETIME DEFAULT CURRENT_TIMESTAMP)"
            )
            row = conn.execute("SELECT rowid FROM sys_license LIMIT 1").fetchone()
            if row:
                conn.execute(
                    "UPDATE sys_license SET status='pro', expire_date=NULL, "
                    "pro_token=NULL, last_checked=? WHERE rowid=?",
                    (time.time(), row[0]),
                )
            else:
                try:
                    machine_id = importlib.import_module("app.core.license").get_machine_id()
                except Exception:
                    machine_id = "LOCAL"
                conn.execute(
                    "INSERT INTO sys_license (license_key, machine_id, pro_token, status, expire_date, last_checked) "
                    "VALUES (?, ?, NULL, 'pro', NULL, ?)",
                    ("FREE-LOCAL", machine_id, time.time()),
                )
            conn.commit()
        finally:
            conn.close()
        return True
    except Exception as exc:
        log.error("[FREE-EDITION] cannot persist licensed state: %s", exc)
        return False


def _private_plugin_available(self: Any) -> bool:
    if getattr(self, "enabled", True) is False:
        return False
    store = getattr(self, "store", None)
    getter = getattr(store, "get_account", None)
    checker = getattr(self, "_is_authorized", None)
    if not callable(getter) or not callable(checker):
        return False
    try:
        account = getter(account_id=None, public=False)
        account_id = account.get("id") if isinstance(account, dict) else None
        return bool(account_id and checker(account_id))
    except Exception:
        return False


def _free_label(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    value = value.replace("Pro 专享", "完整功能").replace("Pro专享", "完整功能")
    value = value.replace("Premium", "完整功能")
    return re.sub(r"\bPRO\b|\bPro\b", "完整版", value)


def install_before_main() -> None:
    """Install the local entitlement policy before app.main is imported."""
    # Free edition is the default.  The vendor private-admin gate treats a
    # missing EP_PRIVATE_MODE as enabled, which would 404 /points, /shop and
    # /api/pro even though the licence layer is already free.  Only an explicit
    # EP_PRIVATE_MODE=true may opt in to that gate.
    os.environ.setdefault("EP_PRIVATE_MODE", "false")
    patched = _patch_license_verification() + _patch_security()
    guard = _install_notification_guard()
    log.info("[FREE-EDITION] pre-main policy installed patched=%s guard=%s", patched, guard)


def install_after_main(app: Any | None = None) -> bool:
    """Patch already-imported vendor modules and expose the free edition."""
    licensed = _force_local_pro_state()
    patched = 0
    for module_name in (
        "app.core.security",
        "app.routers.plugins",
        "app.routers.calendar",
        "app.routers.points",
        "app.routers.views",
        "app.routers.gaps",
        "app.routers.clients",
        "app.routers.users",
        "app.plugins.hdhive.plugin",
        "app.plugins.user_backup.plugin",
        "app.plugins.smart_collections.plugin",
        "app.plugins.auto_expire.plugin",
        "app.plugins.keep_alive.plugin",
        "app.services.user_bot_service",
    ):
        try:
            module = importlib.import_module(module_name)
        except Exception:
            continue
        for name in ("is_pro_active", "is_pro_user"):
            if _patch_function(module, name, _always_true):
                patched += 1
        if module_name == "app.routers.plugins" and _patch_function(module, "verify_pro_status", _allow_dependency):
            patched += 1
        if module_name == "app.routers.calendar" and _patch_function(module, "_check_pro_status", _always_true):
            patched += 1
        if module_name == "app.services.user_bot_service" and _patch_function(module, "_is_pro", _always_true):
            patched += 1

        user_bot = getattr(module, "UserBot", None)
        if user_bot is not None and callable(getattr(user_bot, "_is_pro", None)):
            user_bot._is_pro = lambda self: True
            patched += 1

        for cls_name in ("KeepAlivePlugin", "UserBackupPlugin", "SmartCollectionsPlugin", "AutoExpirePlugin"):
            cls = getattr(module, cls_name, None)
            if cls is not None and callable(getattr(cls, "_is_pro", None)):
                cls._is_pro = lambda self: True
                patched += 1

        if module_name == "app.plugins.hdhive.plugin":
            cls = getattr(module, "HDHivePlugin", None)
            if cls is not None:
                cls.is_available = _private_plugin_available
                patched += 1

    try:
        pro_router = importlib.import_module("app.routers.pro")
        for name, replacement in (
            ("get_available_server", _local_server),
            ("call_auth_server", _offline_call),
            ("activate_pro", _activate_pro),
            ("get_pro_status", _get_pro_status),
            ("test_auth_server", _test_auth_server),
        ):
            if _patch_function(pro_router, name, replacement):
                patched += 1
        try:
            pro_router.AUTH_SERVERS[:] = [{"url": "local://free-edition", "name": "本地完整免费版"}]
        except Exception:
            pass
    except Exception:
        pass

    try:
        license_module = importlib.import_module("app.core.license")
        _patch_function(license_module, "get_local_license_status", _pro_license)
    except Exception:
        pass

    try:
        registry_module = importlib.import_module("app.plugins")
        registry = getattr(registry_module, "_registry", {})
        plugins = registry.values() if isinstance(registry, dict) else registry_module.get_all_plugins()
        for plugin in plugins or []:
            if not isinstance(plugin, dict):
                for attr in ("description", "display_name"):
                    if hasattr(plugin, attr):
                        try:
                            setattr(plugin, attr, _free_label(getattr(plugin, attr)))
                        except Exception:
                            pass
            if isinstance(plugin, dict):
                for key in ("description", "display_name"):
                    if key in plugin:
                        plugin[key] = _free_label(plugin.get(key))
                if "pro_only" in plugin:
                    plugin["pro_only"] = False
                    patched += 1
            elif hasattr(plugin, "pro_only"):
                plugin.pro_only = False
                patched += 1
    except Exception:
        pass

    try:
        views = importlib.import_module("app.routers.views")
        cache = getattr(views, "_common_vars_cache", None)
        if not isinstance(cache, dict):
            cache = {}
            views._common_vars_cache = cache
        cache.update({"is_pro": True, "private_edition": True, "free_edition": True, "ts": time.time()})
        patched += 1
    except Exception:
        pass

    if app is not None:
        setattr(app.state, "mediahub_private_edition", True)
        setattr(app.state, "mediahub_private_capabilities", "local-free")
        setattr(app.state, "mediahub_licensed", True)
        setattr(app.state, "mediahub_pro", True)
    log.info("[FREE-EDITION] full-free policy installed licensed=%s patched=%s", licensed, patched)
    return True
