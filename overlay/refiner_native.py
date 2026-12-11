"""Embed Media Refiner engine natively into EmbyPulse (no HTTP bridge).

- Uses official episode-group APIs with the Media Refiner extension engine
- Serves quality/subscribe APIs under /api/refiner/*
- Serves EP-styled shell pages for /refine* while reusing MR frontend assets
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from fastapi import Depends, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.routing import APIRoute
from fastapi.staticfiles import StaticFiles

logger = logging.getLogger(__name__)

ENGINE_ROOT = Path(__file__).resolve().parent / "refiner_engine"
STATIC_DIR = ENGINE_ROOT / "static"
TEMPLATE_DIR = ENGINE_ROOT / "templates"

_REFINER_CALLBACK_EXACT = frozenset(
    {
        "back_to_list",
        "batch_approve_all",
        "batch_smart_approve",
        "batch_clear_all",
        "rule_run_all",
        "rule_refresh",
        "done",
    }
)
_REFINER_CALLBACK_PREFIXES = (
    "sel_rev:",
    "review_approve:",
    "review_reject:",
    "review_ignore:",
    "rule_info:",
    "rule_run:",
)
_REFINER_COMMANDS = frozenset(
    {
        "/scan",
        "/run",
        "/rules",
        "/reviews",
        "/logs",
        "/reset",
        "/unlock",
        "/clear",
        "/status",
    }
)


def _is_refiner_callback(data: Any) -> bool:
    value = str(data or "")
    return value in _REFINER_CALLBACK_EXACT or value.startswith(
        _REFINER_CALLBACK_PREFIXES
    )


def _normalize_refiner_command(text: Any) -> str | None:
    value = str(text or "").strip()
    if not value.startswith("/"):
        return None
    parts = value.split(maxsplit=1)
    command = parts[0].split("@", 1)[0].lower()
    if command not in _REFINER_COMMANDS:
        return None
    return command if len(parts) == 1 else f"{command} {parts[1]}"


def _close_coroutine(coro: Any) -> None:
    close = getattr(coro, "close", None)
    if callable(close):
        close()


def _submit_refiner_coroutine(app: Any, coro: Any, label: str) -> bool:
    loop = getattr(app.state, "ep_refiner_tg_loop", None)
    if loop is None or not loop.is_running():
        _close_coroutine(coro)
        logger.warning("[EP-REFINER-NATIVE] tg_dispatch_unavailable label=%s", label)
        return False
    try:
        future = asyncio.run_coroutine_threadsafe(coro, loop)
    except Exception as exc:
        _close_coroutine(coro)
        logger.warning(
            "[EP-REFINER-NATIVE] tg_dispatch_submit_failed label=%s err=%s",
            label,
            exc,
        )
        return False

    def _done(result: Any) -> None:
        try:
            result.result()
        except Exception as exc:
            logger.warning(
                "[EP-REFINER-NATIVE] tg_dispatch_failed label=%s err=%s",
                label,
                exc,
            )

    future.add_done_callback(_done)
    return True


def _install_refiner_tg_bridge(
    app: Any, notification_bot_cls: type[Any] | None = None
) -> bool:
    """Route Refiner TG actions through the host bot's single getUpdates owner."""
    if notification_bot_cls is None:
        from app.services.bot_service import NotificationBot

        notification_bot_cls = NotificationBot

    if getattr(notification_bot_cls, "__ep_refiner_tg_bridge__", False):
        app.state.ep_refiner_tg_bridge = "installed"
        return True

    original_callback = notification_bot_cls._handle_callback
    original_message = notification_bot_cls._handle_message

    def handle_callback(bot_self: Any, callback_query: Any) -> Any:
        data = (
            callback_query.get("data", "")
            if isinstance(callback_query, Mapping)
            else ""
        )
        if not _is_refiner_callback(data):
            return original_callback(bot_self, callback_query)

        notifier = getattr(app.state, "ep_refiner_tg_notifier", None)
        if notifier is None:
            logger.warning("[EP-REFINER-NATIVE] tg_callback_notifier_unavailable")
            return None
        _submit_refiner_coroutine(
            app,
            notifier._process_callback(dict(callback_query)),
            "callback",
        )
        return None

    def handle_message(
        bot_self: Any, text: Any, chat_id: Any, platform: Any
    ) -> Any:
        command = (
            _normalize_refiner_command(text)
            if str(platform or "").lower() == "tg"
            else None
        )
        if command is None:
            return original_message(bot_self, text, chat_id, platform)

        notifier = getattr(app.state, "ep_refiner_tg_notifier", None)
        if notifier is None:
            logger.warning("[EP-REFINER-NATIVE] tg_command_notifier_unavailable")
            return None
        _submit_refiner_coroutine(
            app,
            notifier._handle_command(
                {
                    "text": command,
                    "chat": {"id": chat_id, "type": "private"},
                }
            ),
            "command",
        )
        return None

    handle_callback.__ep_refiner_tg_bridge__ = True  # type: ignore[attr-defined]
    handle_message.__ep_refiner_tg_bridge__ = True  # type: ignore[attr-defined]
    notification_bot_cls._handle_callback = handle_callback
    notification_bot_cls._handle_message = handle_message
    notification_bot_cls.__ep_refiner_tg_bridge__ = True
    app.state.ep_refiner_tg_bridge = "installed"
    logger.info(
        "[EP-REFINER-NATIVE] telegram_bridge=installed getupdates_owner=notification_bot"
    )
    return True


def _remove_prefix_routes(
    app: Any,
    prefix: str,
    keep_marker: str | None = None,
    keep_paths: set[str] | None = None,
) -> int:
    routes = list(getattr(app.router, "routes", []) or [])
    kept = []
    removed = 0
    preserved_paths = keep_paths or set()
    for route in routes:
        path = getattr(route, "path", None)
        if isinstance(path, str) and path in preserved_paths:
            kept.append(route)
            continue
        if isinstance(route, APIRoute) and isinstance(path, str) and path.startswith(prefix):
            endpoint = getattr(route, "endpoint", None)
            if keep_marker and endpoint is not None and getattr(endpoint, keep_marker, False):
                kept.append(route)
                continue
            # also keep if route itself marked
            if keep_marker and getattr(route, keep_marker, False):
                kept.append(route)
                continue
            removed += 1
            continue
        # Static mounts / other route types with same path prefix
        if path == prefix or (isinstance(path, str) and path.startswith(prefix.rstrip("/") + "/")):
            name = getattr(route, "name", "") or ""
            if keep_marker and keep_marker in name:
                kept.append(route)
                continue
            # only remove exact API-ish collisions we manage
            if prefix.startswith("/api/") and isinstance(route, APIRoute):
                removed += 1
                continue
        kept.append(route)
    app.router.routes = kept
    return removed


def _mark_router_endpoints(router: Any, marker: str = "__ep_refiner_native__") -> None:
    for route in getattr(router, "routes", []) or []:
        endpoint = getattr(route, "endpoint", None)
        if endpoint is not None:
            try:
                setattr(endpoint, marker, True)
            except Exception:
                pass
        try:
            setattr(route, marker, True)
        except Exception:
            pass


async def _startup_engine(app: Any) -> None:
    """Initialize DB + background schedulers once."""
    if getattr(app.state, "ep_refiner_native_started", False):
        return
    from overlay.refiner_engine.bootstrap import apply_host_env_aliases, ensure_db_seed_from_legacy
    from overlay.refiner_engine.database import init_db
    from overlay.refiner_engine.log_buffer import init_logging

    apply_host_env_aliases()
    ensure_db_seed_from_legacy()
    init_logging()
    await init_db()

    # Optional cleanup/schedulers from MR
    try:
        from overlay.refiner_engine.routers import subscribe

        removed_reviews = await subscribe.reconcile_pending_reviews()
        if removed_reviews:
            logger.info("[EP-REFINER-NATIVE] removed_duplicate_reviews=%s", removed_reviews)
        removed_stale = await subscribe.prune_stale_pending_reviews(force=True)
        if removed_stale:
            logger.info("[EP-REFINER-NATIVE] removed_stale_reviews=%s", removed_stale)
        subscribe.start_cron_scheduler()
    except Exception as exc:
        logger.warning("[EP-REFINER-NATIVE] subscribe_start_failed: %s", exc)

    try:
        from overlay.refiner_engine.routers.scan import start_scheduler

        start_scheduler()
    except Exception as exc:
        logger.warning("[EP-REFINER-NATIVE] scan_scheduler_failed: %s", exc)

    # The host NotificationBot exclusively owns getUpdates. Refiner only hooks
    # its callback/command namespaces into that dispatcher.
    try:
        from overlay.refiner_engine.services.telegram import TelegramNotifier

        app.state.ep_refiner_tg_loop = asyncio.get_running_loop()
        app.state.ep_refiner_tg_notifier = TelegramNotifier()
        app.state.ep_refiner_tg_task = None
        _install_refiner_tg_bridge(app)
        app.state.ep_refiner_tg_mode = "notification_bot_dispatch"
        logger.info(
            "[EP-REFINER-NATIVE] telegram_callbacks=notification_bot_dispatch "
            "second_poller=disabled"
        )
    except Exception as exc:
        app.state.ep_refiner_tg_mode = "disabled"
        logger.warning("[EP-REFINER-NATIVE] telegram_bridge_failed: %s", exc)

    app.state.ep_refiner_native_started = True
    print("[EP-REFINER-NATIVE] engine_started", flush=True)



def _ep_template_response(request: Request, template_name: str, *, active: str, title: str, extra: dict | None = None):
    """Render an EmbyPulse layout template with common vars."""
    from app.routers import views

    templates = getattr(views, "templates", None)
    get_common_vars = getattr(views, "get_common_vars", None)
    if templates is None or not callable(get_common_vars):
        raise RuntimeError("EmbyPulse templates unavailable")

    ctx = get_common_vars(request, active)
    if not isinstance(ctx, dict):
        ctx = {}
    ctx.update(
        {
            "request": request,
            "active_page": active,
            "page_title": title,
            "version": ctx.get("version")
            or getattr(views, "APP_VERSION", None)
            or os.getenv("APP_VERSION", "1.1.5"),
        }
    )
    if ctx.get("user_permissions") is None:
        ctx["user_permissions"] = []
    if extra:
        ctx.update(extra)
    return templates.TemplateResponse(template_name, ctx)


async def _refine_config_context() -> dict:
    """Provide config + movie libraries expected by refine_config.html."""
    try:
        from overlay.refiner_engine.config import settings
        from overlay.refiner_engine.services.emby import EmbyClient

        data = {
            "emby_host": settings.emby_host,
            "emby_api_key": "已设置" if settings.emby_api_key else "",
            "moviepilot_url": settings.moviepilot_url,
            "moviepilot_token": "已设置" if settings.moviepilot_token else "",
            "hdhive_source": "system_plugin",
            "cloud115_cookie": "已设置" if settings.cloud115_cookie else "",
            "cloud115_folder_id": settings.cloud115_folder_id,
            "clouddrive_url": settings.clouddrive_url,
            "clouddrive_token": "已设置" if settings.clouddrive_token else "",
            "proxy": settings.proxy,
            "tg_bot_token": "已设置" if settings.tg_bot_token else "",
            "tg_chat_id": settings.tg_chat_id,
            "tg_notify_events": settings.tg_notify_events,
            "scan_schedule": settings.scan_schedule,
            "exclude_library_ids": settings.exclude_library_ids,
        }

        libraries: list[dict] = []
        excluded_set = {
            x.strip() for x in str(settings.exclude_library_ids or "").split(",") if x.strip()
        }
        try:
            ec = EmbyClient()
            raw_libs = await ec.get_libraries()
            for lib in raw_libs:
                if lib.get("CollectionType") != "movies":
                    continue
                lib_id = str(lib.get("ItemId") or "")
                libraries.append(
                    {
                        "id": lib_id,
                        "name": lib.get("Name") or "",
                        "excluded": lib_id in excluded_set,
                    }
                )
            await ec.close()
        except Exception as exc:
            logger.debug("[EP-REFINER-NATIVE] libraries_load_failed: %s", exc)

        return {"config": data, "libraries": libraries}
    except Exception as exc:
        logger.warning("[EP-REFINER-NATIVE] config_context_failed: %s", exc)
        return {"config": {}, "libraries": []}



def install_refiner_native(app: Any | None = None) -> bool:
    try:
        if app is None:
            from app.main import app as main_app

            app = main_app
        try:
            # APP_VERSION is authoritative for the visible version badge.
            from app.routers import views as _ep_views

            _ep_views.APP_VERSION = os.getenv("APP_VERSION") or "1.1.5"
        except Exception:
            pass
        from app.core.deps import require_admin
        from overlay.refine_permissions import register_refine_permission, require_refine_permission

        register_refine_permission()

        if getattr(app.state, "ep_refiner_native", None) == "installed":
            return True

        # Ensure package importable as overlay.refiner_engine.*
        from overlay.refiner_engine.bootstrap import apply_host_env_aliases, ensure_db_seed_from_legacy
        from overlay.refiner_engine.routers import (
            agent_hdhive,
            config as config_router,
            download,
            gaps,
            items,
            logs,
            scan,
            search,
            subscribe,
            telegram,
        )

        apply_host_env_aliases()
        ensure_db_seed_from_legacy()

        from overlay.official_gap_adapter import GROUP_PATHS, attach
        # Retain upstream group configuration/preview; all scans and transfers
        # use the existing shared Refiner cache and extensions.
        removed_gaps = _remove_prefix_routes(
            app,
            "/api/gaps",
            keep_paths={"/api/gaps/115/folders", *GROUP_PATHS},
        )
        _mark_router_endpoints(gaps.router)
        # Protect all embedded engine APIs with EmbyPulse admin auth.
        app.include_router(gaps.router, dependencies=[Depends(require_admin)])
        attach(app)

        # Quality / subscribe / transfer APIs under /api/refiner/*
        for mod in (scan, items, search, download, config_router, logs, subscribe, telegram):
            _mark_router_endpoints(mod.router)
            app.include_router(mod.router, dependencies=[Depends(require_refine_permission)])

        # Hermes machine API: token auth only (no browser admin session).
        _mark_router_endpoints(agent_hdhive.router)
        app.include_router(agent_hdhive.router)

        # Static assets
        if STATIC_DIR.exists():
            # Remove old mount if any
            app.mount(
                "/refiner-static",
                StaticFiles(directory=str(STATIC_DIR)),
                name="ep_refiner_native_static",
            )


        # Direct EmbyPulse pages (no iframe)
        @app.get("/refine", include_in_schema=False)
        async def refine_page(request: Request, actor: Any = Depends(require_refine_permission)):
            del actor
            return _ep_template_response(
                request,
                "refine_plans.html",
                active="refine",
                title="订阅洗版",
                extra={"refine_tab": "plans"},
            )

        @app.get("/refine/items", include_in_schema=False)
        async def refine_items_page(request: Request, actor: Any = Depends(require_refine_permission)):
            # 质量洗版页已移除，统一回到订阅洗版
            del request, actor
            return HTMLResponse('<script>location.replace("/refine")</script>')

        @app.get("/refine/history", include_in_schema=False)
        async def refine_history_page(request: Request, actor: Any = Depends(require_refine_permission)):
            # 历史改为弹窗，独立页面统一回到订阅洗版并自动打开
            del request, actor
            return HTMLResponse('<script>location.replace("/refine?history=1")</script>')

        @app.get("/refine/config", include_in_schema=False)
        async def refine_config_page(request: Request, actor: Any = Depends(require_refine_permission)):
            # 设置改为弹窗，独立页面统一回到订阅洗版并自动打开
            del request, actor
            return HTMLResponse('<script>location.replace("/refine?settings=1")</script>')

        # Backward-compatible aliases previously used by iframe bridge
        @app.get("/refiner-ui/plans", include_in_schema=False)
        async def refine_ui_plans_alias(actor: Any = Depends(require_refine_permission)):
            return HTMLResponse('<script>location.replace("/refine")</script>')

        @app.get("/refiner-ui/items", include_in_schema=False)
        async def refine_ui_items_alias(actor: Any = Depends(require_refine_permission)):
            return HTMLResponse('<script>location.replace("/refine")</script>')

        @app.get("/refiner-ui/history", include_in_schema=False)
        async def refine_ui_history_alias(actor: Any = Depends(require_refine_permission)):
            return HTMLResponse('<script>location.replace("/refine?history=1")</script>')

        @app.get("/refiner-ui/config", include_in_schema=False)
        async def refine_ui_config_alias(actor: Any = Depends(require_refine_permission)):
            return HTMLResponse('<script>location.replace("/refine?settings=1")</script>')

        # Keep /gaps/advanced as alias to local gaps page (no second system)
        # Keep /gaps/advanced as alias to local gaps page (no second system)
        @app.get("/gaps/advanced", include_in_schema=False)
        async def gaps_advanced_alias() -> HTMLResponse:
            # Unified gaps page; advanced engine is now native under /gaps.
            return HTMLResponse('<script>location.replace("/gaps")</script>')

        @app.get("/api/refiner/health", include_in_schema=False)
        async def refiner_health(actor: Any = Depends(require_refine_permission)) -> dict[str, Any]:
            del actor
            try:
                await _startup_engine(app)
            except Exception:
                pass
            from overlay.refiner_engine.config import settings

            db = Path(str(settings.db_path))
            return {
                "status": "success",
                "mode": "native",
                "db_path": str(db),
                "db_exists": db.exists(),
                "db_size": db.stat().st_size if db.exists() else 0,
                "emby_host": settings.emby_host,
                "moviepilot": bool(settings.moviepilot_url),
                "telegram_mode": getattr(
                    app.state, "ep_refiner_tg_mode", "not_started"
                ),
            }

        # startup hook (register + best-effort eager kick)
        async def _ep_refiner_native_startup() -> None:
            try:
                await _startup_engine(app)
            except Exception as exc:  # pragma: no cover
                logger.error("[EP-REFINER-NATIVE] startup_failed: %s", exc)
                print(f"[EP-REFINER-NATIVE] startup_failed: {exc}", flush=True)

        async def _ep_refiner_native_shutdown() -> None:
            try:
                from overlay.refiner_engine.routers import subscribe

                await subscribe.shutdown_subscribe_background_tasks()
            except Exception as exc:  # pragma: no cover
                logger.debug("[EP-REFINER-NATIVE] subscribe_stop_failed: %s", exc)
            notifier = getattr(app.state, "ep_refiner_tg_notifier", None)
            if notifier is not None:
                try:
                    await notifier.close()
                except Exception as exc:  # pragma: no cover
                    logger.debug("[EP-REFINER-NATIVE] tg_close_failed: %s", exc)
            app.state.ep_refiner_tg_notifier = None
            app.state.ep_refiner_tg_loop = None

        if not getattr(app.state, "_ep_refiner_native_startup_hook", False):
            app.add_event_handler("startup", _ep_refiner_native_startup)
            app.add_event_handler("shutdown", _ep_refiner_native_shutdown)
            app.state._ep_refiner_native_startup_hook = True

        # If install happens after event loop start, kick once in background.
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running() and not getattr(app.state, "ep_refiner_native_started", False):
                loop.create_task(_ep_refiner_native_startup())
        except Exception:
            pass

        app.state.ep_refiner_native = "installed"
        msg = f"[EP-REFINER-NATIVE] installed removed_gaps_routes={removed_gaps} engine={ENGINE_ROOT}"
        logger.info(msg)
        print(msg, flush=True)
        return True
    except Exception as exc:
        logger.error("[EP-REFINER-NATIVE] install_failed: %s", exc)
        print(f"[EP-REFINER-NATIVE] install_failed: {exc}", flush=True)
        try:
            if app is not None:
                app.state.ep_refiner_native = "failed"
        except Exception:
            pass
        return False
