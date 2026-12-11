"""Block Telegram ingress (library-arrival) notifications for selected libraries.

Complements the mosaic overlay in ``notification_fix_patch``: the mosaic keeps
delivery but hides posters behind a spoiler, while this patch lets an
administrator silence delivery entirely for chosen Emby virtual libraries.

The suppression wraps the single notification funnel
(``notification_fix_patch._run_library_handler_with_filter``) so every wrapped
handler and event subscriber is covered.  Library resolution is fail-closed:
when Emby cannot confirm which library an item belongs to, the notification is
deferred to a bounded retry queue instead of being published as if it belonged
to an allowed library.
"""

from __future__ import annotations

import logging
import re
import threading
from typing import Any

from fastapi import Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator

logger = logging.getLogger("uvicorn")

ROUTE_PATH = "/api/bot/library-block-notify/libraries"
CONFIG_KEY = "library_notify_blocked_library_ids"
_LIBRARY_ID_RE = re.compile(r"^[A-Za-z0-9._:-]{1,256}$")
_MAX_BLOCKED_LIBRARIES = 250
_LOCK = threading.RLock()
_INSTALLED = False


class BlockedLibraryIdsPayload(BaseModel):
    """The stable Emby virtual-library IDs whose notifications are silenced."""

    model_config = ConfigDict(extra="forbid")

    blocked_library_ids: list[str] = Field(default_factory=list)

    @field_validator("blocked_library_ids", mode="before")
    @classmethod
    def normalize_ids(cls, value: Any) -> list[str]:
        return normalize_blocked_library_ids(value)


def normalize_blocked_library_ids(value: Any) -> list[str]:
    """Validate, deduplicate, and stably order blocked virtual-library IDs."""

    raw_values: Any = value
    if isinstance(raw_values, str):
        try:
            import json

            raw_values = json.loads(raw_values)
        except (TypeError, ValueError, json.JSONDecodeError):
            raw_values = []
    if raw_values is None:
        return []
    if not isinstance(raw_values, (list, tuple, set, frozenset)):
        raise ValueError("媒体库选择格式无效")

    values: list[str] = []
    seen: set[str] = set()
    for raw in raw_values:
        candidate = str(raw or "").strip()
        if not _LIBRARY_ID_RE.fullmatch(candidate):
            raise ValueError("媒体库标识无效")
        if candidate in seen:
            continue
        seen.add(candidate)
        values.append(candidate)
        if len(values) > _MAX_BLOCKED_LIBRARIES:
            raise ValueError("最多可屏蔽 250 个媒体库")
    return values


def blocked_library_ids(cfg: Any) -> set[str]:
    """Read the persisted blocked-library set for TG ingress notifications."""

    try:
        raw = cfg.get(CONFIG_KEY, [])
    except Exception:
        raw = []
    try:
        return set(normalize_blocked_library_ids(raw))
    except ValueError:
        logger.warning("[EP-LIBRARY-BLOCK] invalid_block_config_ignored")
        return set()


def save_blocked_library_ids(cfg: Any, ids: Any) -> list[str]:
    """Persist the blocked-library set and return the normalized selection."""

    normalized = normalize_blocked_library_ids(ids)
    setter = getattr(cfg, "set", None)
    if not callable(setter):
        raise RuntimeError("机器人配置存储不可用")
    setter(CONFIG_KEY, normalized)
    return normalized


def _resolve_library_ids_with(resolve_for_event: Any):
    """Adapt a single-library resolver to the deferred retry signature."""

    def resolve(data: Any, event_type: str) -> set[str]:
        library_id = resolve_for_event(data, event_type)
        return {str(library_id)} if library_id else set()

    return resolve


def _patch_notification_funnel(module: Any, cfg: Any) -> bool:
    """Wrap the shared library-notify funnel with the blocked-library check."""

    original = getattr(module, "_run_library_handler_with_filter", None)
    if not callable(original):
        raise RuntimeError("入库通知处理漏斗不可用")
    if getattr(original, "__ep_library_block_notify__", False):
        return False

    resolve_for_event = getattr(module, "_resolve_library_for_event", None)
    if not callable(resolve_for_event):
        raise RuntimeError("入库通知媒体库解析器不可用")
    notification_cfg = getattr(module, "_notification_cfg", None)

    def blocked_first(
        handler: Any,
        data: Any,
        event_type: str,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        config = kwargs.get("config")
        if config is None and callable(notification_cfg):
            try:
                config = notification_cfg()
            except Exception:
                config = None
        blocked = blocked_library_ids(config if config is not None else cfg)
        if blocked:
            try:
                from .library_block_guard import resolve_now

                library_id = resolve_now(resolve_for_event, data, event_type)
            except Exception:
                logger.exception("[EP-LIBRARY-BLOCK] resolve_unexpected_error")
                from .library_block_guard import defer as defer_library_block

                return defer_library_block(
                    handler,
                    data,
                    event_type,
                    args,
                    kwargs,
                    resolve=_resolve_library_ids_with(resolve_for_event),
                    blocked=blocked,
                    emit=original,
                    reason="resolve_unexpected_error",
                )
            if library_id and library_id in blocked:
                logger.info(
                    "[EP-LIBRARY-BLOCK] notification_suppressed event=%s library=%s",
                    event_type,
                    library_id,
                )
                return None
        return original(handler, data, event_type, *args, **kwargs)

    blocked_first.__ep_library_block_notify__ = True  # type: ignore[attr-defined]
    blocked_first.__ep_library_block_notify_original__ = original  # type: ignore[attr-defined]
    module._run_library_handler_with_filter = blocked_first
    return True


def _route_methods(app: Any, path: str) -> set[str]:
    methods: set[str] = set()
    for route in getattr(app, "routes", ()) or ():
        if getattr(route, "path", None) == path:
            methods.update(getattr(route, "methods", None) or set())
    return methods


def install_library_block_notify_patch(app: Any | None = None) -> bool:
    """Install the selector API and the ingress notification block filter."""

    global _INSTALLED
    if app is None:
        from app.main import app as main_app

        app = main_app

    try:
        from app.core.config import cfg
        from app.core.deps import require_admin

        from . import notification_fix_patch as notification_fix
        from .playback_library_filter_patch import _runtime_resolver

        handler_wrapped = _patch_notification_funnel(notification_fix, cfg)

        methods = _route_methods(app, ROUTE_PATH)
        if "GET" not in methods:

            def get_library_block_notify_libraries() -> JSONResponse:
                try:
                    libraries = _runtime_resolver().libraries()
                except Exception as exc:
                    logger.warning(
                        "[EP-LIBRARY-BLOCK] settings_library_list_failed err=%s",
                        type(exc).__name__,
                    )
                    return JSONResponse(
                        {"status": "error", "message": "媒体库列表暂不可读取，请稍后重试"},
                        status_code=503,
                        headers={"Cache-Control": "no-store"},
                    )
                return JSONResponse(
                    {
                        "status": "success",
                        "data": {
                            "libraries": [
                                library.as_public_dict() for library in libraries
                            ],
                            "blocked_library_ids": sorted(blocked_library_ids(cfg)),
                        },
                    },
                    headers={"Cache-Control": "no-store"},
                )

            app.add_api_route(
                ROUTE_PATH,
                get_library_block_notify_libraries,
                methods=["GET"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="get_library_block_notify_libraries",
            )

        if "POST" not in methods:

            def save_library_block_notify_libraries(
                payload: BlockedLibraryIdsPayload,
            ) -> JSONResponse:
                try:
                    saved = save_blocked_library_ids(
                        cfg,
                        payload.blocked_library_ids,
                    )
                    return JSONResponse(
                        {
                            "status": "success",
                            "data": {
                                "blocked_library_ids": saved,
                            },
                        },
                        headers={"Cache-Control": "no-store"},
                    )
                except ValueError as exc:
                    return JSONResponse(
                        {"status": "error", "message": str(exc)},
                        status_code=422,
                        headers={"Cache-Control": "no-store"},
                    )
                except Exception:
                    logger.exception("[EP-LIBRARY-BLOCK] settings_save_failed")
                    return JSONResponse(
                        {"status": "error", "message": "屏蔽入库通知规则保存失败"},
                        status_code=503,
                        headers={"Cache-Control": "no-store"},
                    )

            app.add_api_route(
                ROUTE_PATH,
                save_library_block_notify_libraries,
                methods=["POST"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="save_library_block_notify_libraries",
            )

        _INSTALLED = True
        app.state.ep_library_block_notify_patch = "installed"
        logger.info(
            "[EP-LIBRARY-BLOCK] patch_installed handler_wrapped=%s",
            handler_wrapped,
        )
        print(
            f"[EP-LIBRARY-BLOCK] patch_installed handler_wrapped={handler_wrapped}",
            flush=True,
        )
        return True
    except Exception as exc:
        logger.exception("[EP-LIBRARY-BLOCK] install_failed")
        try:
            app.state.ep_library_block_notify_patch = "failed"
        except Exception:
            pass
        print(f"[EP-LIBRARY-BLOCK] install_failed: {type(exc).__name__}", flush=True)
        return False


__all__ = [
    "CONFIG_KEY",
    "BlockedLibraryIdsPayload",
    "blocked_library_ids",
    "install_library_block_notify_patch",
    "normalize_blocked_library_ids",
    "save_blocked_library_ids",
]
