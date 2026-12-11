"""Runtime safety helpers for the library notification patch.

``notification_fix_patch`` owns the Webhook-first queue and Telegram delivery
implementation. This companion patch keeps the remaining vendor side effects
from blocking that path and prevents the settings page from restarting the
library daemon for masked, unchanged credentials.
"""

from __future__ import annotations

import inspect
import json
import logging
import threading
import time
from collections.abc import Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

HEARTBEAT_PATH = Path("/tmp/ep_library_notify_heartbeat.json")
_SIDE_EFFECT_EXECUTOR = ThreadPoolExecutor(
    max_workers=2,
    thread_name_prefix="ep-library-side-effect",
)
_STATE_LOCK = threading.Lock()
_STATE: dict[str, Any] = {
    "side_effect_submitted": 0,
    "side_effect_completed": 0,
}
_INFLIGHT_SIDE_EFFECTS: set[tuple[int, str, str]] = set()
_INSTALLED = False


def _log(message: str, *, level: int = logging.INFO) -> None:
    logger.log(level, message)
    print(message, flush=True)


def _write_heartbeat(**extra: Any) -> None:
    with _STATE_LOCK:
        payload = {
            "ts": time.time(),
            "iso": time.strftime("%Y-%m-%d %H:%M:%S"),
            **_STATE,
            **extra,
        }
    try:
        HEARTBEAT_PATH.write_text(
            json.dumps(payload, ensure_ascii=False),
            encoding="utf-8",
        )
    except Exception:
        pass


def _group_library_items(items: Sequence[Any]) -> list[list[dict[str, Any]]]:
    """Match the vendor grouping rules while keeping insertion order."""

    groups: dict[str, list[dict[str, Any]]] = {}
    for index, raw_item in enumerate(items):
        if not isinstance(raw_item, Mapping):
            continue
        item = dict(raw_item)
        item_type = str(item.get("Type") or "")
        item_id = str(item.get("Id") or "")
        series_id = str(item.get("SeriesId") or "")

        if item_type in {"Episode", "Season"} and series_id:
            group_id = f"series:{series_id}"
        elif item_type == "Series" and item_id:
            group_id = f"series:{item_id}"
        elif item_id:
            group_id = f"item:{item_id}"
        else:
            group_id = f"unknown:{index}"
        groups.setdefault(group_id, []).append(item)
    return list(groups.values())


def _patch_request_side_effects(system_daemon: type[Any]) -> None:
    original = system_daemon._auto_finish_request
    if getattr(original, "__ep_library_side_effect_deferred__", False):
        return

    def auto_finish_request(
        self: Any,
        tmdb_id: Any,
        season: Any = None,
    ) -> None:
        if not tmdb_id:
            return
        key = (id(self), str(tmdb_id), str(season))
        with _STATE_LOCK:
            if key in _INFLIGHT_SIDE_EFFECTS:
                return
            _INFLIGHT_SIDE_EFFECTS.add(key)
            _STATE["side_effect_submitted"] += 1

        def _run() -> None:
            try:
                original(self, tmdb_id, season)
            except Exception as exc:
                _log(
                    "[EP-LIBNOTIFY] request_side_effect_failed "
                    f"error={type(exc).__name__}: {exc}",
                    level=logging.WARNING,
                )
            finally:
                with _STATE_LOCK:
                    _INFLIGHT_SIDE_EFFECTS.discard(key)
                    _STATE["side_effect_completed"] += 1
                _write_heartbeat(state="side_effect_complete")

        try:
            _SIDE_EFFECT_EXECUTOR.submit(_run)
        except Exception as exc:
            with _STATE_LOCK:
                _INFLIGHT_SIDE_EFFECTS.discard(key)
            _log(
                "[EP-LIBNOTIFY] request_side_effect_submit_failed "
                f"error={type(exc).__name__}: {exc}",
                level=logging.WARNING,
            )

    auto_finish_request.__ep_library_side_effect_deferred__ = True  # type: ignore[attr-defined]
    system_daemon._auto_finish_request = auto_finish_request


def _runtime_signature(module: Any) -> tuple[str, ...]:
    cfg = getattr(module, "cfg", None)
    keys = (
        "enable_bot",
        "tg_bot_token",
        "wecom_corpid",
        "wecom_agentid",
        "wecom_corpsecret",
        "wecom_token",
        "wecom_aeskey",
        "wecom_proxy_url",
        "proxy_url",
    )
    values: list[str] = []
    for key in keys:
        try:
            value = cfg.get(key) if cfg is not None else None
        except Exception:
            value = None
        values.append(str(value or ""))
    return tuple(values)


def _called_from_bot_settings_save() -> bool:
    frame = inspect.currentframe()
    try:
        frame = frame.f_back if frame is not None else None
        while frame is not None:
            if frame.f_code.co_name == "api_save_bot_settings":
                return True
            frame = frame.f_back
        return False
    finally:
        del frame


def _patch_settings_restart(module: Any) -> None:
    orchestrator = getattr(module, "EmbyPulseOrchestrator", None)
    bot = getattr(module, "bot", None)
    if orchestrator is None or bot is None:
        return
    original_stop = orchestrator.stop
    original_start = orchestrator.start
    if getattr(original_stop, "__ep_library_settings_safe__", False):
        return

    bot._ep_runtime_signature = _runtime_signature(module)

    def stop(self: Any) -> Any:
        if _called_from_bot_settings_save():
            current = _runtime_signature(module)
            previous = getattr(self, "_ep_runtime_signature", None)
            enabled = bool(getattr(module, "cfg", None).get("enable_bot"))

            if enabled and current == previous:
                _log(
                    "[EP-LIBNOTIFY] bot_restart_skipped "
                    "reason=runtime_credentials_unchanged"
                )
                return None

            if enabled:
                # Credentials changed. Restart only the poller/sender; the
                # library daemon must keep its queue and worker state.
                notifier = getattr(self, "notifier", None)
                if notifier is not None:
                    notifier.stop()
                self._ep_runtime_signature = current
                _log(
                    "[EP-LIBNOTIFY] notifier_restart_requested "
                    "library_daemon_preserved=true"
                )
                return None

        return original_stop(self)

    def start(self: Any) -> Any:
        result = original_start(self)
        self._ep_runtime_signature = _runtime_signature(module)
        return result

    stop.__ep_library_settings_safe__ = True  # type: ignore[attr-defined]
    orchestrator.stop = stop
    orchestrator.start = start


def install_library_notify_runtime_patch(
    app: Any | None = None,
    vendor_module: Any | None = None,
) -> bool:
    global _INSTALLED
    if _INSTALLED:
        if app is not None:
            try:
                app.state.ep_library_notify_runtime_patch = "installed"
            except Exception:
                pass
        return True

    try:
        if vendor_module is None:
            from app.services import bot_service as vendor_module

        system_daemon = getattr(vendor_module, "SystemDaemon")
        _patch_request_side_effects(system_daemon)
        _patch_settings_restart(vendor_module)
        _INSTALLED = True
        _write_heartbeat(state="installed")
        _log(
            "[EP-LIBNOTIFY] runtime_patch_installed "
            "side_effect_workers=2"
        )
        if app is not None:
            try:
                app.state.ep_library_notify_runtime_patch = "installed"
            except Exception:
                pass
        return True
    except Exception as exc:
        _log(
            "[EP-LIBNOTIFY] runtime_patch_install_failed "
            f"error={type(exc).__name__}: {exc}",
            level=logging.ERROR,
        )
        if app is not None:
            try:
                app.state.ep_library_notify_runtime_patch = "failed"
            except Exception:
                pass
        return False


__all__ = [
    "HEARTBEAT_PATH",
    "_group_library_items",
    "install_library_notify_runtime_patch",
]
