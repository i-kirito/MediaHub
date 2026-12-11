"""Route the vendor HDHive low-level transport through CMS only."""

from __future__ import annotations

import logging
import threading
from typing import Any

from . import hdhive_cms_gateway as gateway


logger = logging.getLogger(__name__)
_INSTALLED = False
_INSTALL_LOCK = threading.RLock()


def _log(message: str) -> None:
    logger.info(message)
    print(message, flush=True)


def _patch_relay_transport(plugin_cls: type[Any]) -> str:
    original = getattr(plugin_cls, "_relay_request", None)
    if original is None:
        return "missing"
    if getattr(original, "__ep_hdhive_cms_owner_relay__", False):
        return "already-patched"

    descriptor = plugin_cls.__dict__.get("_relay_request")
    if isinstance(descriptor, staticmethod):

        def _relay_request(method: str, url: str, **kwargs: Any):
            return gateway.route_request(
                method,
                url,
                kwargs.get("json"),
                headers=kwargs.get("headers"),
            )

    else:

        def _relay_request(self: Any, method: str, url: str, **kwargs: Any):
            del self
            return gateway.route_request(
                method,
                url,
                kwargs.get("json"),
                headers=kwargs.get("headers"),
            )

    _relay_request.__ep_hdhive_cms_owner_relay__ = True  # type: ignore[attr-defined]
    plugin_cls._relay_request = staticmethod(  # type: ignore[method-assign]
        _relay_request
    )
    return "patched-static"


def install_hdhive_cms_relay_patch() -> bool:
    """Install an authenticated, token-free replacement for the fixed gateway."""

    global _INSTALLED
    with _INSTALL_LOCK:
        if _INSTALLED:
            return True
        if not gateway.owner_enabled():
            _log("[MEDIAHUB-HDHIVE-CMS] skipped reason=owner-mode-disabled")
            _INSTALLED = True
            return True
        try:
            from app.plugins.hdhive.plugin import HDHivePlugin
        except Exception as exc:
            _log(
                "[MEDIAHUB-HDHIVE-CMS] plugin import failed: "
                f"{type(exc).__name__}: {exc}"
            )
            return False
        status = _patch_relay_transport(HDHivePlugin)
        _INSTALLED = True
        _log(f"[MEDIAHUB-HDHIVE-CMS] transport installed status={status}")
        return status != "missing"


__all__ = ["install_hdhive_cms_relay_patch"]
