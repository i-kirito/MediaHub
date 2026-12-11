"""Keep HDHive OAuth callbacks on the administrator origin.

The vendor HDHive route uses the global ``pulse_url`` before the request
origin.  This deployment intentionally points ``pulse_url`` at the community
portal, where administrator routes are blocked.  Override that one config read
inside the HDHive routes module without changing the shared application config.
"""

from __future__ import annotations

import logging
import os
import threading
from typing import Any
from urllib.parse import urlsplit


logger = logging.getLogger(__name__)

DEFAULT_CALLBACK_BASE = ""
ENV_CALLBACK_BASE = "EP_HDHIVE_OAUTH_CALLBACK_BASE"

_INSTALL_LOCK = threading.Lock()


def _normalize_callback_base(value: Any) -> str:
    raw = str(value or "").strip().rstrip("/")
    parsed = urlsplit(raw)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("HDHive OAuth callback base must be an HTTPS origin")
    return raw


class _HDHiveRoutesConfigProxy:
    def __init__(self, original: Any, callback_base: str) -> None:
        self._original = original
        self._callback_base = callback_base

    @property
    def callback_base(self) -> str:
        return self._callback_base

    def get(self, key: Any, *args: Any) -> Any:
        if key == "pulse_url":
            return self._callback_base
        return self._original.get(key, *args)

    def __getitem__(self, key: Any) -> Any:
        if key == "pulse_url":
            return self._callback_base
        return self._original[key]

    def __getattr__(self, name: str) -> Any:
        return getattr(self._original, name)


def install_hdhive_oauth_callback_patch(
    app: Any | None = None,
    *,
    callback_base: str | None = None,
    routes_module: Any | None = None,
) -> bool:
    """Override only the HDHive routes module's ``pulse_url`` lookup."""

    raw_base = (
        callback_base
        if callback_base is not None
        else os.getenv(ENV_CALLBACK_BASE, DEFAULT_CALLBACK_BASE)
    )
    if not str(raw_base or "").strip():
        logger.info("[EP-HDHIVE-OAUTH] skipped reason=no_callback_base_configured")
        return False
    selected_base = _normalize_callback_base(raw_base)

    with _INSTALL_LOCK:
        if routes_module is None:
            from app.plugins.hdhive import routes as routes_module

        current = getattr(routes_module, "cfg", None)
        if current is None or not callable(getattr(current, "get", None)):
            logger.error("[EP-HDHIVE-OAUTH] install_failed reason=config_missing")
            return False

        if isinstance(current, _HDHiveRoutesConfigProxy):
            if current.callback_base != selected_base:
                logger.error(
                    "[EP-HDHIVE-OAUTH] install_failed reason=callback_base_conflict"
                )
                return False
            proxy = current
        else:
            proxy = _HDHiveRoutesConfigProxy(current, selected_base)
            routes_module.cfg = proxy

        if app is not None:
            app.state.ep_hdhive_oauth_callback_base = selected_base

        logger.info(
            "[EP-HDHIVE-OAUTH] callback_base_installed base=%s",
            selected_base,
        )
        return True
