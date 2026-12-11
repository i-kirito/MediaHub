"""Reuse Download Center clients for the local missing-file interceptor."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit


logger = logging.getLogger(__name__)
_PATCH_MARKER = "__ep_download_center_gap_bridge__"
_SUPPORTED_TYPES = frozenset({"qbittorrent", "transmission"})


def _valid_base_url(value: Any) -> str:
    text = str(value or "").strip().rstrip("/")
    try:
        parsed = urlsplit(text)
    except ValueError:
        return ""
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or parsed.query
        or parsed.fragment
    ):
        return ""
    if parsed.username or parsed.password:
        return ""
    return text


def _download_center_clients(service: Any) -> list[dict[str, Any]]:
    """Return enabled interceptor clients in MoviePilot's downloader shape."""

    clients = service.list_clients(include_secret=True) or []
    result: list[dict[str, Any]] = []
    for raw in clients:
        if not isinstance(raw, Mapping):
            continue
        client_type = str(raw.get("client_type") or "").strip().lower()
        if (
            client_type not in _SUPPORTED_TYPES
            or not raw.get("enabled")
            or not raw.get("gap_intercept_enabled")
        ):
            continue
        base_url = _valid_base_url(raw.get("base_url"))
        if not base_url:
            continue
        result.append(
            {
                "id": raw.get("id"),
                "name": str(raw.get("name") or client_type)[:128],
                "type": client_type,
                "enabled": True,
                "default": bool(raw.get("is_default")),
                "source": "download_center",
                "config": {
                    "host": base_url,
                    "username": str(raw.get("username") or ""),
                    "password": str(raw.get("password") or ""),
                    "verify_tls": bool(raw.get("verify_tls", True)),
                },
            }
        )
    return sorted(result, key=lambda item: (not item["default"], item["name"].casefold()))


def _install_on_class(client_class: Any, service: Any) -> bool:
    current = getattr(client_class, "get_downloaders", None)
    if not callable(current):
        return False
    if getattr(current, _PATCH_MARKER, False):
        return True

    async def get_downloaders_from_center(self: Any) -> list[dict[str, Any]]:
        try:
            # An empty list is authoritative: no Download Center client has
            # opted into interception, so MoviePilot should handle the task.
            return _download_center_clients(service)
        except Exception as exc:
            logger.warning(
                "[下载中心] 缺失截胡客户端读取失败，回退 MoviePilot: %s",
                type(exc).__name__,
            )
            return await current(self)

    setattr(get_downloaders_from_center, _PATCH_MARKER, True)
    get_downloaders_from_center.__wrapped__ = current
    client_class.get_downloaders = get_downloaders_from_center
    return True


def install_download_center_gap_bridge(app: Any | None = None) -> bool:
    """Install the Download Center source bridge once."""

    try:
        from app.services import downloader_service
        from overlay.refiner_engine.services.moviepilot import MoviePilotClient

        installed = _install_on_class(MoviePilotClient, downloader_service)
        if app is not None:
            app.state.ep_download_center_gap_bridge = (
                "installed" if installed else "failed"
            )
        return installed
    except Exception:
        logger.exception("[下载中心] 缺失截胡桥接安装失败")
        if app is not None:
            try:
                app.state.ep_download_center_gap_bridge = "failed"
            except Exception:
                pass
        return False


__all__ = [
    "install_download_center_gap_bridge",
]
