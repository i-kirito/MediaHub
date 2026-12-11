"""Small compatibility bridge for qBittorrent 5.2 login responses.

qBittorrent 5.2 may answer a successful WebUI login with HTTP 204 instead of
the older HTTP 200/``Ok`` response.  The vendor downloader service is kept
byte-for-byte intact; this module only replaces its connection factory at
startup and delegates non-qBittorrent clients to the vendor implementation.
"""

from __future__ import annotations

import logging
from typing import Any


logger = logging.getLogger(__name__)
_PATCH_MARKER = "__ep_qbittorrent_204_compat__"


def _qb_error(response: Any, stage: str = "登录") -> str:
    status = int(getattr(response, "status_code", 0) or 0)
    headers = getattr(response, "headers", {}) or {}
    text = str(getattr(response, "text", "") or "")[:4096].lower()
    content_type = str(headers.get("content-type", "")).lower()
    if 300 <= status < 400 or "text/html" in content_type:
        return f"qBittorrent {stage}失败：被重定向到登录页或反向代理认证页"
    if "login" in text and ("html" in text or "password" in text):
        return f"qBittorrent {stage}失败：被重定向到登录页或反向代理认证页"
    if status == 401:
        return f"qBittorrent {stage}失败：账号或密码错误"
    if status in {403, 451}:
        return f"qBittorrent {stage}失败：访问被拒绝"
    if status == 407 or "proxy-authenticate" in {str(k).lower() for k in headers}:
        return f"qBittorrent {stage}失败：反向代理认证未通过"
    if status == 404:
        return f"qBittorrent {stage}失败：接口路径错误"
    if status == 429:
        return f"qBittorrent {stage}失败：请求被限流，请稍后重试"
    return f"qBittorrent {stage}失败：HTTP {status or '无响应'}"


def _connect_qbittorrent(service: Any, config: dict[str, Any]) -> Any:
    """Create the vendor ``ClientSession`` after accepting qB 204 logins."""

    session = service.requests.Session()
    verify_tls = bool(config.get("verify_tls", 1))
    session.trust_env = False
    session.verify = verify_tls
    session.max_redirects = 0
    base_url = str(config["base_url"]).rstrip("/")
    response = session.post(
        f"{base_url}/api/v2/auth/login",
        data={
            "username": config.get("username", ""),
            "password": config.get("password", ""),
        },
        timeout=8,
        verify=verify_tls,
    )
    if response.status_code != 204 and (
        response.status_code != 200 or "Ok" not in response.text
    ):
        raise RuntimeError(_qb_error(response))
    version = session.get(
        f"{base_url}/api/v2/app/version",
        timeout=8,
        verify=verify_tls,
    )
    if version.status_code != 200:
        raise RuntimeError(_qb_error(version, "版本校验"))
    version_text = str(getattr(version, "text", "") or "").strip()
    if not version_text or "<html" in version_text.lower() or "login" in version_text.lower():
        raise RuntimeError("qBittorrent 版本校验失败：返回了登录页或反向代理页面")
    return service.ClientSession(config, session)


def _install_on_service(service: Any, app: Any | None = None) -> bool:
    current = getattr(service, "_connect", None)
    if not callable(current):
        return False
    if getattr(current, _PATCH_MARKER, False):
        if app is not None:
            app.state.ep_download_center_compat = "installed"
        return True

    def compatible_connect(config: dict[str, Any]) -> Any:
        if str(config.get("client_type", "")).lower() == "qbittorrent":
            return _connect_qbittorrent(service, config)
        return current(config)

    setattr(compatible_connect, _PATCH_MARKER, True)
    compatible_connect.__wrapped__ = current
    service._connect = compatible_connect
    if app is not None:
        app.state.ep_download_center_compat = "installed"
    return True


def install_download_center_compat(app: Any | None = None) -> bool:
    """Install the qBittorrent response compatibility bridge once."""

    try:
        from app.services import downloader_service
    except Exception:
        logger.exception("[下载中心] qBittorrent 兼容层加载失败")
        return False
    return _install_on_service(downloader_service, app)


__all__ = ["install_download_center_compat"]
