"""Centralize 115 and CloudDrive2 settings without exposing credentials."""

from __future__ import annotations

import inspect
import json
import logging
import os
import re
import threading
from collections.abc import Mapping
from dataclasses import dataclass
from functools import wraps
from typing import Any
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict

logger = logging.getLogger(__name__)

TRANSFER_SETTINGS_PATH = "/api/system/transfer-settings"
TRANSFER_TEST_PATH = f"{TRANSFER_SETTINGS_PATH}/test"
_MASKED_SECRETS = {"已设置", "****"}
_ENV_LOCK = threading.RLock()
_FOLDER_ID_RE = re.compile(r"^\d{1,32}$")


class TransferSettingsPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")

    clouddrive_url: str = ""
    clouddrive_token: str = ""
    clear_clouddrive_token: bool = False


@dataclass(frozen=True)
class Cloud115RuntimeSettings:
    cookie: str
    folder_id: str
    folder_name: str
    folders: tuple[dict[str, str], ...]
    source: str
    plugin_enabled: bool

    @property
    def configured(self) -> bool:
        return bool(self.cookie)

    @property
    def plugin_configured(self) -> bool:
        return self.source == "plugin"


def parse_cloud115_folders(raw: Any) -> list[dict[str, str]]:
    """Parse the official plugin's folder list while preserving its order."""

    if isinstance(raw, Mapping):
        raw = [raw]
    if isinstance(raw, (list, tuple)):
        parsed: list[dict[str, str]] = []
        seen: set[str] = set()
        for index, item in enumerate(raw):
            if not isinstance(item, Mapping):
                continue
            folder_id = str(item.get("id") or item.get("cid") or "").strip()
            if not _FOLDER_ID_RE.fullmatch(folder_id) or folder_id in seen:
                continue
            name = str(item.get("name") or f"文件夹 {index + 1}").strip()
            parsed.append({"id": folder_id, "name": name or f"文件夹 {index + 1}"})
            seen.add(folder_id)
        return parsed

    text = str(raw or "").strip()
    if not text:
        return []
    if text.startswith("["):
        try:
            return parse_cloud115_folders(json.loads(text))
        except (TypeError, ValueError, json.JSONDecodeError):
            pass

    parsed = []
    seen: set[str] = set()
    for index, part in enumerate(text.split(",")):
        value = part.strip()
        if not value:
            continue
        if ":" in value:
            name, folder_id = value.rsplit(":", 1)
        else:
            name, folder_id = f"文件夹 {index + 1}", value
        folder_id = folder_id.strip()
        if not _FOLDER_ID_RE.fullmatch(folder_id) or folder_id in seen:
            continue
        parsed.append(
            {
                "id": folder_id,
                "name": name.strip() or f"文件夹 {index + 1}",
            }
        )
        seen.add(folder_id)
    return parsed


def _load_cloud115_plugin_config() -> tuple[dict[str, Any], bool]:
    """Read decrypted Cloud115 config through the official plugin instance."""

    try:
        from app.plugins import get_plugin, get_plugin_config

        plugin = get_plugin("cloud115")
        enabled = bool(getattr(plugin, "enabled", False)) if plugin else False
        reader = getattr(plugin, "_get_config", None)
        if callable(reader):
            config = reader()
            if isinstance(config, Mapping):
                return dict(config), enabled

        config = get_plugin_config("cloud115")
        if not isinstance(config, Mapping):
            return {}, enabled
        config = dict(config)
        encrypted_cookie = config.get("cookie")
        if encrypted_cookie:
            decrypt = getattr(plugin, "decrypt_field", None)
            if not callable(decrypt):
                try:
                    from app.core.crypto_utils import decrypt_value

                    decrypt = decrypt_value
                except Exception:
                    decrypt = None
            if callable(decrypt):
                try:
                    config["cookie"] = decrypt(encrypted_cookie)
                except Exception:
                    config["cookie"] = ""
            else:
                config["cookie"] = ""
        return config, enabled
    except Exception as exc:
        logger.debug(
            "[EP-TRANSFER-SETTINGS] cloud115_config_unavailable error=%s",
            type(exc).__name__,
        )
        return {}, False


def resolve_cloud115_runtime_settings(
    *,
    plugin_config: Mapping[str, Any] | None = None,
    plugin_enabled: bool | None = None,
    legacy_cookie: str | None = None,
    legacy_folder_id: str | None = None,
) -> Cloud115RuntimeSettings:
    """Resolve the official plugin first and keep the old refiner values as fallback."""

    settings = None
    if legacy_cookie is None or legacy_folder_id is None:
        from overlay.refiner_engine.config import settings as runtime_settings

        settings = runtime_settings

    if plugin_config is None:
        loaded_config, loaded_enabled = _load_cloud115_plugin_config()
        plugin_config = loaded_config
        if plugin_enabled is None:
            plugin_enabled = loaded_enabled

    config = dict(plugin_config or {})
    plugin_cookie = str(config.get("cookie") or "").strip()
    old_cookie = str(
        settings.cloud115_cookie if legacy_cookie is None else legacy_cookie
    ).strip()
    old_folder_id = str(
        settings.cloud115_folder_id
        if legacy_folder_id is None
        else legacy_folder_id
    ).strip() or "0"
    folders = parse_cloud115_folders(config.get("folders"))

    selected = next(
        (folder for folder in folders if folder["id"] == old_folder_id),
        folders[0] if folders else None,
    )
    folder_id = selected["id"] if selected else old_folder_id
    folder_name = selected["name"] if selected else ("根目录" if folder_id == "0" else "旧配置目录")
    source = "plugin" if plugin_cookie else ("legacy" if old_cookie else "none")

    return Cloud115RuntimeSettings(
        cookie=plugin_cookie or old_cookie,
        folder_id=folder_id,
        folder_name=folder_name,
        folders=tuple(folders),
        source=source,
        plugin_enabled=bool(plugin_enabled),
    )


def sync_cloud115_runtime_settings() -> Cloud115RuntimeSettings:
    """Refresh refiner's in-memory compatibility values from the official plugin."""

    from overlay.refiner_engine.config import settings

    resolved = resolve_cloud115_runtime_settings()
    settings.cloud115_cookie = resolved.cookie
    settings.cloud115_folder_id = resolved.folder_id
    logger.debug(
        "[EP-TRANSFER-SETTINGS] cloud115_synced source=%s folders=%s enabled=%s",
        resolved.source,
        len(resolved.folders),
        resolved.plugin_enabled,
    )
    return resolved


def normalize_clouddrive_url(value: Any) -> str:
    text = str(value or "").strip().rstrip("/")
    if not text:
        return ""
    if len(text) > 2048 or "\n" in text or "\r" in text:
        raise ValueError("CloudDrive2 地址格式无效")
    parsed = urlsplit(text)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.hostname
        or parsed.username
        or parsed.password
    ):
        raise ValueError("CloudDrive2 地址必须是有效的 HTTP/HTTPS 地址")
    return text


def _preserve_secret(candidate: Any, current: str, *, clear: bool = False) -> str:
    if clear:
        return ""
    text = str(candidate or "").strip()
    if not text or text in _MASKED_SECRETS or text.startswith("••••"):
        return current
    if "\n" in text or "\r" in text:
        raise ValueError("CloudDrive2 Token 包含非法换行")
    return text


def _write_refiner_env_updates(env_path: str, updates: Mapping[str, Any]) -> None:
    """Atomically update only the requested REFINER_* keys."""

    os.makedirs(os.path.dirname(env_path) or ".", exist_ok=True)
    formatted = {
        f"REFINER_{key.upper()}": value
        for key, value in updates.items()
    }
    with _ENV_LOCK:
        existing: list[str] = []
        mode: int | None = None
        if os.path.exists(env_path):
            with open(env_path, "r", encoding="utf-8") as handle:
                existing = handle.readlines()
            mode = os.stat(env_path).st_mode & 0o777

        seen: set[str] = set()
        output: list[str] = []

        def format_env_line(key: str, value: Any) -> str:
            text = "" if value is None else str(value)
            if "\n" in text or "\r" in text:
                raise ValueError(f"{key} 包含非法换行")
            escaped = text.replace("\\", "\\\\").replace('"', '\\"')
            return f'{key}="{escaped}"\n'

        for raw in existing:
            key = raw.split("=", 1)[0] if "=" in raw else ""
            if key in formatted:
                output.append(format_env_line(key, formatted[key]))
                seen.add(key)
            else:
                output.append(raw)
        for key, value in formatted.items():
            if key in seen:
                continue
            if output and not output[-1].endswith("\n"):
                output[-1] += "\n"
            output.append(format_env_line(key, value))

        tmp_path = f"{env_path}.transfer.tmp"
        with open(tmp_path, "w", encoding="utf-8") as handle:
            handle.writelines(output)
        if mode is not None:
            os.chmod(tmp_path, mode)
        os.replace(tmp_path, env_path)


def save_clouddrive_settings(payload: TransferSettingsPayload) -> dict[str, Any]:
    from overlay.refiner_engine.config import settings
    from overlay.refiner_engine.routers.config import _resolve_env_path

    url = normalize_clouddrive_url(payload.clouddrive_url)
    token = _preserve_secret(
        payload.clouddrive_token,
        str(settings.clouddrive_token or ""),
        clear=payload.clear_clouddrive_token,
    )
    env_path = _resolve_env_path(prefer_existing=True)
    _write_refiner_env_updates(
        env_path,
        {
            "clouddrive_url": url,
            "clouddrive_token": token,
        },
    )
    settings.clouddrive_url = url
    settings.clouddrive_token = token
    return {"env_path": env_path, "url": url, "token_configured": bool(token)}


def transfer_settings_status() -> dict[str, Any]:
    from overlay.refiner_engine.config import settings

    cloud115 = sync_cloud115_runtime_settings()
    return {
        "cloud115": {
            "configured": cloud115.configured,
            "plugin_configured": cloud115.plugin_configured,
            "plugin_enabled": cloud115.plugin_enabled,
            "source": cloud115.source,
            "folder_count": len(cloud115.folders),
            "folder_id": cloud115.folder_id,
            "folder_name": cloud115.folder_name,
        },
        "clouddrive": {
            "url": str(settings.clouddrive_url or ""),
            "token_configured": bool(settings.clouddrive_token),
        },
    }


def _response_is_success(response: Any) -> bool:
    if isinstance(response, Mapping):
        return response.get("status") == "success"
    body = getattr(response, "body", None)
    if isinstance(body, bytes):
        try:
            payload = json.loads(body)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return False
        return isinstance(payload, Mapping) and payload.get("status") == "success"
    return False


def _install_cloud115_save_sync(app: Any) -> bool:
    try:
        from app.routers import plugins as plugins_module

        current = plugins_module.api_save_plugin_config
        if getattr(current, "__ep_transfer_settings_wrapped__", False):
            return True

        @wraps(current)
        async def wrapped(plugin_id: str, request: Any, user: Any = None) -> Any:
            response = current(plugin_id=plugin_id, request=request, user=user)
            if inspect.isawaitable(response):
                response = await response
            if plugin_id == "cloud115" and _response_is_success(response):
                sync_cloud115_runtime_settings()
            return response

        wrapped.__ep_transfer_settings_wrapped__ = True
        plugins_module.api_save_plugin_config = wrapped

        patched = False
        for route in getattr(app, "routes", ()) or ():
            methods = set(getattr(route, "methods", None) or ())
            if (
                getattr(route, "endpoint", None) is current
                or (
                    getattr(route, "path", "") == "/api/plugins/{plugin_id}/config"
                    and "POST" in methods
                )
            ):
                route.endpoint = wrapped
                dependant = getattr(route, "dependant", None)
                if dependant is not None:
                    dependant.call = wrapped
                patched = True
        return patched
    except Exception as exc:
        logger.warning(
            "[EP-TRANSFER-SETTINGS] cloud115_save_sync_unavailable error=%s",
            type(exc).__name__,
        )
        return False


def _route_methods(app: Any, path: str) -> set[str]:
    methods: set[str] = set()
    for route in getattr(app, "routes", ()) or ():
        if getattr(route, "path", "") == path:
            methods.update(getattr(route, "methods", None) or ())
    return methods


def install_transfer_settings_patch(app: Any | None = None) -> bool:
    """Install admin-only settings endpoints and Cloud115 runtime syncing."""

    try:
        from fastapi import Depends
        from fastapi.responses import JSONResponse
        from app.core.deps import require_admin

        if app is None:
            from app.main import app as main_app

            app = main_app
        if getattr(app.state, "ep_transfer_settings_patch", "") == "installed":
            return True

        if "GET" not in _route_methods(app, TRANSFER_SETTINGS_PATH):
            async def get_transfer_settings() -> JSONResponse:
                return JSONResponse(
                    {"status": "success", "data": transfer_settings_status()},
                    headers={"Cache-Control": "no-store"},
                )

            app.add_api_route(
                TRANSFER_SETTINGS_PATH,
                get_transfer_settings,
                methods=["GET"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="get_transfer_settings",
            )

        if "POST" not in _route_methods(app, TRANSFER_SETTINGS_PATH):
            async def update_transfer_settings(
                payload: TransferSettingsPayload,
            ) -> JSONResponse:
                try:
                    saved = save_clouddrive_settings(payload)
                    return JSONResponse(
                        {
                            "status": "success",
                            "message": "媒体转存设置已保存",
                            "data": {
                                **transfer_settings_status(),
                                "env_path": saved["env_path"],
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
                    logger.exception("[EP-TRANSFER-SETTINGS] save_failed")
                    return JSONResponse(
                        {"status": "error", "message": "媒体转存设置保存失败"},
                        status_code=500,
                        headers={"Cache-Control": "no-store"},
                    )

            app.add_api_route(
                TRANSFER_SETTINGS_PATH,
                update_transfer_settings,
                methods=["POST"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="update_transfer_settings",
            )

        if "POST" not in _route_methods(app, TRANSFER_TEST_PATH):
            async def test_transfer_settings(
                payload: TransferSettingsPayload,
            ) -> JSONResponse:
                from overlay.refiner_engine.config import settings
                from overlay.refiner_engine.services.clouddrive import CloudDriveClient

                try:
                    url = normalize_clouddrive_url(
                        payload.clouddrive_url or settings.clouddrive_url
                    )
                    token = _preserve_secret(
                        payload.clouddrive_token,
                        str(settings.clouddrive_token or ""),
                        clear=payload.clear_clouddrive_token,
                    )
                    client = CloudDriveClient(url=url, token=token)
                    try:
                        result = await client.check_connectivity()
                    finally:
                        await client.close()
                    return JSONResponse(
                        {
                            "status": "success" if result.get("ok") else "error",
                            "message": result.get("message", "连接失败"),
                        },
                        status_code=200 if result.get("ok") else 400,
                        headers={"Cache-Control": "no-store"},
                    )
                except ValueError as exc:
                    return JSONResponse(
                        {"status": "error", "message": str(exc)},
                        status_code=422,
                        headers={"Cache-Control": "no-store"},
                    )
                except Exception:
                    logger.exception("[EP-TRANSFER-SETTINGS] test_failed")
                    return JSONResponse(
                        {"status": "error", "message": "CloudDrive2 测试失败"},
                        status_code=500,
                        headers={"Cache-Control": "no-store"},
                    )

            app.add_api_route(
                TRANSFER_TEST_PATH,
                test_transfer_settings,
                methods=["POST"],
                dependencies=[Depends(require_admin)],
                include_in_schema=False,
                name="test_transfer_settings",
            )

        sync_cloud115_runtime_settings()
        _install_cloud115_save_sync(app)
        app.state.ep_transfer_settings_patch = "installed"
        logger.info("[EP-TRANSFER-SETTINGS] patch_installed")
        return True
    except Exception as exc:
        logger.error("[EP-TRANSFER-SETTINGS] patch_install_failed: %s", exc)
        return False


__all__ = [
    "Cloud115RuntimeSettings",
    "TransferSettingsPayload",
    "install_transfer_settings_patch",
    "normalize_clouddrive_url",
    "parse_cloud115_folders",
    "resolve_cloud115_runtime_settings",
    "save_clouddrive_settings",
    "sync_cloud115_runtime_settings",
    "transfer_settings_status",
]
