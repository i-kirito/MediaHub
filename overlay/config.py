from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import Mapping
from urllib.parse import urlparse

from .clients import ALL_QR_CMS_APPS, DEFAULT_COOKIE_CMS_APPS


class ConfigError(RuntimeError):
    """Raised when required overlay configuration is missing or invalid."""


def _csv(value: str, default: tuple[str, ...]) -> tuple[str, ...]:
    values = tuple(part.strip() for part in value.split(",") if part.strip())
    return values or default


def _optional_int(raw: str | None) -> int | None:
    text = str(raw or "").strip()
    if not text:
        return None
    try:
        value = int(text)
    except ValueError as exc:
        raise ConfigError("placeholder account id is invalid") from exc
    if value <= 0:
        return None
    return value


def _bool(raw: str | None, *, default: bool) -> bool:
    text = str(raw or "").strip().lower()
    if not text:
        return default
    if text in {"1", "true", "yes", "on"}:
        return True
    if text in {"0", "false", "no", "off"}:
        return False
    return default


def _positive_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name, str(default))
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer") from exc
    if value <= 0:
        raise ConfigError(f"{name} must be greater than zero")
    return value


def _cms_config(path: str) -> dict[str, str]:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except FileNotFoundError:
        return {}
    except (OSError, json.JSONDecodeError) as exc:
        raise ConfigError("CMS binding configuration is invalid") from exc
    if not isinstance(payload, dict):
        raise ConfigError("CMS binding configuration is invalid")
    values: dict[str, str] = {}
    aliases = {
        "base_url": ("cms_base_url", "CMS_BASE_URL"),
        "username": ("cms_username", "CMS_USERNAME"),
        "password": ("cms_password", "CMS_PASSWORD"),
    }
    for name, keys in aliases.items():
        value = next((payload.get(key) for key in keys if key in payload), None)
        if value is not None:
            if not isinstance(value, str):
                raise ConfigError("CMS binding configuration is invalid")
            values[name] = value
    return values


def _valid_base_url(value: str) -> bool:
    parsed = urlparse(value)
    return (
        parsed.scheme in {"http", "https"}
        and bool(parsed.hostname)
        and not parsed.username
        and not parsed.password
        and not parsed.query
        and not parsed.fragment
    )


@dataclass(frozen=True, slots=True)
class Settings:
    cms_base_url: str
    cms_username: str
    cms_password: str
    request_timeout_seconds: int = 15
    session_ttl_seconds: int = 600
    rate_limit_window_seconds: int = 60
    rate_limit_max_requests: int = 30
    qr_devices: tuple[str, ...] = ALL_QR_CMS_APPS
    cookie_devices: tuple[str, ...] = DEFAULT_COOKIE_CMS_APPS
    trusted_origins: tuple[str, ...] = ()
    gate_db_path: str = "/workspace/data/emby-pulse-115-gates.sqlite3"
    gate_reconcile_interval_seconds: int = 300
    # Optional CMS 115 小号 id used as stable playback placeholder after user bind.
    placeholder_account_id: int | None = None
    # Auto switch Emby bind target to placeholder 小号 after personal 115 verify.
    placeholder_bind_enabled: bool = False

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        source = os.environ if env is None else env
        config_path = source.get(
            "CMS_BINDING_CONFIG_PATH", "/workspace/config/cms-binding.json"
        ).strip()
        file_values = _cms_config(config_path) if config_path else {}
        base_url = source.get("CMS_BASE_URL", file_values.get("base_url", ""))
        username = source.get("CMS_USERNAME", file_values.get("username", ""))
        password = source.get("CMS_PASSWORD", file_values.get("password", ""))
        base_url = base_url.strip().rstrip("/")
        username = username.strip()
        if not _valid_base_url(base_url):
            raise ConfigError("CMS_BASE_URL must be an absolute HTTP(S) URL")
        if not username:
            raise ConfigError("CMS_USERNAME is required")
        if not password:
            raise ConfigError("CMS_PASSWORD is required")

        return cls(
            cms_base_url=base_url,
            cms_username=username,
            cms_password=password,
            request_timeout_seconds=_positive_int(
                source, "CMS_REQUEST_TIMEOUT_SECONDS", 15
            ),
            session_ttl_seconds=_positive_int(
                source, "BINDING_SESSION_TTL_SECONDS", 600
            ),
            rate_limit_window_seconds=_positive_int(
                source, "BINDING_RATE_WINDOW_SECONDS", 60
            ),
            rate_limit_max_requests=_positive_int(
                source, "BINDING_RATE_MAX_REQUESTS", 30
            ),
            qr_devices=_csv(
                source.get("CMS_QR_DEVICES", ""), ALL_QR_CMS_APPS
            ),
            cookie_devices=_csv(
                source.get("CMS_COOKIE_DEVICES", ""),
                DEFAULT_COOKIE_CMS_APPS,
            ),
            trusted_origins=_csv(source.get("BINDING_TRUSTED_ORIGINS", ""), ()),
            gate_db_path=source.get(
                "EP115_GATE_DB_PATH", "/workspace/data/emby-pulse-115-gates.sqlite3"
            ).strip()
            or "/workspace/data/emby-pulse-115-gates.sqlite3",
            gate_reconcile_interval_seconds=_positive_int(
                source, "EP115_GATE_RECONCILE_INTERVAL_SECONDS", 300
            ),
            placeholder_account_id=_optional_int(
                source.get(
                    "EP115_PLACEHOLDER_ACCOUNT_ID",
                    str(file_values.get("placeholder_account_id") or ""),
                )
            ),
            placeholder_bind_enabled=_bool(
                source.get(
                    "EP115_PLACEHOLDER_BIND_ENABLED",
                    str(file_values.get("placeholder_bind_enabled", "0")),
                ),
                default=False,
            ),
        )
