"""Bootstrap helpers for embedding Media Refiner into EmbyPulse."""

from __future__ import annotations

import json
import logging
import os
import re
from ast import literal_eval
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from overlay.refiner_engine.config import settings

logger = logging.getLogger(__name__)

_EP_CONFIG_CANDIDATES = (
    Path("/workspace/config/config.json"),
    Path("/app/config/config.json"),
)
_CHAT_ID_SPLIT_RE = re.compile(r"[,，;；\s]+")
_CHAT_USERNAME_RE = re.compile(r"@[A-Za-z0-9_]{5,64}")


def parse_chat_ids(value: Any) -> tuple[str, ...]:
    """Normalize Telegram chat IDs from scalar, CSV, or list-like values."""

    if value is None or isinstance(value, bool):
        return ()

    result: list[str] = []
    seen: set[str] = set()

    def visit(item: Any) -> None:
        if isinstance(item, bool) or item is None:
            return
        if isinstance(item, (list, tuple, set, frozenset)):
            for nested in item:
                visit(nested)
            return
        if isinstance(item, str):
            text = item.strip()
            if not text:
                return
            parsed: Any = None
            if text[:1] in "[(" and text[-1:] in ")]":
                try:
                    parsed = json.loads(text)
                except (TypeError, ValueError, json.JSONDecodeError):
                    try:
                        parsed = literal_eval(text)
                    except (ValueError, SyntaxError):
                        parsed = None
            if isinstance(parsed, (list, tuple, set, frozenset)):
                visit(parsed)
                return
            parts = _CHAT_ID_SPLIT_RE.split(text.strip("[]()"))
            if len(parts) > 1:
                for part in parts:
                    visit(part)
                return

        item = str(item).strip().strip("\"'")
        if not item:
            return
        candidate = item
        if candidate.startswith("@"):
            if not _CHAT_USERNAME_RE.fullmatch(candidate):
                return
        else:
            if not re.fullmatch(r"-?[0-9]+", candidate):
                return
            try:
                numeric = int(candidate)
            except ValueError:
                return
            if numeric == 0 or not -(2**63) <= numeric <= (2**63 - 1):
                return
            candidate = str(numeric)
        if candidate not in seen:
            seen.add(candidate)
            result.append(candidate)

    visit(value)
    return tuple(result)


def _load_ep_config() -> dict:
    for path in _EP_CONFIG_CANDIDATES:
        try:
            if path.exists():
                data = json.loads(path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return data
        except Exception as exc:
            logger.debug("[EP-REFINER] ep_config_read_failed path=%s err=%s", path, exc)
    return {}


def _ep_value(cfg: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in cfg and cfg.get(key) not in (None, ""):
            return cfg.get(key)
    return None


def _shared_tg_chat_ids(cfg: dict[str, Any], env: Mapping[str, str]) -> str:
    """Merge legacy single ID and modern admin ID list without truncation."""

    config_values: list[Any] = []
    for key in ("tg_chat_id", "admin_tg_ids", "tg_admin_ids"):
        value = _ep_value(cfg, key)
        if value not in (None, ""):
            config_values.append(value)

    # System config is authoritative when it contains at least one valid ID.
    configured = parse_chat_ids(config_values)
    if not configured:
        env_values = []
        for key in (
            "REFINER_TG_CHAT_ID",
            "TG_CHAT_ID",
            "ADMIN_TG_IDS",
            "TG_ADMIN_IDS",
        ):
            value = env.get(key)
            if value not in (None, ""):
                env_values.append(value)
        configured = parse_chat_ids(env_values)
    return ",".join(configured)


def shared_settings_from_emby_pulse() -> dict[str, str]:
    """Map EmbyPulse system settings into refiner shared fields."""
    cfg = _load_ep_config()
    env = os.environ

    def pick(*keys: str, default: str = "") -> str:
        for key in keys:
            if key in cfg and cfg.get(key) not in (None, ""):
                return str(cfg.get(key)).strip()
        for key in keys:
            val = str(env.get(key, "") or "").strip()
            if val:
                return val
        return default

    return {
        "emby_host": pick("emby_host", "EMBY_HOST", "REFINER_EMBY_HOST"),
        "emby_api_key": pick("emby_api_key", "EMBY_API_KEY", "REFINER_EMBY_API_KEY"),
        "moviepilot_url": pick("moviepilot_url", "MOVIEPILOT_URL", "MP_URL", "REFINER_MOVIEPILOT_URL"),
        "moviepilot_token": pick("moviepilot_token", "MOVIEPILOT_TOKEN", "MP_TOKEN", "REFINER_MOVIEPILOT_TOKEN"),
        # EP uses proxy_url; refiner uses proxy
        "proxy": pick("proxy_url", "proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "REFINER_PROXY"),
        "tg_bot_token": pick("tg_bot_token", "REFINER_TG_BOT_TOKEN"),
        "tg_chat_id": _shared_tg_chat_ids(cfg, env),
    }


def apply_host_env_aliases(force_shared: bool = True) -> dict[str, str]:
    """Sync shared connection settings from EmbyPulse.

    force_shared=True means EmbyPulse system settings win for duplicated fields.
    """
    shared = shared_settings_from_emby_pulse()
    applied: dict[str, str] = {}
    for field, value in shared.items():
        value = str(value or "").strip()
        if not value:
            continue
        cur = str(getattr(settings, field, "") or "").strip()
        if force_shared or not cur:
            setattr(settings, field, value)
            applied[field] = value
    # Ensure DB directory exists.
    db_path = Path(str(settings.db_path))
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return applied


def ensure_db_seed_from_legacy() -> None:
    """If embedded DB missing, try seed from legacy media-refiner bind path."""
    db_path = Path(str(settings.db_path))
    if db_path.exists() and db_path.stat().st_size > 0:
        return
    candidates = [
        Path("/media-refiner-data/refiner.db"),
        Path("/volume2/docker/media-refiner/data/refiner.db"),
        Path("/workspace/data/refiner.db"),
    ]
    for src in candidates:
        try:
            if src.exists() and src.stat().st_size > 0:
                db_path.parent.mkdir(parents=True, exist_ok=True)
                db_path.write_bytes(src.read_bytes())
                return
        except Exception:
            continue
