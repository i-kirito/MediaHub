"""Reliable notifications to the EmbyPulse administrator Telegram bot.

The overlay has two Telegram identities: the user bot (for private binding
flows) and the administrator bot (for operational notifications).  This
module deliberately uses only the latter and keeps the delivery boundary
small, auditable, and non-blocking for callers that choose the async helper.
"""

from __future__ import annotations

import asyncio
import html
import json
import logging
import re
import threading
import time
from collections.abc import Mapping
from typing import Any

logger = logging.getLogger(__name__)
_PREFIX = "[EP-ADMIN-TG]"
_MAX_TITLE_LENGTH = 180
_MAX_DETAIL_LENGTH = 1200
_CHAT_ID_RE = re.compile(r"^(?:-?\d{1,20}|@[A-Za-z0-9_]{5,64})$")
_DELIVERED_LOCK = threading.Lock()
_DELIVERED_KEYS: set[tuple[str, str]] = set()
_REGISTRATION_RETRY_LOCK = threading.Lock()
_REGISTRATION_RETRY_KEYS: set[str] = set()
_REGISTRATION_RETRY_DELAYS = (15.0, 60.0, 180.0, 600.0)


def _cfg_get(cfg: Any, key: str, default: Any = None) -> Any:
    if cfg is None:
        return default
    getter = getattr(cfg, "get", None)
    if callable(getter):
        try:
            return getter(key, default)
        except TypeError:
            try:
                return getter(key)
            except Exception:
                return default
        except Exception:
            return default
    if isinstance(cfg, Mapping):
        return cfg.get(key, default)
    return getattr(cfg, key, default)


def _looks_like_user_bot_module(module: Any) -> bool:
    """Reject the user-bot module at the administrator notification boundary."""

    module_name = str(getattr(module, "__name__", "") or "").strip().lower()
    if module_name.endswith("user_bot_service"):
        return True
    cfg = getattr(module, "cfg", None)
    user_token = str(_cfg_get(cfg, "tg_user_bot_token", "") or "").strip()
    admin_token = str(_cfg_get(cfg, "tg_bot_token", "") or "").strip()
    # Test doubles and older releases may not expose ``__name__``.  A module
    # with only the user-bot credential is still unambiguously user-scoped.
    return bool(user_token) and not admin_token


def _import_admin_module() -> Any | None:
    try:
        from app.services import bot_service

        return bot_service
    except Exception as exc:
        logger.warning(
            "%s import_failed error=%s",
            _PREFIX,
            type(exc).__name__,
        )
        return None


def _bot_module(module: Any | None = None) -> Any | None:
    """Resolve the administrator bot, never the private user-bot module."""

    if module is not None and not _looks_like_user_bot_module(module):
        return module
    if module is not None:
        logger.warning("%s rejected_user_bot_module", _PREFIX)
    return _import_admin_module()


def _flatten_chat_values(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, Mapping):
        for key in ("chat_id", "id", "value"):
            if key in value:
                return _flatten_chat_values(value.get(key))
        return []
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return []
        if text.startswith("[") or text.startswith("{"):
            try:
                decoded = json.loads(text)
            except (TypeError, ValueError, json.JSONDecodeError):
                decoded = None
            if decoded is not None:
                return _flatten_chat_values(decoded)
        return [
            part.strip().strip("\"'")
            for part in re.split(r"[,;\n]+", text)
            if part.strip().strip("\"'")
        ]
    if isinstance(value, (list, tuple, set, frozenset)):
        result: list[Any] = []
        for item in value:
            result.extend(_flatten_chat_values(item))
        return result
    return [value]


def normalize_admin_chat_ids(*values: Any) -> list[str]:
    """Normalize and safely de-duplicate administrator chat IDs."""

    result: list[str] = []
    seen: set[str] = set()
    for raw in values:
        for item in _flatten_chat_values(raw):
            candidate = str(item or "").strip()
            if not candidate or not _CHAT_ID_RE.fullmatch(candidate):
                continue
            if candidate in seen:
                continue
            seen.add(candidate)
            result.append(candidate)
    return result


def admin_chat_ids(module: Any | None = None) -> list[str]:
    """Read both legacy ``tg_chat_id`` and list-valued ``admin_tg_ids``."""

    target = _bot_module(module)
    cfg = getattr(target, "cfg", None) if target is not None else None
    return normalize_admin_chat_ids(
        _cfg_get(cfg, "admin_tg_ids"),
        _cfg_get(cfg, "tg_chat_id"),
    )


def _enabled(module: Any) -> bool:
    cfg = getattr(module, "cfg", None)
    token = str(_cfg_get(cfg, "tg_bot_token", "") or "").strip()
    if not token:
        return False
    # Older configurations do not have both switches.  A missing switch is
    # treated as enabled when a token is configured; explicit false remains a
    # deliberate administrator choice.
    for key in ("enable_bot", "enable_notify"):
        value = _cfg_get(cfg, key, None)
        if value is False or (
            isinstance(value, str)
            and value.strip().lower() in {"0", "false", "off", "no"}
        ):
            return False
    return True


def _safe_text(value: Any, limit: int) -> str:
    text = str(value or "").replace("\r", " ").replace("\n", " ").strip()
    text = re.sub(r"\s+", " ", text)
    if len(text) > limit:
        text = f"{text[: max(1, limit - 3)].rstrip()}..."
    return text


def _safe_multiline_text(value: Any, limit: int) -> str:
    """Normalize user-visible notification text while preserving line breaks."""

    raw = str(value or "").replace("\r\n", "\n").replace("\r", "\n")
    lines = [
        re.sub(r"[ \t\f\v]+", " ", line).strip()
        for line in raw.split("\n")
    ]
    text = "\n".join(line for line in lines if line).strip()
    if len(text) > limit:
        text = f"{text[: max(1, limit - 3)].rstrip()}..."
    return text


def _render_message(title: Any, detail: Any = "", *, preserve_lines: bool = False) -> str:
    heading = html.escape(_safe_text(title, _MAX_TITLE_LENGTH), quote=False)
    detail_text = (
        _safe_multiline_text(detail, _MAX_DETAIL_LENGTH)
        if preserve_lines
        else _safe_text(detail, _MAX_DETAIL_LENGTH)
    )
    body = html.escape(detail_text, quote=False)
    if not heading:
        heading = "系统通知"
    return f"🔔 <b>{heading}</b>" + (f"\n\n{body}" if body else "")


def _already_delivered(dedupe_key: str, target: str) -> bool:
    if not dedupe_key:
        return False
    with _DELIVERED_LOCK:
        return (dedupe_key, target) in _DELIVERED_KEYS


def _mark_delivered(dedupe_key: str, target: str) -> None:
    if not dedupe_key:
        return
    with _DELIVERED_LOCK:
        _DELIVERED_KEYS.add((dedupe_key, target))


def _registration_retry_key(
    dedupe_key: str,
    title: Any,
    detail: Any,
) -> str:
    """Return a stable in-process key for one registration notification."""

    if dedupe_key:
        return str(dedupe_key)
    return f"registration:{_safe_text(title, 180)}:{_safe_text(detail, 1200)}"


def _schedule_registration_retry(
    *,
    title: Any,
    detail: Any,
    source: str,
    event: str,
    dedupe_key: str,
    module: Any,
    preserve_lines: bool,
) -> None:
    """Retry failed registration notices without blocking account creation.

    Registration itself is deliberately never rolled back because Telegram is
    an external dependency.  A single daemon worker retries only the targets
    that were not marked delivered; the in-memory guard prevents duplicate
    workers when the same request is observed twice.
    """

    retry_key = _registration_retry_key(dedupe_key, title, detail)
    with _REGISTRATION_RETRY_LOCK:
        if retry_key in _REGISTRATION_RETRY_KEYS:
            return
        _REGISTRATION_RETRY_KEYS.add(retry_key)

    def worker() -> None:
        try:
            for attempt, delay in enumerate(_REGISTRATION_RETRY_DELAYS, 1):
                time.sleep(delay)
                logger.info(
                    "%s registration_retry_attempt=%d event=%s key=%s",
                    _PREFIX,
                    attempt,
                    event or "user_register",
                    retry_key,
                )
                delivered = send_admin_notification(
                    title,
                    detail,
                    source=source,
                    event=event,
                    dedupe_key=dedupe_key,
                    module=module,
                    preserve_lines=preserve_lines,
                    _allow_registration_retry=False,
                )
                if delivered:
                    logger.info(
                        "%s registration_retry_succeeded attempts=%d key=%s",
                        _PREFIX,
                        attempt,
                        retry_key,
                    )
                    return
            logger.warning(
                "%s registration_retry_exhausted key=%s",
                _PREFIX,
                retry_key,
            )
        except Exception as exc:
            logger.warning(
                "%s registration_retry_failed key=%s error=%s",
                _PREFIX,
                retry_key,
                type(exc).__name__,
            )
        finally:
            with _REGISTRATION_RETRY_LOCK:
                _REGISTRATION_RETRY_KEYS.discard(retry_key)

    threading.Thread(
        target=worker,
        name="ep-registration-admin-tg-retry",
        daemon=True,
    ).start()


def send_admin_notification(
    title: Any,
    detail: Any = "",
    *,
    source: str = "admin_notification",
    event: str = "",
    dedupe_key: str = "",
    module: Any | None = None,
    preserve_lines: bool = False,
    _allow_registration_retry: bool = True,
) -> bool:
    """Send one operational message to every configured admin chat.

    The function is intentionally synchronous for web/TG registration
    wrappers.  Queue watchers should use :func:`send_admin_notification_async`
    so a slow Telegram endpoint does not block their event loop.
    """

    target_module = _bot_module(module)
    if target_module is None:
        return False
    if not _enabled(target_module):
        logger.info(
            "%s skipped event=%s reason=bot_disabled_or_token_missing",
            _PREFIX,
            event or "unspecified",
        )
        return False

    targets = admin_chat_ids(target_module)
    if not targets:
        logger.warning(
            "%s skipped event=%s reason=no_admin_chat",
            _PREFIX,
            event or "unspecified",
        )
        return False

    try:
        from .notification_fix_patch import _send_channel_reliably
    except Exception as exc:
        logger.warning(
            "%s sender_import_failed event=%s error=%s",
            _PREFIX,
            event or "unspecified",
            type(exc).__name__,
        )
        return False

    text = _render_message(title, detail, preserve_lines=preserve_lines)
    delivered_all = True
    for target in targets:
        if _already_delivered(dedupe_key, target):
            continue
        try:
            delivered = bool(
                _send_channel_reliably(
                    target_module,
                    target,
                    None,
                    text,
                    None,
                    source=source,
                    schedule_delete=False,
                )
            )
        except TypeError:
            # Keep compatibility with a partially upgraded test/runtime layer
            # whose sender still has the original five-argument signature.
            try:
                delivered = bool(
                    _send_channel_reliably(
                        target_module,
                        target,
                        None,
                        text,
                        None,
                    )
                )
            except Exception as exc:
                delivered = False
                logger.warning(
                    "%s send_failed event=%s target=%s error=%s",
                    _PREFIX,
                    event or "unspecified",
                    target,
                    type(exc).__name__,
                )
        except Exception as exc:
            delivered = False
            logger.warning(
                "%s send_failed event=%s target=%s error=%s",
                _PREFIX,
                event or "unspecified",
                target,
                type(exc).__name__,
            )
        if delivered:
            _mark_delivered(dedupe_key, target)
            logger.info(
                "%s send_ok event=%s target=%s",
                _PREFIX,
                event or "unspecified",
                target,
            )
        else:
            delivered_all = False
            logger.warning(
                "%s send_failed event=%s target=%s",
                _PREFIX,
                event or "unspecified",
                target,
            )
    # Queue watchers should only persist a terminal marker after every
    # configured administrator received the message. Successful targets stay
    # in the ledger, so a retry addresses only failed targets.
    if (
        not delivered_all
        and _allow_registration_retry
        and str(source).strip().lower() == "registration"
    ):
        _schedule_registration_retry(
            title=title,
            detail=detail,
            source=source,
            event=event,
            dedupe_key=dedupe_key,
            module=target_module,
            preserve_lines=preserve_lines,
        )
        logger.warning(
            "%s registration_retry_scheduled event=%s key=%s",
            _PREFIX,
            event or "user_register",
            _registration_retry_key(dedupe_key, title, detail),
        )
    return delivered_all


async def send_admin_notification_async(
    title: Any,
    detail: Any = "",
    *,
    source: str = "admin_notification",
    event: str = "",
    dedupe_key: str = "",
    module: Any | None = None,
    preserve_lines: bool = False,
) -> bool:
    """Async wrapper for queue watchers."""

    return await asyncio.to_thread(
        send_admin_notification,
        title,
        detail,
        source=source,
        event=event,
        dedupe_key=dedupe_key,
        module=module,
        preserve_lines=preserve_lines,
    )


def notify_admin_registration(
    *,
    channel: str,
    username: Any,
    emby_id: Any = "",
    tg_user_id: Any = "",
    request_id: Any = "",
    module: Any | None = None,
) -> bool:
    """Notify administrators after a new account is safely gated."""

    mode = "Telegram 用户" if str(channel).strip().lower() == "tg" else "网页用户"
    details = [f"渠道：{mode}", f"用户名：{_safe_text(username, 128) or '未知'}"]
    if emby_id:
        details.append(f"Emby ID：{_safe_text(emby_id, 128)}")
    if tg_user_id:
        details.append(f"TG 用户 ID：{_safe_text(tg_user_id, 64)}")
    if request_id:
        details.append(f"请求：{_safe_text(request_id, 64)}")
    details.append("状态：账号已安全锁定，等待完成 115 绑定")
    dedupe = f"registration:{channel}:{emby_id or username}:{request_id or ''}"
    return send_admin_notification(
        "新用户注册成功",
        "\n".join(details),
        source="registration",
        event="user_register",
        dedupe_key=dedupe,
        module=module,
    )


__all__ = [
    "admin_chat_ids",
    "normalize_admin_chat_ids",
    "notify_admin_registration",
    "send_admin_notification",
    "send_admin_notification_async",
]
