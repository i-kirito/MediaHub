from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from datetime import date
from typing import Any

from .gate_store import ACTIVATED, PENDING_STATES


logger = logging.getLogger(__name__)
UserMetaLoader = Callable[[str], tuple[bool, str | None] | None]


def read_user_meta(user_id: str) -> tuple[bool, str | None] | None:
    """Read community admin/expiry state; return None when it is unavailable."""

    try:
        from app.routers.media_request import SYSTEM_DB_PATH, get_db_connection
    except Exception:
        return None

    connection = None
    try:
        connection = get_db_connection(SYSTEM_DB_PATH)
        row = connection.execute(
            "SELECT admin_disabled, expire_date FROM users_meta WHERE user_id = ?",
            (user_id,),
        ).fetchone()
        if not row:
            return False, None
        return bool(int(row[0] or 0)), str(row[1]).strip() if row[1] else None
    except Exception as exc:
        logger.warning("[EP115-ACCESS] user_meta_unavailable: %s", type(exc).__name__)
        return None
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass


def gate_record_allows_disabled_binding(record: Any) -> bool:
    """Recognize only accounts whose disabled state belongs to the 115 gate."""

    original_policy = getattr(record, "original_policy", None)
    if not (
        isinstance(original_policy, Mapping)
        and original_policy.get("IsDisabled") is False
    ):
        return False

    state = str(getattr(record, "state", "") or "")
    if state in PENDING_STATES:
        return True
    return bool(
        state == ACTIVATED
        and getattr(record, "last_error", None) == "binding_unhealthy"
    )


def _metadata_allows_enable(
    meta: tuple[bool, str | None] | None,
    *,
    today: date | None = None,
) -> bool:
    if meta is None:
        return False
    admin_disabled, expire_date = meta
    if admin_disabled:
        return False
    if not expire_date:
        return True
    try:
        expires_on = date.fromisoformat(expire_date)
    except ValueError:
        return False
    return expires_on >= (today or date.today())


def gate_allows_disabled_binding(
    gates: Any,
    user_id: str,
    *,
    meta_loader: UserMetaLoader = read_user_meta,
    today: date | None = None,
) -> bool:
    """Allow community binding repair without bypassing account restrictions."""

    if gates is None:
        return False
    try:
        record = gates.get_by_emby_id(user_id)
    except Exception:
        return False
    if record is None or not gate_record_allows_disabled_binding(record):
        return False
    meta = meta_loader(user_id)
    return _metadata_allows_enable(meta, today=today)


def account_can_be_enabled(
    user_id: str,
    *,
    meta_loader: UserMetaLoader = read_user_meta,
    today: date | None = None,
) -> bool:
    """Fail closed for admin-disabled, expired, or unreadable account metadata."""

    return _metadata_allows_enable(meta_loader(user_id), today=today)


__all__ = [
    "account_can_be_enabled",
    "gate_allows_disabled_binding",
    "gate_record_allows_disabled_binding",
    "read_user_meta",
]
