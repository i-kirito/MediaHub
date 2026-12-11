"""Suppress admin review cards only while request-auto owns the work.

The vendor request route queues automatic handling before it queues the
``request_new`` administrator card.  The latter is useful only when an
operator still needs to review the request.  Keep it for disabled, ineligible,
failed, and manual jobs; suppress it once every open request target is already
in a normal automatic state.
"""

from __future__ import annotations

import json
import logging
import re
import threading
from collections.abc import Callable, Mapping
from functools import wraps
from typing import Any


logger = logging.getLogger(__name__)
_PATCH_MARKER = "__ep_request_auto_admin_review_suppression__"
_NORMAL_AUTO_STATUSES = frozenset(
    {
        "queued",
        "processing",
        "mp_subscribed",
        "hdhive_queued",
        "waiting_library",
    }
)
_OPEN_REQUEST_STATUSES = (0, 1, 4, 7)
_REQUEST_CALLBACK_RE = re.compile(
    r"^req_(?:approve|manual|hdhive)_(\d+)_(\d+)(?:$|_)"
)
_USER_BOT_CONTEXT = threading.local()


def _positive_int(value: Any) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return 0
    return parsed if parsed > 0 else 0


def _nonnegative_int(value: Any) -> int | None:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def _row_value(row: Any, key: str, index: int) -> Any:
    if isinstance(row, Mapping):
        return row.get(key)
    try:
        return row[key]
    except (IndexError, KeyError, TypeError):
        try:
            return row[index]
        except (IndexError, KeyError, TypeError):
            return None


def _open_system_db() -> Any:
    from app.core.database import SYSTEM_DB_PATH, get_db_connection

    return get_db_connection(SYSTEM_DB_PATH)


def auto_review_is_owned(
    tmdb_id: Any,
    *,
    season: Any | None = None,
    connection_factory: Callable[[], Any] | None = None,
) -> bool:
    """Return true only when every open target has a healthy auto job.

    The query is intentionally read-only and fail-open.  A database problem,
    no job, or a manual/failed job leaves the vendor review notification in
    place.
    """

    target_id = _positive_int(tmdb_id)
    if not target_id:
        return False

    connection = None
    try:
        connection = (connection_factory or _open_system_db)()
        placeholders = ", ".join("?" for _ in _OPEN_REQUEST_STATUSES)
        params: tuple[Any, ...] = (target_id, *_OPEN_REQUEST_STATUSES)
        season_filter = ""
        target_season = _nonnegative_int(season) if season is not None else None
        if target_season is not None:
            season_filter = " AND r.season = ?"
            params = (*params, target_season)
        rows = connection.execute(
            f"""
            SELECT r.season,
                   (
                       SELECT j.status
                       FROM request_auto_jobs AS j
                       WHERE j.tmdb_id = r.tmdb_id
                         AND j.season = r.season
                       ORDER BY j.id DESC
                       LIMIT 1
                   ) AS auto_status
            FROM media_requests AS r
            WHERE r.tmdb_id = ?
              AND r.status IN ({placeholders})
              {season_filter}
            """,
            params,
        ).fetchall()
    except Exception as exc:
        logger.warning(
            "[EP-REQUEST-AUTO] review_suppression_check_failed tmdb_id=%s error=%s",
            target_id,
            type(exc).__name__,
        )
        return False
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass

    statuses = [
        str(_row_value(row, "auto_status", 1) or "").strip().lower()
        for row in rows
    ]
    return bool(statuses) and all(
        status in _NORMAL_AUTO_STATUSES for status in statuses
    )


def _review_targets(reply_markup: Any) -> set[tuple[int, int]]:
    """Extract only request-review targets from a vendor keyboard payload."""

    if isinstance(reply_markup, str):
        try:
            reply_markup = json.loads(reply_markup)
        except (TypeError, ValueError, json.JSONDecodeError):
            return set()

    targets: set[tuple[int, int]] = set()

    def visit(value: Any) -> None:
        if isinstance(value, Mapping):
            callback = str(value.get("callback_data") or "")
            match = _REQUEST_CALLBACK_RE.match(callback)
            if match:
                tmdb_id = _positive_int(match.group(1))
                season = _positive_int(match.group(2))
                if tmdb_id:
                    targets.add((tmdb_id, season))
            for child in value.values():
                visit(child)
        elif isinstance(value, (list, tuple)):
            for child in value:
                visit(child)

    visit(reply_markup)
    return targets


def _user_bot_target() -> tuple[int, int] | None:
    value = getattr(_USER_BOT_CONTEXT, "target", None)
    if not isinstance(value, tuple) or len(value) != 2:
        return None
    tmdb_id = _positive_int(value[0])
    season = _nonnegative_int(value[1])
    return (tmdb_id, season) if tmdb_id and season is not None else None


def _run_user_bot_submission(
    handler: Callable[..., Any],
    tmdb_id: Any,
    season: Any,
    *args: Any,
    **kwargs: Any,
) -> Any:
    previous = getattr(_USER_BOT_CONTEXT, "target", None)
    target_id = _positive_int(tmdb_id)
    target_season = _nonnegative_int(season)
    _USER_BOT_CONTEXT.target = (
        (target_id, target_season)
        if target_id and target_season is not None
        else None
    )
    try:
        return handler(*args, **kwargs)
    finally:
        if previous is None:
            try:
                delattr(_USER_BOT_CONTEXT, "target")
            except AttributeError:
                pass
        else:
            _USER_BOT_CONTEXT.target = previous


def _system_notice_is_request_review(
    args: tuple[Any, ...],
    kwargs: Mapping[str, Any],
) -> bool:
    notice_type = kwargs.get("notice_type", kwargs.get("type"))
    title = kwargs.get("title")
    if notice_type is None and args:
        notice_type = args[0]
    if title is None and len(args) > 1:
        title = args[1]
    return str(notice_type or "").strip() == "request" and str(
        title or ""
    ).startswith("收到新求片:")


def install_request_auto_admin_notify_patch(
    app: Any | None = None,
    *,
    media_request_module: Any | None = None,
    user_bot_module: Any | None = None,
    bot_module: Any | None = None,
    database_module: Any | None = None,
) -> bool:
    """Install narrow web and TG wrappers around vendor request-review cards."""

    try:
        if media_request_module is None:
            from app.routers import media_request as media_request_module
        if user_bot_module is None:
            from app.services import user_bot_service as user_bot_module
        if bot_module is None:
            from app.services import bot_service as bot_module
        if database_module is None:
            from app.core import database as database_module

        original = getattr(media_request_module, "_send_request_notify", None)
        if not callable(original):
            return False

        web_wrapped = False
        if not getattr(original, _PATCH_MARKER, False):

            @wraps(original)
            def send_request_notify(
                tmdb_id: Any,
                *args: Any,
                **kwargs: Any,
            ) -> Any:
                if auto_review_is_owned(tmdb_id):
                    logger.info(
                        "[EP-REQUEST-AUTO] admin_review_suppressed source=web tmdb_id=%s",
                        _positive_int(tmdb_id),
                    )
                    return None
                return original(tmdb_id, *args, **kwargs)

            setattr(send_request_notify, _PATCH_MARKER, True)
            send_request_notify.__wrapped__ = original
            media_request_module._send_request_notify = send_request_notify
            web_wrapped = True

        submit = getattr(user_bot_module, "_submit_request", None)
        submit_wrapped = False
        if callable(submit) and not getattr(submit, _PATCH_MARKER, False):

            @wraps(submit)
            def submit_request(
                chat_id: Any,
                tg_user_id: Any,
                media_type: Any,
                tmdb_id: Any,
                season: Any = 0,
                *args: Any,
                **kwargs: Any,
            ) -> Any:
                return _run_user_bot_submission(
                    lambda: submit(
                        chat_id,
                        tg_user_id,
                        media_type,
                        tmdb_id,
                        season,
                        *args,
                        **kwargs,
                    ),
                    tmdb_id,
                    season,
                )

            setattr(submit_request, _PATCH_MARKER, True)
            submit_request.__wrapped__ = submit
            user_bot_module._submit_request = submit_request
            submit_wrapped = True

        original_system_notice = getattr(database_module, "add_sys_notification", None)
        notice_wrapped = False
        if callable(original_system_notice) and not getattr(
            original_system_notice,
            _PATCH_MARKER,
            False,
        ):

            @wraps(original_system_notice)
            def add_sys_notification(*args: Any, **kwargs: Any) -> Any:
                target = _user_bot_target()
                if (
                    target
                    and _system_notice_is_request_review(args, kwargs)
                    and auto_review_is_owned(*target)
                ):
                    logger.info(
                        "[EP-REQUEST-AUTO] admin_review_suppressed source=tg_system tmdb_id=%s season=%s",
                        *target,
                    )
                    return None
                return original_system_notice(*args, **kwargs)

            setattr(add_sys_notification, _PATCH_MARKER, True)
            add_sys_notification.__wrapped__ = original_system_notice
            database_module.add_sys_notification = add_sys_notification
            notice_wrapped = True

        orchestrator = getattr(bot_module, "EmbyPulseOrchestrator", None)
        original_photo = getattr(orchestrator, "send_photo", None)
        photo_wrapped = False
        if callable(original_photo) and not getattr(original_photo, _PATCH_MARKER, False):

            @wraps(original_photo)
            def send_photo(
                self: Any,
                chat_id: Any,
                photo_io: Any,
                caption: Any,
                parse_mode: Any = "HTML",
                reply_markup: Any = None,
                platform: Any = None,
                wecom_photo_io: Any = None,
            ) -> Any:
                target = _user_bot_target()
                if (
                    str(chat_id or "").strip() == "sys_notify"
                    and target
                    and target in _review_targets(reply_markup)
                    and auto_review_is_owned(*target)
                ):
                    logger.info(
                        "[EP-REQUEST-AUTO] admin_review_suppressed source=tg_photo tmdb_id=%s season=%s",
                        *target,
                    )
                    return []
                return original_photo(
                    self,
                    chat_id,
                    photo_io,
                    caption,
                    parse_mode,
                    reply_markup,
                    platform,
                    wecom_photo_io,
                )

            setattr(send_photo, _PATCH_MARKER, True)
            send_photo.__wrapped__ = original_photo
            orchestrator.send_photo = send_photo
            photo_wrapped = True

        if app is not None:
            app.state.ep_request_auto_admin_notify = "installed"
        logger.info(
            "[EP-REQUEST-AUTO] admin_review_suppression_installed web=%s tg_submit=%s tg_system=%s tg_photo=%s",
            str(web_wrapped).lower(),
            str(submit_wrapped).lower(),
            str(notice_wrapped).lower(),
            str(photo_wrapped).lower(),
        )
        print(
            "[EP-REQUEST-AUTO] admin_review_suppression_installed "
            f"web={str(web_wrapped).lower()} "
            f"tg_submit={str(submit_wrapped).lower()} "
            f"tg_system={str(notice_wrapped).lower()} "
            f"tg_photo={str(photo_wrapped).lower()}",
            flush=True,
        )
        return True
    except Exception as exc:
        logger.exception(
            "[EP-REQUEST-AUTO] admin_review_suppression_install_failed error=%s",
            type(exc).__name__,
        )
        if app is not None:
            try:
                app.state.ep_request_auto_admin_notify = "failed"
            except Exception:
                pass
        return False


__all__ = [
    "auto_review_is_owned",
    "install_request_auto_admin_notify_patch",
]
