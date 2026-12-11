from __future__ import annotations

from contextvars import ContextVar
import re
from typing import Any


_PLAYBACK_YEAR: ContextVar[str] = ContextVar(
    "emby_pulse_playback_notification_year",
    default="",
)
_YEAR_RE = re.compile(r"(?<!\d)((?:18|19|20|21)\d{2})(?!\d)")


def _normalize_year(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, (int, float)):
        year = int(value)
        return str(year) if 1800 <= year <= 2199 else ""
    text = str(value).strip()
    if not text:
        return ""
    match = _YEAR_RE.search(text)
    return match.group(1) if match else ""


def _year_from_mapping(value: Any) -> str:
    if not isinstance(value, dict):
        return ""
    for key in (
        "ProductionYear",
        "Year",
        "SeriesProductionYear",
        "SeriesYear",
        "PremiereDate",
    ):
        year = _normalize_year(value.get(key))
        if year:
            return year
    return ""


def _playback_parts(data: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    payload = data if isinstance(data, dict) else {}
    session = payload.get("Session")
    if not isinstance(session, dict):
        session = payload
    item = payload.get("Item")
    if not isinstance(item, dict) or not item:
        item = session.get("NowPlayingItem")
    if not isinstance(item, dict):
        item = {}
    return session, item


def _resolve_playback_year(data: Any) -> str:
    """Resolve playback year without changing the notification payload.

    Prefer the webhook/session item. Only if it lacks a year, perform the same
    scoped Emby item lookup used by the existing playback notifier.
    """

    payload = data if isinstance(data, dict) else {}
    session, item = _playback_parts(payload)

    for candidate in (
        item,
        session.get("NowPlayingItem") if isinstance(session, dict) else None,
        payload.get("Item"),
        payload,
    ):
        year = _year_from_mapping(candidate)
        if year:
            return year

    target_id = str(
        item.get("Id")
        or (session.get("NowPlayingItem") or {}).get("Id")
        or payload.get("ItemId")
        or ""
    ).strip()
    user = payload.get("User")
    if not isinstance(user, dict):
        user = session
    user_id = str(
        (user or {}).get("Id")
        or session.get("UserId")
        or payload.get("UserId")
        or ""
    ).strip()
    series_id = str(
        item.get("SeriesId")
        or (session.get("NowPlayingItem") or {}).get("SeriesId")
        or ""
    ).strip()

    if not target_id or not user_id:
        return ""

    try:
        from app.services import bot_service

        host = str(bot_service.cfg.get("emby_host") or "").rstrip("/")
        if not host:
            return ""
        headers = bot_service.get_emby_auth_headers()

        def fetch_year(item_id: str) -> str:
            if not item_id:
                return ""
            response = bot_service.requests.get(
                f"{host}/emby/Users/{user_id}/Items/{item_id}",
                headers=headers,
                timeout=2,
            )
            if response.status_code != 200:
                return ""
            return _year_from_mapping(response.json())

        year = fetch_year(target_id)
        if year:
            return year

        # Episode payloads occasionally omit ProductionYear while the parent
        # series has it. Query the SeriesId only as the final fallback.
        if series_id and series_id != target_id:
            return fetch_year(series_id)
    except Exception:
        return ""

    return ""


def _clean_missing_playback_year(text: Any) -> str:
    rendered = str(text or "").replace("{year}", "")
    # Common custom-template form: "... ({year})". Do not leave "()" behind
    # when the media genuinely has no year metadata.
    rendered = re.sub(r"[ \t]*\(\s*\)(?=\s|$|\n)", "", rendered)
    rendered = re.sub(r"[ \t]*（\s*）(?=\s|$|\n)", "", rendered)
    return rendered


def install_notify_name_patch():
    try:
        from app.plugins.notify_template.plugin import NotifyTemplatePlugin
        from app.services.bot_service import NotificationBot
    except Exception:
        return False

    old_render = NotifyTemplatePlugin.render
    if not getattr(old_render, "_name_patch", False):

        def render(self, template_key, variables):
            v = dict(variables or {})
            fallback = (
                v.get("Name")
                or v.get("media_name")
                or v.get("item_name")
                or v.get("resource_name")
                or v.get("title")
            )
            if fallback:
                v.setdefault("series_name", fallback)
                v.setdefault("name", fallback)

            playback = template_key in {"playback_start", "playback_stop"}
            if playback and not _normalize_year(v.get("year")):
                v["year"] = _PLAYBACK_YEAR.get() or ""

            rendered = old_render(self, template_key, v)
            if playback and not v.get("year"):
                rendered = _clean_missing_playback_year(rendered)
            return rendered

        render._name_patch = True
        render._playback_year_patch = True
        NotifyTemplatePlugin.render = render

    old_schema = NotifyTemplatePlugin.get_config_schema
    if not getattr(old_schema, "_playback_year_hint_patch", False):

        def get_config_schema(self):
            schema = [dict(field) for field in old_schema(self)]
            for field in schema:
                if field.get("key") not in {"playback_start", "playback_stop"}:
                    continue
                hint = str(field.get("hint") or "")
                if "{year}" not in hint:
                    suffix = " {year}" if hint else "可用变量：{year}"
                    field["hint"] = hint + suffix
            return schema

        get_config_schema._playback_year_hint_patch = True
        NotifyTemplatePlugin.get_config_schema = get_config_schema

    old_handler = NotificationBot.on_playback_event
    if not getattr(old_handler, "_playback_year_context_patch", False):

        def on_playback_event_with_year(self, data, action):
            token = _PLAYBACK_YEAR.set(_resolve_playback_year(data))
            try:
                return old_handler(self, data, action)
            finally:
                _PLAYBACK_YEAR.reset(token)

        on_playback_event_with_year._playback_year_context_patch = True
        on_playback_event_with_year._playback_year_context_original = old_handler
        NotificationBot.on_playback_event = on_playback_event_with_year

    return True
