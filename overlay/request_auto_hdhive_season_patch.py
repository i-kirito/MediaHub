"""Preserve HDHive season evidence that the vendor scorer currently drops.

HDHive's TMDB search returns the season/file hint in ``remark`` (for example
``S01`` or ``第二季``), while ``RequestAutoService._resource_text`` only
includes a small set of descriptive fields.  The scorer therefore treated
valid TV resources as season-unknown and, in ``hdhive_first`` mode, fell back
to MoviePilot.  Add only non-secret title/file hint fields to the text passed
to the existing season parser; all other eligibility checks remain unchanged.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, Sequence
from inspect import getattr_static
from typing import Any


logger = logging.getLogger(__name__)
_PATCH_MARKER = "_ep_hdhive_season_evidence_patch"

_CN_DIGITS = {
    "零": 0,
    "〇": 0,
    "○": 0,
    "一": 1,
    "二": 2,
    "两": 2,
    "三": 3,
    "四": 4,
    "五": 5,
    "六": 6,
    "七": 7,
    "八": 8,
    "九": 9,
}
_CN_UNITS = {"十": 10, "百": 100, "千": 1000}
_CN_SEASON_RE = re.compile(r"(?:第\s*)?([零〇○一二两三四五六七八九十百千]+)\s*季")
_EXTRA_KEYS = (
    "remark",
    "remarks",
    "resource_name",
    "file_name",
    "filename",
    "file_names",
    "files",
    "file_list",
    "items",
)


def chinese_number(value: str) -> int | None:
    """Convert the small Chinese numerals used in season labels to an int."""

    value = str(value or "").strip()
    if not value:
        return None
    if value.isdigit():
        number = int(value)
        return number if 0 < number <= 99 else None
    if any(char not in _CN_DIGITS and char not in _CN_UNITS for char in value):
        return None
    total = 0
    section = 0
    number = 0
    for char in value:
        if char in _CN_DIGITS:
            number = _CN_DIGITS[char]
            continue
        unit = _CN_UNITS[char]
        if number == 0:
            number = 1
        section += number * unit
        number = 0
    total += section + number
    return total if 0 < total <= 99 else None


def season_hints(text: str) -> list[str]:
    """Return normalized ASCII season markers for Chinese season labels."""

    hints: list[str] = []
    for match in _CN_SEASON_RE.finditer(str(text or "")):
        season = chinese_number(match.group(1))
        if season is not None:
            hints.append(f"S{season:02d}")
    return hints


def _flatten_hint(value: Any, depth: int = 0) -> list[str]:
    if depth > 3 or value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, Mapping):
        result: list[str] = []
        for key in ("name", "title", "path", "filename", "file_name", "remark"):
            if key in value:
                result.extend(_flatten_hint(value.get(key), depth + 1))
        return result
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        result = []
        for item in value[:100]:
            result.extend(_flatten_hint(item, depth + 1))
        return result
    return []


def augment_resource_text(base_text: str, resource: Mapping[str, Any]) -> str:
    """Append season-bearing HDHive fields without changing vendor text."""

    extras: list[str] = []
    for key in _EXTRA_KEYS:
        extras.extend(_flatten_hint(resource.get(key)))
    if not extras:
        return str(base_text or "")
    extra_text = " ".join(str(value) for value in extras if str(value).strip())
    normalized = " ".join(season_hints(extra_text))
    return " ".join(part for part in (str(base_text or ""), extra_text, normalized) if part)


def install_request_auto_hdhive_season_patch(app: Any | None = None) -> bool:
    """Install the resource-hint bridge once during application startup."""

    try:
        from app.services import request_auto_service as module
        service_class = getattr(module, "RequestAutoService", None)
        original = getattr(service_class, "_resource_text", None)
        if not callable(original):
            return False
        if getattr(original, _PATCH_MARKER, False):
            if app is not None:
                app.state.ep_request_auto_hdhive_season = "installed"
            return True

        descriptor = getattr_static(service_class, "_resource_text", None)
        if isinstance(descriptor, staticmethod):
            # The vendor service exposes this helper as a static method. Keep
            # that descriptor so calls through an instance do not receive an
            # unexpected ``self`` argument.
            def resource_text(resource: Mapping[str, Any]) -> str:
                base = original(resource)
                return augment_resource_text(base, resource if isinstance(resource, Mapping) else {})

            replacement: Any = staticmethod(resource_text)
        else:
            def resource_text(self: Any, resource: Mapping[str, Any]) -> str:
                base = original(self, resource)
                return augment_resource_text(base, resource if isinstance(resource, Mapping) else {})

            replacement = resource_text

        setattr(resource_text, _PATCH_MARKER, True)
        setattr(resource_text, "__wrapped__", original)
        service_class._resource_text = replacement
        if app is not None:
            app.state.ep_request_auto_hdhive_season = "installed"
        return True
    except Exception:
        logger.exception("[自动接单] 影巢季数证据补丁加载失败")
        return False


__all__ = [
    "augment_resource_text",
    "chinese_number",
    "install_request_auto_hdhive_season_patch",
    "season_hints",
]
