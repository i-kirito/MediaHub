"""Render request-card row keys without relying on Alpine scope methods."""

from __future__ import annotations

import logging
import re
from pathlib import Path


logger = logging.getLogger(__name__)
_MARKER = "ep-request-row-key-inline-v574"
_PREVIOUS_MARKER = "ep-request-row-key-root-v573"
_EXPRESSION = "requestRowKey(item)"
_ROOT_EXPRESSION = "$data.requestRowKey(item)"
_INLINE_EXPRESSION = (
    "(item.quick_submission_id ? "
    "'quick:' + item.quick_submission_id + ':' + item.tmdb_id + ':' + item.season "
    ": item.tmdb_id + '_' + item.season)"
)
_SCRIPT_QUERY = "request-quick-approval-feedback-v592-20261126"
_SCRIPT_RE = re.compile(r'(/static/js/requests-admin\.js\?v=)[^"\']+')
_TEMPLATE = Path(__file__).resolve().parents[1] / "templates" / "requests_admin.html"


def patch_text(text: str) -> tuple[str, bool]:
    """Inline row keys and invalidate stale request-admin JavaScript caches."""
    if _MARKER in text:
        updated = _SCRIPT_RE.sub(r"\1" + _SCRIPT_QUERY, text, count=1)
        return updated, updated != text
    count = text.count(_EXPRESSION)
    if count != 5:
        raise ValueError(
            f"expected five request-admin row-key expressions, found {count}"
        )
    text = text.replace(_ROOT_EXPRESSION, _INLINE_EXPRESSION)
    text = text.replace(_EXPRESSION, _INLINE_EXPRESSION)
    if len(_SCRIPT_RE.findall(text)) != 1:
        raise ValueError("expected one requests-admin script URL")
    text = _SCRIPT_RE.sub(r"\1" + _SCRIPT_QUERY, text, count=1)
    text = text.replace(f"<!-- {_PREVIOUS_MARKER} -->\n", "")
    return "<!-- " + _MARKER + " -->\n" + text, True


def patch_file(path: Path = _TEMPLATE) -> bool:
    text, changed = patch_text(path.read_text(encoding="utf-8"))
    if changed:
        path.write_text(text, encoding="utf-8")
    return changed


def install_request_admin_row_key_patch() -> bool:
    try:
        changed = patch_file()
    except Exception:
        logger.exception("[REQUEST-ROW-KEY] install failed")
        return False
    logger.info(
        "[REQUEST-ROW-KEY] %s",
        "installed" if changed else "already-installed",
    )
    return True


__all__ = ["install_request_admin_row_key_patch", "patch_file", "patch_text"]
