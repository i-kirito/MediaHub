"""Apply the requests-admin page-size defaults on top of the current image.

The page assets are part of the upstream image and are also changed by the
HDHive request-admin overlay.  Keeping this small, idempotent patch in the
runtime entrypoint lets v260 retain all v259 changes while changing only the
pagination defaults requested by the operator.
"""

from __future__ import annotations

import logging
import re
from pathlib import Path


logger = logging.getLogger(__name__)
_MARKER = "ep-request-page-size-9-v260"
_SCRIPT_QUERY = "page-size-9-v260-20260927"
_WORKSPACE = Path(__file__).resolve().parents[1]
_STATIC = _WORKSPACE / "static/js/requests-admin.js"
_TEMPLATE = _WORKSPACE / "templates/requests_admin.html"
_OPTIONS_OLD = 'x-for="size in [10, 20, 40, 60, 80, 100]"'
_OPTIONS_NEW = 'x-for="size in [9, 18, 27, 36, 45, 60]"'
_SCRIPT_RE = re.compile(r'(/static/js/requests-admin\.js\?v=)[^"\']+')


def _patch_static_text(text: str) -> tuple[str, bool]:
    if _MARKER in text:
        return text, False
    old = "pageSize: 10,"
    count = text.count(old)
    if count != 1:
        raise ValueError(f"expected one requests-admin pageSize default, found {count}")
    return "// " + _MARKER + "\n" + text.replace(old, "pageSize: 9,", 1), True


def _patch_template_text(text: str) -> tuple[str, bool]:
    if _MARKER in text:
        return text, False
    if text.count(_OPTIONS_OLD) != 1:
        raise ValueError("expected one requests-admin page-size option list")
    matches = list(_SCRIPT_RE.finditer(text))
    if len(matches) != 1:
        raise ValueError(f"expected one requests-admin script cache query, found {len(matches)}")
    text = text.replace(_OPTIONS_OLD, _OPTIONS_NEW, 1)
    text = _SCRIPT_RE.sub(r"\1" + _SCRIPT_QUERY, text, count=1)
    return "<!-- " + _MARKER + " -->\n" + text, True


def patch_files(static_path: Path = _STATIC, template_path: Path = _TEMPLATE) -> bool:
    """Patch both assets atomically from the caller's point of view."""

    static_text, static_changed = _patch_static_text(static_path.read_text())
    template_text, template_changed = _patch_template_text(template_path.read_text())
    if static_changed:
        static_path.write_text(static_text)
    if template_changed:
        template_path.write_text(template_text)
    return static_changed or template_changed


def install_request_page_size_patch() -> bool:
    try:
        changed = patch_files()
    except Exception:
        logger.exception("[REQUEST-PAGE-SIZE] install failed")
        return False
    logger.info(
        "[REQUEST-PAGE-SIZE] %s default=9 options=9,18,27,36,45,60",
        "installed" if changed else "already-installed",
    )
    return True
