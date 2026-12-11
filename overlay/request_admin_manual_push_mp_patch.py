"""Expose the MoviePilot push action on manually accepted request cards."""
from __future__ import annotations

import logging
from pathlib import Path


logger = logging.getLogger(__name__)
_WORKSPACE = Path(__file__).resolve().parents[1]
_TEMPLATE = _WORKSPACE / "templates/requests_admin.html"
_ORIGINAL_CONDITION = (
    'canApproveRequests && item.status === 0 && !item.is_quick_import '
    "&& item.request_type !== 'update'"
)
_PATCHED_CONDITION = (
    'canApproveRequests && [0, 4].includes(item.status) && !item.is_quick_import '
    "&& item.request_type !== 'update'"
)
_BUTTON_MARKER = "推给MP"


def _patch_template_text(text: str) -> tuple[str, bool]:
    changed = False
    if _PATCHED_CONDITION not in text:
        if text.count(_ORIGINAL_CONDITION) != 1:
            raise ValueError("expected one request-admin MoviePilot push condition")
        text = text.replace(_ORIGINAL_CONDITION, _PATCHED_CONDITION, 1)
        changed = True
    if text.count(_BUTTON_MARKER) < 1:
        raise ValueError("request-admin MoviePilot push button is missing")
    return text, changed


def patch_files(template_path: Path = _TEMPLATE) -> bool:
    template_text, changed = _patch_template_text(template_path.read_text(encoding="utf-8"))
    if changed:
        template_path.write_text(template_text, encoding="utf-8")
    return changed


def install_request_admin_manual_push_mp_patch(app=None) -> bool:
    try:
        changed = patch_files()
    except Exception:
        logger.exception("[REQUEST-MANUAL-PUSH-MP] install failed")
        return False
    logger.info(
        "[REQUEST-MANUAL-PUSH-MP] %s",
        "installed" if changed else "already-installed",
    )
    return True


__all__ = [
    "install_request_admin_manual_push_mp_patch",
    "patch_files",
]
