"""Add direct Emby item links to request-admin cards."""
from __future__ import annotations

import logging
import re
from pathlib import Path


logger = logging.getLogger(__name__)
_WORKSPACE = Path(__file__).resolve().parents[1]
_STATIC = _WORKSPACE / "static/js/requests-admin.js"
_TEMPLATE = _WORKSPACE / "templates/requests_admin.html"
_SCRIPT_QUERY = "request-emby-link-v442-20261117"
_HDHIVE_BUTTON = '<button type="button" @click.stop="openHDHivePage(item)"'
_LINK_METHOD = """            requestEmbyLink(item) {
                const embyId = String(this.libraryItemIds[this.requestLibraryKey(item)] || '').trim();
                if (
                    /^[A-Za-z0-9_-]{1,128}$/.test(embyId)
                    && window.EmbyLinks
                    && typeof window.EmbyLinks.item === 'function'
                    && window.EmbyLinks.base
                ) return window.EmbyLinks.item(embyId, window.EmbyLinks.serverId);
                const title = String(item?.title || '').trim();
                if (!title || !window.EmbyLinks || !window.EmbyLinks.base) return '';
                const query = new URLSearchParams({ query: title }).toString();
                return window.EmbyLinks.base + '/web/index.html#!/search?' + query;
            },

"""


def _patch_static_text(text: str) -> tuple[str, bool]:
    if 'requestEmbyLink(item)' in text:
        return text, False
    anchor = "            requestPosterUsesLibrary(item) {"
    if text.count(anchor) != 1:
        raise ValueError("expected one requestPosterUsesLibrary method")
    text = text.replace(anchor, _LINK_METHOD + anchor, 1)
    old_filter = """                const completed = this.requests.filter(item =>
                    Number(item?.status) === 2 &&
                    (item?.media_type === 'movie' || item?.media_type === 'tv') &&"""
    new_filter = """                const linkable = this.requests.filter(item =>
                    (item?.media_type === 'movie' || item?.media_type === 'tv') &&"""
    if text.count(old_filter) != 1:
        raise ValueError("expected one completed request library filter")
    text = text.replace(old_filter, new_filter, 1)
    if text.count("if (!completed.length) return;") != 1:
        raise ValueError("expected one completed request length guard")
    text = text.replace(
        "if (!completed.length) return;",
        "if (!linkable.length) return;",
        1,
    )
    if text.count("const items = completed.map(item => ({") != 1:
        raise ValueError("expected one completed request map")
    text = text.replace(
        "const items = completed.map(item => ({",
        "const items = linkable.map(item => ({",
        1,
    )
    return text, True


def _patch_template_text(text: str) -> tuple[str, bool]:
    if 'requestEmbyLink(item)' in text or "requestTmdbLink(item)" in text:
        return text, False
    if text.count(_HDHIVE_BUTTON) != 1:
        raise ValueError("expected one request-card HDHive button")
    anchor = f'<button type="button" @click.stop="openHDHivePage(item)"'
    block_start = text.index(anchor)
    line_start = text.rfind("\n", 0, block_start) + 1
    indent = text[line_start:block_start]
    emby_link = (
        f'{indent}<a x-show="requestEmbyLink(item)" :href="requestEmbyLink(item)" '
        'target="_blank" rel="noopener noreferrer" @click.stop\n'
        f'{indent}   class="w-6 h-6 shrink-0 inline-flex items-center justify-center rounded-lg '
        'text-sky-500 hover:text-sky-700 hover:bg-sky-50 dark:hover:bg-sky-500/10 transition-colors"\n'
        f'{indent}   :title="\'在 Emby 中查找或查看 \' + item.title" '
        ':aria-label="\'在 Emby 中查找或查看 \' + item.title">\n'
        f'{indent}    <i class="fa-solid fa-film text-[10px]"></i>\n'
        f'{indent}</a>\n'
    )
    text = text[:line_start] + emby_link + text[line_start:]
    pattern = re.compile(r'(/static/js/requests-admin\.js\?v=)[^"\']+')
    if len(pattern.findall(text)) != 1:
        raise ValueError("expected one requests-admin script URL")
    text = pattern.sub(r"\g<1>" + _SCRIPT_QUERY, text, count=1)
    return text, True


def patch_files(static_path: Path = _STATIC, template_path: Path = _TEMPLATE) -> bool:
    static_text, static_changed = _patch_static_text(static_path.read_text(encoding="utf-8"))
    template_text, template_changed = _patch_template_text(template_path.read_text(encoding="utf-8"))
    if static_changed:
        static_path.write_text(static_text, encoding="utf-8")
    if template_changed:
        template_path.write_text(template_text, encoding="utf-8")
    return static_changed or template_changed


def install_request_admin_emby_link_patch() -> bool:
    try:
        changed = patch_files()
    except Exception:
        logger.exception("[REQUEST-EMBY-LINK] install failed")
        return False
    logger.info(
        "[REQUEST-EMBY-LINK] %s",
        "installed" if changed else "already-installed",
    )
    return True


__all__ = ["install_request_admin_emby_link_patch", "patch_files"]
