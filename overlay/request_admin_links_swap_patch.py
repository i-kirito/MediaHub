"""Swap request-admin card links: title chip opens TMDB, poster opens Emby."""
from __future__ import annotations

import logging
import re
from pathlib import Path


logger = logging.getLogger(__name__)
_WORKSPACE = Path(__file__).resolve().parents[1]
_STATIC = _WORKSPACE / "static/js/requests-admin.js"
_TEMPLATE = _WORKSPACE / "templates/requests_admin.html"
_SCRIPT_QUERY = "request-links-swap-v461-20261119"
_MARKER = "requestTmdbLink(item)"

_TMDB_METHOD = """            requestTmdbLink(item) {
                const tmdbId = String(item?.tmdb_id || '').trim();
                if (!/^\\d{1,12}$/.test(tmdbId)) return '';
                const kind = String(item?.media_type || '').toLowerCase() === 'tv' ? 'tv' : 'movie';
                return 'https://www.themoviedb.org/' + kind + '/' + tmdbId;
            },

"""

_OLD_POSTER_USES = """            requestPosterUsesLibrary(item) {
                if (Number(item?.status) !== 2) return false;
                const embyId = String(this.libraryItemIds[this.requestLibraryKey(item)] || '').trim();
                return /^[A-Za-z0-9_-]{1,128}$/.test(embyId);
            },
"""
_NEW_POSTER_USES = """            requestPosterUsesLibrary(item) {
                return Boolean(this.requestEmbyLink(item));
            },
"""

_OLD_POSTER_LINK = """            requestPosterLink(item) {
                if (this.requestPosterUsesLibrary(item) && window.EmbyLinks && typeof window.EmbyLinks.item === 'function') {
                    return window.EmbyLinks.item(
                        this.libraryItemIds[this.requestLibraryKey(item)],
                        window.EmbyLinks.serverId,
                    );
                }
                return this.tmdbRequestUrl(item);
            },
"""
_NEW_POSTER_LINK = """            requestPosterLink(item) {
                return this.requestEmbyLink(item) || this.tmdbRequestUrl(item);
            },
"""

_EMBY_TITLE_LINK_RE = re.compile(
    r'<a x-show="requestEmbyLink\(item\)"[\s\S]*?</a>\n',
)


def _tmdb_title_link(indent: str) -> str:
    return (
        f'{indent}<a x-show="requestTmdbLink(item)" :href="requestTmdbLink(item)" '
        'target="_blank" rel="noopener noreferrer" @click.stop\n'
        f'{indent}   class="w-6 h-6 shrink-0 inline-flex items-center justify-center rounded-lg '
        'text-cyan-600 hover:text-cyan-700 hover:bg-cyan-50 dark:hover:bg-cyan-500/10 transition-colors"\n'
        f'{indent}   :title="\'在 TMDB 中查看 \' + item.title" '
        ':aria-label="\'在 TMDB 中查看 \' + item.title">\n'
        f'{indent}    <i class="fa-solid fa-clapperboard text-[10px]"></i>\n'
        f'{indent}</a>\n'
    )


def _patch_static_text(text: str) -> tuple[str, bool]:
    changed = False
    if _MARKER not in text:
        anchor = "            requestPosterUsesLibrary(item) {"
        if text.count(anchor) != 1:
            raise ValueError("expected one request-admin poster link method")
        text = text.replace(anchor, _TMDB_METHOD + anchor, 1)
        changed = True
    if _OLD_POSTER_USES in text:
        text = text.replace(_OLD_POSTER_USES, _NEW_POSTER_USES, 1)
        changed = True
    elif _NEW_POSTER_USES not in text:
        raise ValueError("expected one request-admin poster library check")
    if _OLD_POSTER_LINK in text:
        text = text.replace(_OLD_POSTER_LINK, _NEW_POSTER_LINK, 1)
        changed = True
    elif _NEW_POSTER_LINK not in text:
        raise ValueError("expected one request-admin poster link body")
    return text, changed


def _patch_template_text(text: str) -> tuple[str, bool]:
    changed = False
    if "requestTmdbLink(item)" not in text:
        matches = list(_EMBY_TITLE_LINK_RE.finditer(text))
        if len(matches) != 1:
            raise ValueError("expected one request-admin Emby title link")
        match = matches[0]
        line_start = text.rfind("\n", 0, match.start()) + 1
        indent = text[line_start:match.start()]
        text = text[:line_start] + _tmdb_title_link(indent) + text[match.end():]
        changed = True

    pattern = re.compile(r'(/static/js/requests-admin\.js\?v=)[^"\']+')
    if len(pattern.findall(text)) != 1:
        raise ValueError("expected one requests-admin script URL")
    if f"v={_SCRIPT_QUERY}" not in text:
        text = pattern.sub(r"\g<1>" + _SCRIPT_QUERY, text, count=1)
        changed = True
    return text, changed


def patch_files(static_path: Path = _STATIC, template_path: Path = _TEMPLATE) -> bool:
    static_text, static_changed = _patch_static_text(static_path.read_text(encoding="utf-8"))
    template_text, template_changed = _patch_template_text(template_path.read_text(encoding="utf-8"))
    if static_changed:
        static_path.write_text(static_text, encoding="utf-8")
    if template_changed:
        template_path.write_text(template_text, encoding="utf-8")
    return static_changed or template_changed


def install_request_admin_links_swap_patch() -> bool:
    try:
        changed = patch_files()
    except Exception:
        logger.exception("[REQUEST-LINKS-SWAP] install failed")
        return False
    logger.info(
        "[REQUEST-LINKS-SWAP] %s",
        "installed" if changed else "already-installed",
    )
    return True


__all__ = ["install_request_admin_links_swap_patch", "patch_files"]
