"""Make movie-series gap posters use and open their real Emby BoxSet item.

Movie-franchise gap cards use a synthetic ``movie-collection:<tmdb-id>``
series id.  The backend enrichment patch adds the matching Emby BoxSet item
ID; use that for the poster link and the Emby poster proxy while leaving
ordinary TV-series item links unchanged.  If the mapping is unavailable, fail
closed instead of opening a wrong library or synthetic item URL.
"""

from __future__ import annotations

import logging
from pathlib import Path


logger = logging.getLogger(__name__)
_MARKER = "ep-gap-series-poster-emby-item-v262"
_OLD_MARKER = "ep-gap-series-poster-library-v261"
_COVER_MARKER = "ep-gap-series-poster-cover-priority-v266"
_WORKSPACE = Path(__file__).resolve().parents[1]
_TEMPLATE = _WORKSPACE / "templates/gaps.html"
_OLD = "            if (this.isMovieFranchise(series)) return '#';"
_OLD_V261 = """            if (this.isMovieFranchise(series)) {
                const libraryId = String(
                    series?.library_id
                    || series?.libraryId
                    || (Array.isArray(series?.library_ids) ? series.library_ids[0] : '')
                    || ''
                ).trim();
                const serverId = this.resolveEmbyServerId();
                return libraryId
                    && window.EmbyLinks
                    && typeof window.EmbyLinks.library === 'function'
                    ? window.EmbyLinks.library(libraryId, serverId)
                    : '#';
            }"""
_NEW = """            if (this.isMovieFranchise(series)) {
                const itemId = String(
                    series?.collection_emby_id
                    || series?.collectionEmbyId
                    || series?.collection_item_id
                    || series?.boxset_id
                    || ''
                ).trim();
                const serverId = this.resolveEmbyServerId();
                return itemId
                    && window.EmbyLinks
                    && typeof window.EmbyLinks.item === 'function'
                    ? window.EmbyLinks.item(itemId, serverId)
                    : '#';
            }"""
_OLD_COVER = "                return this.movieCollectionPoster(series) || String(series?.poster || '').trim();"
_NEW_COVER = "                return String(series?.poster || '').trim() || this.movieCollectionPoster(series);"


def _patch_template_text(text: str) -> tuple[str, bool]:
    changed = False
    if _MARKER in text:
        pass
    elif _OLD_MARKER in text:
        count = text.count(_OLD_V261)
        if count != 1:
            raise ValueError(f"expected one v261 movie-franchise guard, found {count}")
        text = text.replace(_OLD_MARKER, _MARKER, 1).replace(_OLD_V261, _NEW, 1)
        changed = True
    else:
        count = text.count(_OLD)
        if count != 1:
            raise ValueError(f"expected one movie-franchise poster guard, found {count}")
        text = "<!-- " + _MARKER + " -->\n" + text.replace(_OLD, _NEW, 1)
        changed = True

    if _COVER_MARKER not in text:
        count = text.count(_OLD_COVER)
        if count != 1:
            raise ValueError(f"expected one movie-franchise cover expression, found {count}")
        text = "<!-- " + _COVER_MARKER + " -->\n" + text.replace(_OLD_COVER, _NEW_COVER, 1)
        changed = True
    return text, changed


def patch_template(path: Path = _TEMPLATE) -> bool:
    text, changed = _patch_template_text(path.read_text())
    if changed:
        path.write_text(text)
    return changed


def install_gap_series_poster_link_patch() -> bool:
    try:
        changed = patch_template()
    except Exception:
        logger.exception("[GAP-SERIES-POSTER] install failed")
        return False
    logger.info(
        "[GAP-SERIES-POSTER] %s movie-franchise posters use Emby cover first",
        "installed" if changed else "already-installed",
    )
    return True
