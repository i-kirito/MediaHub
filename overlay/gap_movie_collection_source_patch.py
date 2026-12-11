"""Preserve the Emby BoxSet ID while scanning movie collections.

The native scanner already reads each BoxSet and its members. Older code kept
only the TMDB collection ID when building a gap card, which made the front end
guess the Emby target later. This patch keeps the BoxSet's real ``Id`` in the
result from the original scan.
"""

from __future__ import annotations

import logging
from pathlib import Path


logger = logging.getLogger(__name__)
_MARKER = "ep-gap-series-boxset-id-v262"
_WORKSPACE = Path(__file__).resolve().parents[1]
_SOURCE = _WORKSPACE / "overlay/refiner_engine/movie_collection_gaps.py"

_OLD_COLLECTION = '''        collection = {
            "id": collection_id,
            "name": str(boxset.get("Name") or boxset.get("CollectionName") or "").strip(),
        }'''
_NEW_COLLECTION = '''        collection = {
            "id": collection_id,
            "emby_id": boxset_id,
            "name": str(boxset.get("Name") or boxset.get("CollectionName") or "").strip(),
        }'''

_OLD_GROUP = '''            {
                "name": str(collection.get("name") or "").strip(),
                "present_tmdb_ids": set(),
                "records_by_tmdb": {},
            },
        )
        if not group["name"] and collection.get("name"):
            group["name"] = str(collection.get("name") or "").strip()'''
_NEW_GROUP = '''            {
                "name": str(collection.get("name") or "").strip(),
                "emby_id": str(collection.get("emby_id") or "").strip(),
                "present_tmdb_ids": set(),
                "records_by_tmdb": {},
            },
        )
        if not group["name"] and collection.get("name"):
            group["name"] = str(collection.get("name") or "").strip()
        if not group["emby_id"] and collection.get("emby_id"):
            group["emby_id"] = str(collection.get("emby_id") or "").strip()'''

_OLD_RESULT = '''                "collection_id": str(collection_id),
                "collection_tmdb_id": str(collection_id),
                "anchor_tmdb_id": str(latest_tmdb_id),'''
_NEW_RESULT = '''                "collection_id": str(collection_id),
                "collection_tmdb_id": str(collection_id),
                "collection_emby_id": str(group.get("emby_id") or ""),
                "anchor_tmdb_id": str(latest_tmdb_id),'''


def _patch_source_text(text: str) -> tuple[str, bool]:
    if _MARKER in text:
        return text, False
    counts = {
        "collection": text.count(_OLD_COLLECTION),
        "group": text.count(_OLD_GROUP),
        "result": text.count(_OLD_RESULT),
    }
    if counts != {"collection": 1, "group": 1, "result": 1}:
        raise ValueError(f"unexpected movie collection source shape: {counts}")
    patched = text.replace(_OLD_COLLECTION, _NEW_COLLECTION, 1)
    patched = patched.replace(_OLD_GROUP, _NEW_GROUP, 1)
    patched = patched.replace(_OLD_RESULT, _NEW_RESULT, 1)
    return f"# {_MARKER}\n{patched}", True


def install_gap_movie_collection_source_patch() -> bool:
    try:
        text, changed = _patch_source_text(_SOURCE.read_text())
        if changed:
            _SOURCE.write_text(text)
        logger.info(
            "[GAP-SERIES-EMBY] %s native BoxSet ID preservation",
            "installed" if changed else "already-installed",
        )
        return True
    except Exception:
        logger.exception("[GAP-SERIES-EMBY] native BoxSet ID patch failed")
        return False

