"""Make download-center deep links searchable by downloader task identifiers.

The request hall links to ``/downloads?q=<task_id>``.  The download-center
snapshot already exposes the task identifier (and, depending on the client,
the raw hash/id), but the vendor search expression only included display
metadata.  Patch the shipped asset at startup so qBittorrent and Transmission
links both resolve without changing the persisted task or request records.
"""

from __future__ import annotations

import logging
import os
import tempfile
from pathlib import Path

logger = logging.getLogger(__name__)

_MARKER = "ep-download-search-task-id-v264"
_WORKSPACE = Path(__file__).resolve().parents[1]
_STATIC = _WORKSPACE / "static/js/downloads.js"
_TEMPLATE = _WORKSPACE / "templates/downloads.html"
_SCRIPT_URL = "/static/js/downloads.js?v={{ asset_version }}"
_SCRIPT_URL_NEW = _SCRIPT_URL + "-download-task-id-v264"
_INIT_OLD = "const params=new URLSearchParams(location.search);this.query=params.get('q')||'';const quickAction=params.get('action')||'';"
_INIT_NEW = _INIT_OLD + "\n            if(this.query.trim()){this.selectedClient='all';this.resetFilters();this.rememberedView=null}"
_QUERY_OLD = "const q=this.query.trim().toLowerCase();"
_IDENTIFIERS = "[t.task_id,t.hash,t.id].some(id=>id!=null&&String(id).toLowerCase()===q)"
_QUERY_NEW = _QUERY_OLD + "\n            const exactTaskQuery=!!q&&this.tasks.some(t=>" + _IDENTIFIERS + ");"
_OLD = "&& (!q||[t.name,t.client_name,t.category,(t.tags||[]).join(' '),t.link?.title,String(t.link?.request_id||'')].join(' ').toLowerCase().includes(q)))"
_NEW = "&& (!q||(exactTaskQuery?" + _IDENTIFIERS + ":[t.name,t.client_name,t.category,String(t.task_id??''),String(t.hash??''),String(t.id??''),(t.tags||[]).join(' '),t.link?.title,String(t.link?.request_id||'')].join(' ').toLowerCase().includes(q))))"


def patch_text(text: str) -> tuple[str, bool]:
    """Return patched JavaScript and whether a write is needed."""

    if _MARKER in text:
        if text.count(_NEW) != 1 or text.count(_INIT_NEW) != 1 or text.count(_QUERY_NEW) != 1:
            raise ValueError("download-center marker exists without the complete search patch")
        return text, False
    count = text.count(_OLD)
    if count != 1:
        raise ValueError(f"expected one download search expression, found {count}")
    if text.count(_INIT_OLD) != 1 or text.count(_QUERY_OLD) != 1:
        raise ValueError("expected one download-center URL query initialization")
    text = text.replace(_OLD, _NEW, 1).replace(_INIT_OLD, _INIT_NEW, 1).replace(_QUERY_OLD, _QUERY_NEW, 1)
    return text + f"\n// {_MARKER}\n", True


def patch_template_text(text: str) -> tuple[str, bool]:
    if _MARKER in text:
        if text.count(_SCRIPT_URL_NEW) != 1:
            raise ValueError("download-center marker exists without the cache query")
        return text, False
    if text.count(_SCRIPT_URL) != 1:
        raise ValueError("expected one download-center script cache query")
    text = text.replace(_SCRIPT_URL, _SCRIPT_URL_NEW, 1)
    return text + f"\n<!-- {_MARKER} -->\n", True


def _atomic_write(path: Path, text: str) -> None:
    fd, temporary = tempfile.mkstemp(prefix=path.name + ".", dir=path.parent)
    try:
        os.fchmod(fd, path.stat().st_mode & 0o777)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def patch_files(path: Path = _STATIC, template_path: Path = _TEMPLATE) -> bool:
    text, changed = patch_text(path.read_text(encoding="utf-8"))
    template_text, template_changed = patch_template_text(template_path.read_text(encoding="utf-8"))
    if changed:
        _atomic_write(path, text)
    if template_changed:
        _atomic_write(template_path, template_text)
    return changed or template_changed


def install_download_search_patch() -> bool:
    try:
        changed = patch_files()
    except Exception:
        logger.exception("[DOWNLOAD-SEARCH] install failed")
        return False
    logger.info(
        "[DOWNLOAD-SEARCH] %s task_id/hash/id search fields",
        "installed" if changed else "already-installed",
    )
    return True
