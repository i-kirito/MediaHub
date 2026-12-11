"""Expose a read-only 115 file viewer for successful HDHive request jobs."""
from __future__ import annotations

import logging
from pathlib import Path

logger = logging.getLogger(__name__)
_MARKER = "ep-hdhive-file-preview"


def install_request_admin_hdhive_files_patch() -> bool:
    """Extend the existing request-card button without replacing the vendor template."""
    path = Path(__file__).resolve().parents[1] / "templates" / "requests_admin.html"
    try:
        text = path.read_text(encoding="utf-8")
    except OSError:
        logger.exception("[REQUEST-HDHIVE-FILES] template read failed")
        return False
    if _MARKER in text:
        return True

    old = '''<template x-if="canApproveRequests && item.is_quick_import && item.status !== 2">
                                    <button type="button" @click="$dispatch('open-quick-link-files', { tmdb_id: item.tmdb_id, season: item.season, title: item.title })" title="查看用户提供的文件" aria-label="查看用户提供的文件" class="px-1.5 py-1.5 bg-indigo-500 hover:bg-indigo-600 text-white rounded-lg text-[10px] font-bold transition shadow-sm flex items-center shrink-0">
                                        <i class="fa-solid fa-folder-open mr-1 text-[10px]"></i>查看文件
                                    </button>
                                </template>'''
    new = '''<!-- ep-hdhive-file-preview: quick-import and automatic HDHive shares use the same read-only viewer. -->
                                <template x-if="canApproveRequests && ((item.is_quick_import && item.status !== 2) || item.hdhive_file_available)">
                                    <button type="button" @click="$dispatch('open-quick-link-files', { tmdb_id: item.tmdb_id, season: item.season, title: item.title, source: item.hdhive_file_available ? 'hdhive' : 'quick_import' })" :title="item.hdhive_file_available ? '查看影巢转存文件' : '查看用户提供的文件'" :aria-label="item.hdhive_file_available ? '查看影巢转存文件' : '查看用户提供的文件'" class="px-1.5 py-1.5 bg-indigo-500 hover:bg-indigo-600 text-white rounded-lg text-[10px] font-bold transition shadow-sm flex items-center shrink-0">
                                        <i class="fa-solid fa-folder-open mr-1 text-[10px]"></i>查看文件
                                    </button>
                                </template>'''
    if old not in text:
        logger.error("[REQUEST-HDHIVE-FILES] expected request-card button was not found")
        return False
    text = text.replace(old, new, 1)
    old_break = "item.is_quick_import || [0, 1, 4, 7].includes(item.status)"
    new_break = "item.is_quick_import || item.hdhive_file_available || [0, 1, 4, 7].includes(item.status)"
    if old_break not in text:
        logger.error("[REQUEST-HDHIVE-FILES] expected footer layout expression was not found")
        return False
    text = text.replace(old_break, new_break, 1)
    try:
        path.write_text(text, encoding="utf-8")
    except OSError:
        logger.exception("[REQUEST-HDHIVE-FILES] template write failed")
        return False
    logger.info("[REQUEST-HDHIVE-FILES] automatic HDHive file button installed")
    return True


__all__ = ["install_request_admin_hdhive_files_patch"]
