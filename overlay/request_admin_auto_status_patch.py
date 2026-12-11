"""Expose read-only MoviePilot and HDHive state on request-admin cards."""
from __future__ import annotations

import asyncio
import json
import logging
import re
import time
from pathlib import Path
from typing import Any, Callable

from fastapi import Depends, Request
from fastapi.routing import APIRoute


logger = logging.getLogger(__name__)
_WORKSPACE = Path(__file__).resolve().parents[1]
_STATIC = _WORKSPACE / "static/js/requests-admin.js"
_TEMPLATE = _WORKSPACE / "templates/requests_admin.html"
_SCRIPT_QUERY = "request-auto-status-v461-20261119"
_MAX_ITEMS = 12
_CACHE_TTL = 15.0
_STATUS_CACHE: dict[str, tuple[float, dict[str, dict[str, Any]]]] = {}
_CHINESE_NUMBERS = {
    "零": 0,
    "〇": 0,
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


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _normalise_episodes(value: Any) -> list[int]:
    if isinstance(value, (list, tuple, set)):
        raw_values = value
    else:
        text = str(value or "").strip()
        if not text:
            return []
        raw_values = re.findall(r"\d+", text)
    return sorted({episode for item in raw_values if (episode := _safe_int(item, 0)) > 0})


def _normalise_items(payload: Any) -> list[dict[str, Any]]:
    raw_items = payload.get("items") if isinstance(payload, dict) else payload
    if not isinstance(raw_items, list):
        return []
    items: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in raw_items[:_MAX_ITEMS]:
        if not isinstance(raw, dict):
            continue
        tmdb_id = _safe_int(raw.get("tmdb_id"), 0)
        media_type = str(raw.get("media_type") or "").strip().lower()
        if media_type not in {"movie", "tv"} or tmdb_id <= 0:
            continue
        season = max(0, _safe_int(raw.get("season"), 0)) if media_type == "tv" else 0
        key = f"{media_type}:{tmdb_id}:{season}"
        if key in seen:
            continue
        seen.add(key)
        items.append(
            {
                "key": key,
                "tmdb_id": tmdb_id,
                "season": season,
                "media_type": media_type,
                "title": str(raw.get("title") or "").strip()[:200],
                "episodes": _normalise_episodes(raw.get("episodes")) if media_type == "tv" else [],
            }
        )
    return items


def _subscription_key(subscription: dict[str, Any]) -> str:
    tmdb_id = _safe_int(
        subscription.get("tmdbid")
        or subscription.get("tmdb_id")
        or str(subscription.get("mediaid") or "").removeprefix("tmdb:"),
        0,
    )
    if tmdb_id <= 0:
        return ""
    media_type = "movie" if str(subscription.get("type") or "").lower() in {"movie", "电影"} else "tv"
    season = 0 if media_type == "movie" else max(0, _safe_int(subscription.get("season"), 0))
    return f"{media_type}:{tmdb_id}:{season}"


def _moviepilot_status(subscription: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(subscription, dict):
        return {
            "status": "missing",
            "label": "MP 未找到订阅",
            "detail": "自动任务仍在重试",
        }

    state = str(subscription.get("state") or "").strip().upper()
    total = max(0, _safe_int(subscription.get("total_episode"), 0))
    completed = max(0, _safe_int(subscription.get("completed_episode"), 0))
    lack = max(0, _safe_int(subscription.get("lack_episode"), 0))
    progress = ""
    if total > 0:
        progress = f"{completed}/{total}"
        if lack > 0:
            progress += f"，缺 {lack} 集"

    if total > 0 and completed >= total and lack == 0:
        return {
            "status": "completed",
            "label": "MP 已完成",
            "detail": "等待 Emby 入库",
            "completed": completed,
            "total": total,
            "lack": lack,
        }
    labels = {
        "R": ("running", "MP 订阅中"),
        "P": ("paused", "MP 已暂停"),
        "S": ("stopped", "MP 已停止"),
    }
    status, label = labels.get(state, ("unknown", "MP 状态未知"))
    return {
        "status": status,
        "label": label,
        "detail": progress or "等待 MoviePilot 搜索下载",
        "completed": completed,
        "total": total,
        "lack": lack,
    }


def _coverage_text(item: dict[str, Any]) -> str:
    parts: list[str] = []
    for key in (
        "title",
        "name",
        "remark",
        "description",
        "subtitle",
        "resource_name",
        "resource_title",
        "share_name",
    ):
        value = item.get(key)
        if isinstance(value, list):
            parts.extend(str(part) for part in value if part)
        elif value:
            parts.append(str(value))
    return re.sub(r"\s+", " ", " ".join(parts)).strip().lower()


def _chinese_number(value: str) -> int:
    text = str(value or "").strip()
    if not text or "十" in text:
        return 0
    digits = [_CHINESE_NUMBERS.get(char, -1) for char in text]
    if not digits or any(digit < 0 for digit in digits):
        return 0
    return _safe_int("".join(str(digit) for digit in digits), 0)


def _coverage_seasons(item: dict[str, Any]) -> tuple[bool, set[int]]:
    text = _coverage_text(item)
    seasons: set[int] = set()
    for left, right in re.findall(
        r"(?<![a-z0-9])s0?(\d{1,2})\s*(?:-|~|至|到|to)\s*s?0?(\d{1,2})(?!\d)",
        text,
        re.I,
    ):
        start, end = sorted((_safe_int(left, 0), _safe_int(right, 0)))
        if start > 0 and end > 0:
            seasons.update(range(start, min(end, 99) + 1))
    for left, right in re.findall(
        r"(?:第\s*)?(\d{1,2})\s*(?:-|~|至|到)\s*(\d{1,2})\s*季",
        text,
    ):
        start, end = sorted((_safe_int(left, 0), _safe_int(right, 0)))
        if start > 0 and end > 0:
            seasons.update(range(start, min(end, 99) + 1))
    for left, right in re.findall(
        r"第\s*([零〇一二两三四五六七八九]{1,3})\s*(?:-|~|至|到)\s*([零〇一二两三四五六七八九]{1,3})\s*季",
        text,
    ):
        start, end = sorted((_chinese_number(left), _chinese_number(right)))
        if start > 0 and end > 0:
            seasons.update(range(start, min(end, 99) + 1))
    seasons.update(
        _safe_int(value, 0)
        for value in re.findall(r"(?<![a-z0-9])s0?(\d{1,2})(?!\d)", text)
    )
    seasons.update(
        _safe_int(value, 0)
        for value in re.findall(r"(?:season|第)\s*0?(\d{1,2})\s*季?", text, re.I)
    )
    seasons.update(
        _chinese_number(value)
        for value in re.findall(r"第\s*([零〇一二两三四五六七八九]{1,3})\s*季", text)
    )
    for value in re.findall(r"([零〇一二两三四五六七八九]{2,})\s*季", text):
        expanded = {_CHINESE_NUMBERS.get(char, 0) for char in value}
        if expanded and all(expanded):
            seasons.update(expanded)
    for value in re.findall(
        r"(?:全|共|总共)?\s*(\d{1,2}|[零〇一二两三四五六七八九]{1,3})\s*季\s*(?:全|完整|全集|合集|完结|完)",
        text,
    ):
        count = _safe_int(value, 0) or _chinese_number(value)
        if count > 0:
            seasons.update(range(1, min(count, 99) + 1))
    for value in re.findall(r"(?:全|共|总共)\s*(\d{1,2}|[零〇一二两三四五六七八九]{1,3})\s*季", text):
        count = _safe_int(value, 0) or _chinese_number(value)
        if count > 0:
            seasons.update(range(1, min(count, 99) + 1))
    clean = {season for season in seasons if season > 0}
    return bool(clean), clean


def _coverage_episodes(item: dict[str, Any], season: int) -> set[int]:
    text = _coverage_text(item)
    episodes: set[int] = set()
    for item_season, start, end in re.findall(
        r"(?<![a-z0-9])s0?(\d{1,2})[ ._-]*e0*(\d{1,4})(?:\s*(?:-|~|至|到)\s*(?:s0?\d{1,2}[ ._-]*)?e?0*(\d{1,4}))?(?!\d)",
        text,
        re.I,
    ):
        if _safe_int(item_season, 0) != season:
            continue
        left, right = sorted((_safe_int(start, 0), _safe_int(end or start, 0)))
        if left > 0:
            episodes.update(range(left, min(right, left + 500) + 1))
    for value in re.findall(
        r"(?:全|共|总共)\s*0*(\d{1,4})\s*[集期话話]",
        text,
    ):
        count = _safe_int(value, 0)
        if count > 0:
            episodes.update(range(1, min(count, 500) + 1))
    for value in re.findall(
        r"0*1\s*(?:-|~|至|到)\s*0*(\d{1,4})\s*[集期话話]",
        text,
    ):
        end = _safe_int(value, 0)
        if end > 0:
            episodes.update(range(1, min(end, 500) + 1))
    return episodes


def _hdhive_coverage(item: dict[str, Any], season: int) -> str:
    if season <= 0:
        return "match"
    known, seasons = _coverage_seasons(item)
    if not known:
        return "unmarked"
    if season not in seasons:
        return "mismatch"
    return "match"


def _hdhive_status(
    results: list[dict[str, Any]] | None,
    *,
    season: int = 0,
    episodes: list[int] | None = None,
) -> dict[str, Any]:
    rows = [item for item in (results or []) if isinstance(item, dict)]
    if not rows:
        return {
            "status": "empty",
            "label": "影巢暂无资源",
            "detail": f"按目标 TMDB 精确查询 S{season:02d}" if season > 0 else "按目标 TMDB 精确查询",
            "count": 0,
            "valid_count": 0,
            "matched_count": 0,
            "mismatch_count": 0,
            "unmarked_count": 0,
        }
    valid_rows = [
        item
        for item in rows
        if str(item.get("validate_status") or "").strip().lower() in {"valid", "有效"}
    ]
    valid_count = len(valid_rows)
    if season > 0:
        target_episodes = set(episodes or [])
        matched_rows: list[dict[str, Any]] = []
        mismatch_count = 0
        unmarked_count = 0
        for item in valid_rows:
            coverage = _hdhive_coverage(item, season)
            if coverage == "unmarked":
                unmarked_count += 1
                continue
            if coverage == "mismatch":
                mismatch_count += 1
                continue
            explicit_episodes = _coverage_episodes(item, season)
            if target_episodes and explicit_episodes and not target_episodes.intersection(explicit_episodes):
                mismatch_count += 1
                continue
            matched_rows.append(item)
        matched_count = len(matched_rows)
        if matched_count:
            return {
                "status": "available",
                "label": f"影巢有 {matched_count} 条 S{season:02d} 资源",
                "detail": f"共 {len(rows)} 条，{valid_count} 条有效",
                "count": len(rows),
                "valid_count": valid_count,
                "matched_count": matched_count,
                "mismatch_count": mismatch_count,
                "unmarked_count": unmarked_count,
            }
        if valid_count == 0:
            return {
                "status": "invalid",
                "label": f"影巢 {len(rows)} 条资源不可用",
                "detail": "链接均未通过校验",
                "count": len(rows),
                "valid_count": 0,
                "matched_count": 0,
                "mismatch_count": mismatch_count,
                "unmarked_count": unmarked_count,
            }
        if mismatch_count:
            details: list[str] = [f"{mismatch_count} 条季数不符"]
            if unmarked_count:
                details.append(f"{unmarked_count} 条未标季")
            return {
                "status": "season_mismatch",
                "label": f"影巢未发现 S{season:02d} 资源",
                "detail": f"{len(rows)} 条中 " + "，".join(details),
                "count": len(rows),
                "valid_count": valid_count,
                "matched_count": 0,
                "mismatch_count": mismatch_count,
                "unmarked_count": unmarked_count,
            }
        return {
            "status": "unverified",
            "label": f"影巢 {len(rows)} 条未标 S{season:02d}",
            "detail": "需核对文件清单后再转存",
            "count": len(rows),
            "valid_count": valid_count,
            "matched_count": 0,
            "mismatch_count": 0,
            "unmarked_count": unmarked_count,
        }
    detail = f"其中 {valid_count} 条有效" if valid_count else "等待人工确认资源状态"
    return {
        "status": "available" if valid_count else "unverified",
        "label": f"影巢有 {len(rows)} 条资源",
        "detail": detail,
        "count": len(rows),
        "valid_count": valid_count,
        "matched_count": valid_count,
        "mismatch_count": 0,
        "unmarked_count": 0,
    }


async def _fetch_moviepilot_statuses(items: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    from overlay.refiner_engine.services.moviepilot import MoviePilotClient

    client = MoviePilotClient()
    try:
        subscriptions = await asyncio.wait_for(client.list_subscriptions(), timeout=20)
        if client.last_error:
            raise RuntimeError(client.last_error)
        by_key: dict[str, dict[str, Any]] = {}
        for subscription in subscriptions:
            key = _subscription_key(subscription)
            if key and key not in by_key:
                by_key[key] = subscription
        return {
            item["key"]: _moviepilot_status(by_key.get(item["key"]))
            for item in items
        }
    except Exception as exc:
        logger.warning("[REQUEST-AUTO-STATUS] MoviePilot state unavailable: %s", type(exc).__name__)
        error = {
            "status": "error",
            "label": "MP 状态读取失败",
            "detail": "稍后自动重试",
        }
        return {item["key"]: dict(error) for item in items}
    finally:
        await client.close()


async def _fetch_hdhive_statuses(items: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    from overlay.refiner_engine.services.official_hdhive import (
        RefinerHDHiveClient as HDHiveClient,
    )

    semaphore = asyncio.Semaphore(3)

    async def check(item: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        async with semaphore:
            client = HDHiveClient()
            try:
                results = await asyncio.wait_for(
                    client.search(
                        keyword="",
                        tmdb_id=item["tmdb_id"],
                        emby_item_id="",
                        media_type=item["media_type"],
                    ),
                    timeout=20,
                )
                return item["key"], _hdhive_status(
                    results,
                    season=item["season"],
                    episodes=item.get("episodes") or [],
                )
            except Exception as exc:
                logger.warning(
                    "[REQUEST-AUTO-STATUS] HDHive check failed key=%s error=%s",
                    item["key"],
                    type(exc).__name__,
                )
                return item["key"], {
                    "status": "error",
                    "label": "影巢检查失败",
                    "detail": "稍后自动重试",
                    "count": 0,
                    "valid_count": 0,
                }
            finally:
                await client.close()

    pairs = await asyncio.gather(*(check(item) for item in items))
    return dict(pairs)


async def _auto_status_payload(request: Request) -> dict[str, Any]:
    try:
        payload = await request.json()
    except Exception:
        return {"status": "error", "message": "请求数据格式无效", "data": {}}
    items = _normalise_items(payload)
    if not items:
        return {"status": "success", "data": {}}

    cache_key = json.dumps(
        [
            {
                key: item[key]
                for key in ("key", "tmdb_id", "season", "media_type", "title", "episodes")
            }
            for item in items
        ],
        ensure_ascii=False,
        sort_keys=True,
    )
    cached = _STATUS_CACHE.get(cache_key)
    now = time.monotonic()
    if cached and now - cached[0] <= _CACHE_TTL:
        return {"status": "success", "data": cached[1]}

    mp_status, hdhive_status = await asyncio.gather(
        _fetch_moviepilot_statuses(items),
        _fetch_hdhive_statuses(items),
    )
    data = {
        item["key"]: {
            "mp": mp_status.get(item["key"], _moviepilot_status(None)),
            "hdhive": hdhive_status.get(item["key"], _hdhive_status([])),
            "checked_at": int(time.time()),
        }
        for item in items
    }
    if len(_STATUS_CACHE) >= 128:
        oldest = min(_STATUS_CACHE, key=lambda key: _STATUS_CACHE[key][0])
        _STATUS_CACHE.pop(oldest, None)
    _STATUS_CACHE[cache_key] = (now, data)
    return {"status": "success", "data": data}


def _build_endpoint(require_admin: Callable[..., Any]) -> Callable[..., Any]:
    async def request_auto_status(
        request: Request,
        user=Depends(require_admin),
    ) -> dict[str, Any]:
        del user
        return await _auto_status_payload(request)

    return request_auto_status


_STATUS_BLOCK = """                                <div x-show="item.status === 1 && item.auto_status" x-cloak class="rounded-xl border border-sky-100 dark:border-sky-500/20 bg-sky-50/60 dark:bg-sky-500/5 px-2.5 py-2 text-[10px] space-y-1.5">
                                    <div :class="autoStatusTone(item.auto_status?.mp)" class="flex items-center gap-1.5 font-bold min-w-0">
                                        <i class="fa-solid fa-robot shrink-0"></i>
                                        <span class="truncate" x-text="autoStatusText(item, 'mp')"></span>
                                    </div>
                                    <div :class="autoStatusTone(item.auto_status?.hdhive)" class="flex items-center gap-1.5 font-bold min-w-0">
                                        <i class="fa-solid fa-cloud shrink-0"></i>
                                        <span class="truncate" x-text="autoStatusText(item, 'hdhive')"></span>
                                    </div>
                                </div>
"""

_STATIC_METHODS = """            async loadAutoStatus(loadSeq) {
                clearTimeout(this.autoStatusPollTimer);
                const automatic = this.requests.filter(item =>
                    Number(item?.status) === 1 &&
                    Number(item?.tmdb_id) > 0 &&
                    ['movie', 'tv'].includes(String(item?.media_type || '').toLowerCase()),
                );
                if (!automatic.length) return;
                const pollSeq = (Number(this.autoStatusPollSeq) || 0) + 1;
                this.autoStatusPollSeq = pollSeq;
                automatic.forEach(item => {
                    item.auto_status = {
                        mp: { status: 'loading', label: 'MP 状态同步中', detail: '' },
                        hdhive: { status: 'loading', label: '影巢检查中', detail: '' },
                    };
                });
                try {
                    const response = await fetch('/api/manage/requests/auto-status', {
                        method: 'POST',
                        headers: {
                            'Content-Type': 'application/json',
                            'Accept': 'application/json',
                        },
                        cache: 'no-store',
                        body: JSON.stringify({
                            items: automatic.map(item => ({
                                tmdb_id: Number(item.tmdb_id),
                                season: Number(item.season || 0),
                                media_type: String(item.media_type || ''),
                                title: String(item.title || '').slice(0, 200),
                                episodes: item.episodes ?? [],
                            })),
                        }),
                    });
                    const body = await response.json();
                    if (!response.ok || body.status !== 'success') {
                        throw new Error(body.message || body.detail || '自动下载状态同步失败');
                    }
                    if (pollSeq !== this.autoStatusPollSeq || loadSeq !== this.requestLoadSeq) return;
                    const byKey = body.data || {};
                    this.requests = this.requests.map(item => {
                        const key = `${item.media_type}:${Number(item.tmdb_id || 0)}:${Number(item.season || 0)}`;
                        return byKey[key] ? { ...item, auto_status: byKey[key] } : item;
                    });
                } catch (error) {
                    if (pollSeq !== this.autoStatusPollSeq || loadSeq !== this.requestLoadSeq) return;
                    automatic.forEach(item => {
                        item.auto_status = {
                            mp: { status: 'error', label: 'MP 状态读取失败', detail: '稍后自动重试' },
                            hdhive: { status: 'error', label: '影巢检查失败', detail: '稍后自动重试' },
                        };
                    });
                    this.requests = [...this.requests];
                } finally {
                    if (pollSeq === this.autoStatusPollSeq && loadSeq === this.requestLoadSeq) {
                        this.autoStatusPollTimer = setTimeout(
                            () => this.loadAutoStatus(loadSeq),
                            30000,
                        );
                    }
                }
            },

            autoStatusText(item, provider) {
                const state = item?.auto_status?.[provider] || {};
                return String(state.detail || '').trim()
                    ? `${state.label || '状态未知'} · ${state.detail}`
                    : (state.label || '状态待同步');
            },

            autoStatusTone(state) {
                const status = String(state?.status || '').toLowerCase();
                if (['error', 'invalid'].includes(status)) return 'text-rose-600 dark:text-rose-400';
                if (['completed', 'available'].includes(status)) return 'text-emerald-600 dark:text-emerald-400';
                if (['running', 'loading'].includes(status)) return 'text-sky-600 dark:text-sky-400';
                if (['season_mismatch', 'unverified'].includes(status)) return 'text-amber-600 dark:text-amber-400';
                return 'text-gray-500 dark:text-gray-400';
            },

"""


def _patch_static_text(text: str) -> tuple[str, bool]:
    changed = False
    if "async loadAutoStatus(loadSeq)" not in text:
        anchor = "            async loadData() {"
        if text.count(anchor) != 1:
            raise ValueError("expected one request-admin loadData method")
        text = text.replace(anchor, _STATIC_METHODS + anchor, 1)
        load_pattern = re.compile(r"^(?P<indent>[ \t]*)this\.loadHDHiveLinks\(loadSeq\);\s*$", re.M)
        load_matches = list(load_pattern.finditer(text))
        if len(load_matches) != 1:
            raise ValueError("expected one request-admin HDHive link load")
        load_anchor = load_matches[0].group(0)
        load_indent = load_matches[0].group("indent")
        text = text.replace(
            load_anchor,
            load_anchor + f"\n{load_indent}this.loadAutoStatus(loadSeq);",
            1,
        )
        changed = True

    method_start = text.index("async loadAutoStatus(loadSeq)")
    method_end = text.index("autoStatusText(item, provider)", method_start)
    method_block = text[method_start:method_end]
    title_line = "title: String(item.title || '').slice(0, 200),"
    episodes_line = "episodes: item.episodes ?? [],"
    if episodes_line not in method_block:
        if method_block.count(title_line) != 1:
            raise ValueError("expected one request-admin auto-status title field")
        method_block = method_block.replace(
            title_line,
            title_line + "\n                                " + episodes_line,
            1,
        )
        text = text[:method_start] + method_block + text[method_end:]
        changed = True

    old_tone = (
        "if (status === 'error') return 'text-rose-600 dark:text-rose-400';\n"
        "                if (['completed', 'available'].includes(status)) return 'text-emerald-600 dark:text-emerald-400';\n"
        "                if (['running', 'loading'].includes(status)) return 'text-sky-600 dark:text-sky-400';\n"
        "                return 'text-gray-500 dark:text-gray-400';"
    )
    new_tone = (
        "if (['error', 'invalid'].includes(status)) return 'text-rose-600 dark:text-rose-400';\n"
        "                if (['completed', 'available'].includes(status)) return 'text-emerald-600 dark:text-emerald-400';\n"
        "                if (['running', 'loading'].includes(status)) return 'text-sky-600 dark:text-sky-400';\n"
        "                if (['season_mismatch', 'unverified'].includes(status)) return 'text-amber-600 dark:text-amber-400';\n"
        "                return 'text-gray-500 dark:text-gray-400';"
    )
    method_start = text.index("autoStatusTone(state)") if "autoStatusTone(state)" in text else -1
    tone_block = text[method_start:method_start + 1000] if method_start >= 0 else text
    if new_tone not in tone_block:
        if tone_block.count(old_tone) != 1:
            raise ValueError("expected one request-admin auto-status tone switch")
        tone_block = tone_block.replace(old_tone, new_tone, 1)
        if method_start >= 0:
            text = text[:method_start] + tone_block + text[method_start + 1000:]
        else:
            text = tone_block
        changed = True
    return text, changed


def _remove_hdhive_pro_wrapper(text: str) -> str:
    pattern = re.compile(
        r"                                \{% if is_pro %\}\n"
        r"                                <template x-if=\"isAdmin && !item\.is_quick_import && "
        r"\(item\.status === 0 \|\| item\.status === 1 \|\| item\.status === 4\)\">\n"
        r"(?P<body>.*?openHDHiveSearch\(item\).*?)"
        r"                                </template>\n"
        r"                                \{% endif %\}\n",
        re.S,
    )
    match = pattern.search(text)
    if not match:
        return text
    body = match.group("body")
    body = body.replace('title="影巢搜索"', 'title="搜索影巢资源；自动下载中的工单会先停止自动接单"')
    body = body.replace("</i>影巢\n", "</i>影巢搜索\n")
    return text[:match.start()] + body + text[match.end():]


def _hide_duplicate_mp_subscribed_job(text: str) -> tuple[str, bool]:
    anchor = (
        '<div x-show="item.auto_job && item.status !== 2 && '
        '!(item.status === 1 && item.download_task)"'
    )
    replacement = (
        '<div x-show="item.auto_job && item.auto_job.status !== '
        "\'mp_subscribed\' && item.status !== 2 && "
        '!(item.status === 1 && item.download_task)"'
    )
    if replacement in text:
        return text, False
    if text.count(anchor) != 1:
        raise ValueError("expected one request-admin automatic job block")
    return text.replace(anchor, replacement, 1), True


def _patch_template_text(text: str) -> tuple[str, bool]:
    changed = False
    if "autoStatusText(item, 'mp')" not in text:
        anchor = """                                <a x-show="item.download_task" :href="'/downloads?q=' + encodeURIComponent(item.download_task?.task_id || item.title)\""""
        if text.count(anchor) != 1:
            raise ValueError("expected one request-admin download-task anchor")
        text = text.replace(anchor, _STATUS_BLOCK + anchor, 1)
        changed = True
    updated = _remove_hdhive_pro_wrapper(text)
    if updated != text:
        text = updated
        changed = True
    updated, hidden = _hide_duplicate_mp_subscribed_job(text)
    if hidden:
        text = updated
        changed = True
    if 'title="搜索影巢资源；自动下载中的工单会先停止自动接单"' not in text:
        raise ValueError("request-admin HDHive search button was not patched")
    if "</i>影巢搜索\n" not in text:
        raise ValueError("request-admin HDHive search label was not patched")
    pattern = re.compile(r'(/static/js/requests-admin\.js\?v=)[^"\']+')
    if len(pattern.findall(text)) != 1:
        raise ValueError("expected one requests-admin script URL")
    if f'v={_SCRIPT_QUERY}' not in text:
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


def _install_route(app: Any) -> None:
    from app.core.deps import require_admin

    path = "/api/manage/requests/auto-status"
    app.router.routes = [
        route
        for route in app.router.routes
        if not (isinstance(route, APIRoute) and route.path == path and "POST" in (route.methods or []))
    ]
    app.add_api_route(path, _build_endpoint(require_admin), methods=["POST"], include_in_schema=False)


def install_request_admin_auto_status_patch(app: Any | None = None) -> bool:
    if app is None:
        from app.main import app as main_app

        app = main_app
    try:
        changed = patch_files()
        _install_route(app)
    except Exception:
        logger.exception("[REQUEST-AUTO-STATUS] install failed")
        return False
    logger.info(
        "[REQUEST-AUTO-STATUS] %s",
        "installed" if changed else "already-installed",
    )
    return True


__all__ = [
    "install_request_admin_auto_status_patch",
    "patch_files",
]
