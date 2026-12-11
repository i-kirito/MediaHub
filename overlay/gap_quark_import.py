"""Quark -> 115 cross-disk import shared by Gaps and subscription reviews.

The module never creates a second queue: jobs are written to the existing
``quark115`` JobStore and executed by the running ``quark115`` plugin worker.
Two extra job kinds are supported by the plugin:

``movie``     one movie video into an existing or newly created movie folder
``tv_wash``   a complete season used to wash the existing season safely

Quality decisions follow the TG wash rules: cross-resolution adds a 4K movie
slot, same-resolution upgrades require a strictly better source, unknown
quality or incomplete seasons are skipped instead of overwriting good files.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import time
from typing import Any, Iterable

import httpx

REFINER_DB = "/workspace/data/refiner/refiner.db"
MEDIAHUB_DB = "/workspace/data/mediahub.db"
JOBS_DB = "/workspace/data/plugin-data/quark115/jobs.db"
VIDEO_EXTS = {".mp4", ".mkv", ".avi", ".ts", ".m2ts", ".mts", ".mov", ".wmv", ".flv", ".webm"}

RESOLUTION_RE = re.compile(r"(2160p|1080p|720p|480p|4K)", re.IGNORECASE)
SOURCE_TOKENS = (
    ("remux", 4),
    ("bluray", 3), ("blu-ray", 3), ("bdrip", 3), ("bdremux", 4),
    ("web-dl", 2), ("webdl", 2), ("webrip", 2), ("adweb", 2), ("kktv", 2),
    ("uhd", 2), ("hdtv", 1),
)


class QuarkGapError(RuntimeError):
    pass


class QuarkUnavailable(QuarkGapError):
    """quark115 is disabled or not logged in; callers may degrade to copy."""


class QuarkSkip(QuarkGapError):
    """The candidate must not be transferred (quality/safety/completeness)."""


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _truthy(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "on", "yes"}


def _settings():
    from overlay.refiner_engine.config import settings

    return settings


def _emby_base() -> str:
    host = str(getattr(_settings(), "emby_host", "") or "http://127.0.0.1:8096").rstrip("/")
    if host.endswith("/emby"):
        host = host[:-5]
    return host


def _emby(path: str, params: dict | None = None) -> dict:
    try:
        with httpx.Client(timeout=30, verify=False) as client:
            response = client.get(
                f"{_emby_base()}/emby/{path.lstrip('/')}",
                params=params or {},
                headers={"X-Emby-Token": str(getattr(_settings(), "emby_api_key", "") or "")},
            )
        if response.status_code >= 400:
            raise QuarkGapError(f"Emby 请求失败：HTTP {response.status_code}")
        return response.json() if response.content else {}
    except httpx.HTTPError as exc:
        raise QuarkGapError(f"Emby 请求失败：{exc.__class__.__name__}") from None


def emby_item(item_id: str | int) -> dict:
    item_id = str(item_id or "").strip()
    if not item_id:
        return {}
    payload = _emby(
        "Items",
        {
            "Ids": item_id,
            "Fields": "Path,ProviderIds,Type,Name,ProductionYear,OriginalLanguage,Genres,MediaSources",
            "Limit": 1,
        },
    )
    rows = payload.get("Items") if isinstance(payload.get("Items"), list) else []
    return rows[0] if rows else {}


def emby_series_by_tmdb(tmdb: int | str) -> dict:
    tmdb = str(tmdb or "").strip()
    if not tmdb.isdigit():
        return {}
    payload = _emby(
        "Items",
        {
            "Recursive": "true",
            "IncludeItemTypes": "Series",
            "AnyProviderIdEquals": f"tmdb.{tmdb}",
            "Fields": "Path,ProviderIds,Type,Name,ProductionYear,OriginalLanguage,Genres",
            "Limit": 1,
        },
    )
    rows = payload.get("Items") if isinstance(payload.get("Items"), list) else []
    return rows[0] if rows else {}


def _tmdb_runtime():
    from overlay.refiner_engine.movie_collection_gaps import (
        TMDB_API_BASE,
        _runtime_api_key,
        _runtime_proxy_url,
    )

    return TMDB_API_BASE, _runtime_api_key(), _runtime_proxy_url()


def tmdb_movie(tmdb: int | str) -> dict:
    tmdb = str(tmdb or "").strip()
    if not tmdb.isdigit():
        return {}
    base, key, proxy = _tmdb_runtime()
    if not key:
        return {}
    try:
        with httpx.Client(timeout=12, proxy=proxy or None) as client:
            response = client.get(
                f"{base}/movie/{tmdb}",
                params={"api_key": key, "language": "zh-CN"},
            )
            response.raise_for_status()
            data = response.json()
    except (httpx.HTTPError, ValueError):
        return {}
    if not isinstance(data, dict) or str(data.get("id") or "") != tmdb:
        return {}
    return {
        "title": str(data.get("title") or data.get("original_title") or ""),
        "year": str(data.get("release_date") or "")[:4],
        "original_language": str(data.get("original_language") or ""),
        "genres": [str(row.get("name") or "") for row in data.get("genres") or [] if isinstance(row, dict)],
    }


def tmdb_season_episode_count(tmdb: int | str, season: int) -> int:
    tmdb = str(tmdb or "").strip()
    if not tmdb.isdigit() or int(season) <= 0:
        return 0
    base, key, proxy = _tmdb_runtime()
    if not key:
        return 0
    try:
        with httpx.Client(timeout=12, proxy=proxy or None) as client:
            response = client.get(
                f"{base}/tv/{tmdb}/season/{int(season)}",
                params={"api_key": key, "language": "zh-CN"},
            )
            response.raise_for_status()
            data = response.json()
    except (httpx.HTTPError, ValueError):
        return 0
    episodes = data.get("episodes") if isinstance(data, dict) else []
    return len(
        {
            _as_int(row.get("episode_number"), 0)
            for row in episodes or []
            if isinstance(row, dict) and _as_int(row.get("episode_number"), 0) > 0
        }
    )


_PLUGIN_SINGLETON = None


def _plugin():
    global _PLUGIN_SINGLETON
    if _PLUGIN_SINGLETON is not None:
        return _PLUGIN_SINGLETON
    plugin = None
    try:
        from app.plugins import get_plugin

        plugin = get_plugin("quark115")
    except Exception:
        plugin = None
    if plugin is None:
        from app.plugins.quark115.plugin import Quark115Plugin

        plugin = Quark115Plugin()
    _PLUGIN_SINGLETON = plugin
    return plugin


def _plugin_enabled() -> bool:
    try:
        with sqlite3.connect(MEDIAHUB_DB, timeout=15) as conn:
            row = conn.execute(
                "select enabled from plugin_state where plugin_id='quark115'"
            ).fetchone()
        return bool(row and row[0])
    except sqlite3.Error:
        return False


def require_available(plugin=None) -> Any:
    plugin = plugin or _plugin()
    if not getattr(plugin, "enabled", False) and not _plugin_enabled():
        raise QuarkUnavailable("quark115 插件未启用，已降级为复制夸克链接")
    try:
        cookie = plugin._cookie()
    except Exception:
        cookie = ""
    if not cookie:
        raise QuarkUnavailable("quark115 未登录：请先在插件中配置夸克 Cookie")
    return plugin


def _collect_files(plugin, share_url: str, passcode: str) -> list[dict]:
    from app.plugins.quark115.quark import QuarkClient, QuarkError, parse_share_text

    share = parse_share_text(share_url)
    if not share.get("pwd_id"):
        raise QuarkGapError("夸克分享链接无效")
    code = str(passcode or share.get("passcode") or "").strip()
    client = QuarkClient(plugin._cookie(), persist=plugin._persist_cookie)
    try:
        stoken = client.share_token(share["pwd_id"], code)
        return plugin._collect_share_files(client, share["pwd_id"], stoken)
    except QuarkError as exc:
        raise QuarkGapError(str(exc)) from None


def _resolution(text: str) -> int:
    match = RESOLUTION_RE.search(str(text or ""))
    if not match:
        return 0
    token = match.group(1).lower()
    if token in {"4k", "2160p"}:
        return 2160
    if token == "1080p":
        return 1080
    if token == "720p":
        return 720
    return 480


def _source_rank(text: str) -> int:
    lowered = str(text or "").lower()
    rank = 0
    for token, value in SOURCE_TOKENS:
        if token in lowered:
            rank = max(rank, value)
    return rank


def _quality_from_texts(texts: Iterable[str]) -> tuple[int, int]:
    resolution = 0
    source = 0
    for text in texts or []:
        resolution = max(resolution, _resolution(text))
        source = max(source, _source_rank(text))
    return resolution, source


def _movie_texts(item: dict | None) -> list[str]:
    item = item or {}
    texts: list[str] = []
    path = str(item.get("Path") or "")
    if path:
        folder = os.path.dirname(path)
        try:
            for name in sorted(os.listdir(folder)):
                if os.path.splitext(name)[1].lower() in VIDEO_EXTS | {".strm"}:
                    texts.append(name)
        except OSError:
            pass
        if not texts:
            texts.append(os.path.basename(path))
    for source in item.get("MediaSources") or []:
        if not isinstance(source, dict):
            continue
        for candidate in (source.get("Path"), source.get("Name")):
            name = os.path.basename(str(candidate or ""))
            if name and os.path.splitext(name)[1].lower() in VIDEO_EXTS | {".strm"}:
                texts.append(name)
    return list(dict.fromkeys(texts))


def _candidate_quality(search_result: dict, actual_names: Iterable[str] = ()) -> tuple[int, int]:
    actual = list(actual_names or [])
    parts = [
        str(search_result.get("title") or ""),
        str(search_result.get("remark") or ""),
        " ".join(str(x) for x in search_result.get("video_resolution") or []),
        " ".join(str(x) for x in search_result.get("source") or []),
        str(search_result.get("media_type") or ""),
    ]
    metadata_res, metadata_src = _quality_from_texts(parts)
    file_res, file_src = _quality_from_texts(actual)
    if file_res > 0:
        metadata_res = file_res
    if file_src > 0:
        metadata_src = max(metadata_src, file_src)
    return metadata_res, metadata_src


def movie_decision(current_texts: list[str], search_result: dict,
                   actual_names: Iterable[str] = ()) -> tuple[str, str]:
    cur_res, cur_src = _quality_from_texts(current_texts)
    cand_res, cand_src = _candidate_quality(search_result, actual_names)
    if cur_res <= 0:
        raise QuarkSkip("现有电影分辨率未知，按洗版安全规则不自动覆盖")
    if cand_res <= 0:
        raise QuarkSkip("候选分辨率未知，无法确认严格升级")
    if cand_res > cur_res:
        mode = "dual" if cand_res >= 2160 and cur_res < 2160 else "wash"
        reason = (
            f"库内 {cur_res}p，来片 {cand_res}p，"
            + ("补 4K 版本并保留原版本" if mode == "dual" else "严格更高分辨率洗版")
        )
        return mode, reason
    if cand_res < cur_res:
        raise QuarkSkip(f"候选 {cand_res}p 低于库内 {cur_res}p，拒绝降级")
    if cur_src > 0 and cand_src > cur_src:
        return "wash", f"同分辨率 {cand_res}p，来源等级更高，按洗版处理"
    raise QuarkSkip(
        f"同分辨率 {cand_res}p 且来源/字幕未严格更高（现 {cur_src or '?'} / 候选 {cand_src or '?'}），跳过"
    )


def tv_season_decision(current_texts: list[str], search_result: dict,
                       actual_names: Iterable[str] = ()) -> tuple[str, str]:
    cur_res, cur_src = _quality_from_texts(current_texts)
    cand_res, cand_src = _candidate_quality(search_result, actual_names)
    if cur_res <= 0:
        raise QuarkSkip("现有季分辨率未知，按洗版安全规则不自动覆盖")
    if cand_res <= 0:
        raise QuarkSkip("候选分辨率未知，无法确认严格升级")
    if cand_res > cur_res:
        return "wash", f"库内 {cur_res}p，整季候选 {cand_res}p，严格更高分辨率洗版"
    if cand_res < cur_res:
        raise QuarkSkip(f"候选 {cand_res}p 低于库内 {cur_res}p，拒绝降级")
    if cur_src > 0 and cand_src > cur_src:
        return "wash", f"同分辨率 {cand_res}p，来源等级更高，按整季洗版处理"
    raise QuarkSkip(
        f"同分辨率 {cand_res}p 且来源未严格更高（现 {cur_src or '?'} / 候选 {cand_src or '?'}），跳过"
    )


def _movie_library(libraries: list[dict], info: dict) -> tuple[str, str]:
    names = [str(row.get("Name") or "") for row in libraries]
    lang = str(info.get("original_language") or "").lower()
    genres = " ".join(info.get("genres") or [])
    if "动画" in genres or "Animation" in genres:
        wanted = "动画电影"
    elif lang in {"zh", "cn"}:
        wanted = "国产电影"
    else:
        wanted = "外语电影"
    for name in names:
        if name == wanted:
            return name, wanted
    for name in names:
        if "电影" in name:
            return name, name
    return "", wanted


def _select_movie_video(files: list[dict]) -> dict:
    videos = [row for row in files if row.get("fid")]
    if not videos:
        raise QuarkSkip("夸克分享内没有视频文件")
    if len(videos) != 1:
        raise QuarkSkip(f"电影分享内视频数量不唯一（{len(videos)} 个），需人工确认")
    return videos[0]


def _normal_targets(payload) -> list[dict]:
    rows: list[dict] = []
    for target in getattr(payload, "targets", None) or []:
        if hasattr(target, "model_dump"):
            target = target.model_dump()
        if not isinstance(target, dict):
            continue
        season = _as_int(target.get("season"), 0)
        if season <= 0:
            continue
        episodes = sorted(
            {_as_int(ep, 0) for ep in target.get("episodes") or [] if _as_int(ep, 0) > 0}
        )
        rows.append(
            {
                "season": season,
                "episodes": episodes,
                "season_missing": bool(target.get("season_missing")),
            }
        )
    if not rows and _as_int(getattr(payload, "season", 0), 0) > 0:
        rows.append(
            {
                "season": _as_int(payload.season, 0),
                "episodes": sorted(
                    {_as_int(ep, 0) for ep in getattr(payload, "episodes", None) or [] if _as_int(ep, 0) > 0}
                ),
                "season_missing": not (getattr(payload, "episodes", None) or []),
            }
        )
    return rows


def _select_tv_gap_files(files: list[dict], targets: list[dict]) -> list[dict]:
    selected: list[dict] = []
    for target in targets:
        season = _as_int(target["season"], 0)
        episodes = set(target.get("episodes") or [])
        for row in files:
            s = _as_int(row.get("season"), 0)
            e = _as_int(row.get("episode"), 0)
            if e <= 0:
                continue
            if s == 0 and len({_as_int(t["season"], 0) for t in targets}) == 1:
                s = season
            if s != season:
                continue
            if episodes and e not in episodes:
                continue
            selected.append({**row, "season": s, "episode": e})
    deduped = {(row["season"], row["episode"]): row for row in selected}
    if not deduped:
        raise QuarkSkip("夸克分享内未找到与目标季集对应的视频")
    return [deduped[key] for key in sorted(deduped)]


def _select_tv_season_files(files: list[dict], season: int, expected: int) -> list[dict]:
    rows = []
    for row in files:
        s = _as_int(row.get("season"), 0)
        e = _as_int(row.get("episode"), 0)
        if s == 0 and season > 0:
            s = season
        if s != season or e <= 0:
            continue
        rows.append({**row, "season": s, "episode": e})
    by_episode = {row["episode"]: row for row in rows}
    if expected <= 0:
        raise QuarkSkip(f"无法读取 TMDB 第 {season} 季集数，已停止")
    missing = [ep for ep in range(1, expected + 1) if ep not in by_episode]
    extra = sorted(ep for ep in by_episode if ep > expected)
    if missing or extra:
        raise QuarkSkip(
            f"夸克分享不是完整第 {season} 季（TMDB {expected} 集，缺 {missing[:5]}，超出 {extra[:5]}）"
        )
    return [by_episode[ep] for ep in range(1, expected + 1)]


def _job_items(plugin, series_name: str, rows: list[dict], season: int, movie: bool = False) -> list[dict]:
    from app.plugins.quark115 import ingest

    items = []
    for row in rows:
        s = 0 if movie else _as_int(row.get("season"), season)
        e = 0 if movie else _as_int(row.get("episode"), 0)
        dst = str(row.get("name") or "") if movie else ingest.build_dst(
            series_name, s, e, str(row.get("name") or "")
        )
        items.append(
            {
                "fid": str(row.get("fid") or ""),
                "fid_token": str(row.get("fid_token") or ""),
                "name": str(row.get("name") or ""),
                "size": _as_int(row.get("size"), 0),
                "season": s,
                "episode": e,
                "dst": dst,
            }
        )
    return items


def _enqueue(plugin, *, series_id: str, series_name: str, share_url: str, passcode: str,
             items: list[dict], payload: dict) -> str:
    return plugin.store.create(
        series_id=str(series_id or ""),
        series_name=series_name,
        share_url=share_url,
        passcode=str(passcode or ""),
        items=items,
        payload=payload,
    )


def enqueue_gap(payload, unlock_data: dict) -> dict:
    """Create a quark115 job for a /gaps submission. Blocking network calls."""
    plugin = require_available()
    data = unlock_data if isinstance(unlock_data, dict) else {}
    share_url = str(data.get("share_url") or data.get("full_url") or "").strip()
    passcode = str(data.get("access_code") or data.get("receive_code") or "").strip()
    if not share_url:
        raise QuarkGapError("影巢解锁结果没有夸克分享链接")

    media_type = str(getattr(payload, "type", "") or "tv").strip().lower()
    result = getattr(payload, "result", {}) or {}
    files = _collect_files(plugin, share_url, passcode)
    if media_type == "movie":
        return _enqueue_gap_movie(plugin, payload, result, files, share_url, passcode)
    return _enqueue_gap_tv(plugin, payload, result, files, share_url, passcode)


def _enqueue_gap_movie(plugin, payload, result: dict, files: list[dict],
                       share_url: str, passcode: str) -> dict:
    from app.plugins.quark115 import ingest
    from app.plugins.tg_channel_monitor.monitor import Emby

    series_id = str(getattr(payload, "series_id", "") or "").strip()
    item = emby_item(series_id) if series_id.isdigit() else {}
    tmdb = _as_int(getattr(payload, "tmdb_id", 0), 0) or _as_int(
        (item.get("ProviderIds") or {}).get("Tmdb"), 0
    )
    if not tmdb:
        tmdb = _as_int(result.get("search_tmdb_id"), 0)
    if not tmdb:
        raise QuarkSkip("缺少 TMDB 编号，无法确定电影目录")
    info = tmdb_movie(tmdb)
    video = _select_movie_video(files)
    is_existing = str(item.get("Type") or "") == "Movie" and str(item.get("Path") or "").startswith("/media/115/")
    if is_existing:
        local_dir = os.path.dirname(str(item.get("Path") or ""))
        folder_name = os.path.basename(local_dir)
        category = os.path.basename(os.path.dirname(local_dir))
        mode, reason = movie_decision(_movie_texts(item), result, [video.get("name") or ""])
    else:
        emby = Emby(
            str(getattr(_settings(), "emby_host", "") or ""),
            str(getattr(_settings(), "emby_api_key", "") or ""),
        )
        library_name, category = _movie_library(emby.libraries(), info)
        if not library_name:
            raise QuarkSkip("未找到可用的电影媒体库")
        title = str(info.get("title") or result.get("title") or getattr(payload, "series_name", "") or "").strip()
        title = re.sub(r"\s*\(\d{4}\)\s*$", "", title)
        year = str(info.get("year") or result.get("year") or "").strip()
        if not title:
            raise QuarkSkip("缺少电影标题")
        folder_name = f"{title} ({year}) {{tmdbid={tmdb}}}".replace(" ()", "").strip()
        local_dir = f"/media/115/115影视/电影/{category}/{folder_name}"
        mode = "new"
        reason = f"电影库中不存在，新建 {category}/{folder_name}"
    items = _job_items(plugin, folder_name, [video], 0, movie=True)
    job_payload = {
        "kind": "movie",
        "mode": mode,
        "tmdb_id": tmdb,
        "emby_item_id": str(item.get("Id") or "") if is_existing else "",
        "title": folder_name,
        "year": str(info.get("year") or ""),
        "category": category,
        "folder_name": folder_name,
        "local_dir": local_dir,
        "reason": reason,
        "gap": True,
        "video_name": items[0]["dst"],
    }
    job_id = _enqueue(
        plugin,
        series_id=str(item.get("Id") or ""),
        series_name=folder_name,
        share_url=share_url,
        passcode=passcode,
        items=items,
        payload=job_payload,
    )
    return {"job_id": job_id, "mode": mode, "reason": reason, "file_count": 1, "target": local_dir}


def _enqueue_gap_tv(plugin, payload, result: dict, files: list[dict],
                    share_url: str, passcode: str) -> dict:
    from app.plugins.quark115 import ingest

    series_id = str(getattr(payload, "series_id", "") or "").strip()
    tmdb = _as_int(getattr(payload, "tmdb_id", 0), 0) or _as_int(result.get("search_tmdb_id"), 0)
    if not series_id:
        series = emby_series_by_tmdb(tmdb)
        series_id = str(series.get("Id") or "")
    if not series_id:
        raise QuarkSkip("未在 Emby 找到目标剧集，无法确定入库目录")
    series = ingest.series_info(series_id)
    targets = _normal_targets(payload)
    if not targets:
        raise QuarkSkip("缺少待补季集")
    selected = _select_tv_gap_files(files, targets)
    items = _job_items(plugin, series["name"], selected, _as_int(selected[0]["season"], 1))
    job_payload = {
        "kind": "tv",
        "mode": "gap",
        "tmdb_id": tmdb,
        "emby_item_id": series_id,
        "series_id": series_id,
        "targets": targets,
        "gap": True,
        "reason": "缺集跨盘补齐",
    }
    job_id = _enqueue(
        plugin,
        series_id=series["id"],
        series_name=series["name"],
        share_url=share_url,
        passcode=passcode,
        items=items,
        payload=job_payload,
    )
    return {
        "job_id": job_id,
        "mode": "gap",
        "reason": "缺集跨盘补齐",
        "file_count": len(selected),
        "target": series["path"],
    }


def enqueue_review(review: dict, unlock_data: dict) -> dict:
    """Create a quark115 job for one subscription review. Blocking network calls."""
    from app.plugins.quark115 import ingest
    from app.plugins.tg_channel_monitor.monitor import Emby

    plugin = require_available()
    data = unlock_data if isinstance(unlock_data, dict) else {}
    share_url = str(data.get("share_url") or data.get("full_url") or "").strip()
    passcode = str(data.get("access_code") or data.get("receive_code") or "").strip()
    if not share_url:
        raise QuarkGapError("影巢解锁结果没有夸克分享链接")

    item_id = str(review.get("item_id") or "").strip()
    item = emby_item(item_id)
    if not item:
        raise QuarkSkip("Emby 条目不存在，已停止转存")
    providers = item.get("ProviderIds") if isinstance(item.get("ProviderIds"), dict) else {}
    tmdb = _as_int(providers.get("Tmdb"), 0)
    result = review.get("search_result") if isinstance(review.get("search_result"), dict) else {}
    current = review.get("current_quality") if isinstance(review.get("current_quality"), dict) else {}
    files = _collect_files(plugin, share_url, passcode)

    if str(item.get("Type") or "") == "Movie":
        video = _select_movie_video(files)
        mode, reason = movie_decision(_movie_texts(item), result, [video.get("name") or ""])
        local_dir = os.path.dirname(str(item.get("Path") or ""))
        if not local_dir.startswith("/media/115/"):
            raise QuarkSkip("电影不在 115 STRM 媒体库中")
        folder_name = os.path.basename(local_dir)
        category = os.path.basename(os.path.dirname(local_dir))
        items = _job_items(plugin, folder_name, [video], 0, movie=True)
        job_payload = {
            "kind": "movie",
            "mode": mode,
            "tmdb_id": tmdb,
            "emby_item_id": item_id,
            "title": folder_name,
            "year": str(item.get("ProductionYear") or ""),
            "category": category,
            "folder_name": folder_name,
            "local_dir": local_dir,
            "reason": reason,
            "review_id": _as_int(review.get("id"), 0),
            "video_name": items[0]["dst"],
        }
        job_id = _enqueue(
            plugin,
            series_id=item_id,
            series_name=folder_name,
            share_url=share_url,
            passcode=passcode,
            items=items,
            payload=job_payload,
        )
        return {"job_id": job_id, "mode": mode, "reason": reason, "file_count": 1, "target": local_dir}

    series_id = str(item.get("Id") or item_id)
    season = _as_int(
        ((current.get("representative_episode") or {}).get("season"))
        or (current.get("representative_episode") or {}).get("Season"),
        1,
    )
    if season <= 0:
        season = 1
    emby = Emby(
        str(getattr(_settings(), "emby_host", "") or ""),
        str(getattr(_settings(), "emby_api_key", "") or ""),
    )
    current_texts = emby.season_version_texts(series_id, season)
    expected = tmdb_season_episode_count(tmdb, season)
    selected = _select_tv_season_files(files, season, expected)
    mode, reason = tv_season_decision(current_texts, result, [row.get("name") or "" for row in selected])
    series = ingest.series_info(series_id)
    items = _job_items(plugin, series["name"], selected, season)
    job_payload = {
        "kind": "tv_wash",
        "mode": mode,
        "tmdb_id": tmdb,
        "emby_item_id": series_id,
        "series_id": series_id,
        "season": season,
        "episode_count": expected,
        "targets": [{"season": season, "episodes": list(range(1, expected + 1))}],
        "reason": reason,
        "review_id": _as_int(review.get("id"), 0),
    }
    job_id = _enqueue(
        plugin,
        series_id=series["id"],
        series_name=series["name"],
        share_url=share_url,
        passcode=passcode,
        items=items,
        payload=job_payload,
    )
    return {
        "job_id": job_id,
        "mode": mode,
        "reason": reason,
        "file_count": len(selected),
        "target": series["path"],
    }


def mark_review_processing(review_id: int, job_id: str, message: str) -> None:
    """Attach a quark115 job to a review without changing its status yet."""
    review_id = _as_int(review_id, 0)
    if review_id <= 0:
        return
    try:
        with sqlite3.connect(REFINER_DB, timeout=30) as conn:
            row = conn.execute(
                "select search_result from subscribe_reviews where id=?", (review_id,)
            ).fetchone()
            if not row:
                return
            try:
                result = json.loads(row[0] or "{}")
            except (TypeError, ValueError):
                result = {}
            result.update(
                {
                    "_execution_kind": "quark_transfer",
                    "_quark_job_id": job_id,
                    "_quark_status": "queued",
                    "_quark_message": message,
                }
            )
            conn.execute(
                "update subscribe_reviews set status='processing', message=?, search_result=?, updated_at=? where id=?",
                (message, json.dumps(result, ensure_ascii=False), time.time(), review_id),
            )
            conn.commit()
    except sqlite3.Error:
        pass


def finalize_review_job(job: dict, status: str, done: int, failed: int) -> None:
    """Update the originating review after the quark115 worker finishes."""
    try:
        payload = json.loads(job.get("payload") or "{}")
    except (TypeError, ValueError):
        payload = {}
    review_id = _as_int(payload.get("review_id"), 0)
    if review_id <= 0:
        return
    if status == "done":
        review_status = "approved"
        message = f"夸克跨盘入库成功（{done} 个文件）"
    elif status == "partial":
        review_status = "failed"
        message = f"夸克跨盘部分失败（成功 {done} / 失败 {failed}），旧文件未清理"
    else:
        review_status = "failed"
        message = str(job.get("error") or f"夸克跨盘失败（{status}）")[:300]
    try:
        with sqlite3.connect(REFINER_DB, timeout=30) as conn:
            row = conn.execute(
                "select search_result from subscribe_reviews where id=?", (review_id,)
            ).fetchone()
            if not row:
                return
            try:
                result = json.loads(row[0] or "{}")
            except (TypeError, ValueError):
                result = {}
            result.update(
                {
                    "_execution_kind": "quark_transfer",
                    "_quark_job_id": job.get("id"),
                    "_quark_status": status,
                    "_quark_message": message,
                }
            )
            conn.execute(
                "update subscribe_reviews set status=?, message=?, search_result=?, updated_at=? where id=?",
                (review_status, message, json.dumps(result, ensure_ascii=False), time.time(), review_id),
            )
            conn.commit()
    except sqlite3.Error:
        pass


def job_status(job_id: str) -> dict | None:
    """Sanitised job status for the /gaps progress card."""
    from app.plugins.quark115.store import JobStore

    store = JobStore(JOBS_DB, recover_running=False)
    job = store.get(str(job_id or ""), detail=True)
    if not job:
        return None
    items = job.get("items") or []
    total_bytes = sum(_as_int(row.get("size"), 0) for row in items)
    done_bytes = sum(
        _as_int(row.get("bytes_done"), 0)
        for row in items
        if str(row.get("status") or "") in {"running", "done"}
    )
    percent = int(done_bytes * 100 / total_bytes) if total_bytes else 0
    if job.get("status") == "done":
        percent = 100
    return {
        "id": job.get("id"),
        "status": job.get("status"),
        "done": job.get("done"),
        "failed": job.get("failed"),
        "total": job.get("total"),
        "error": job.get("error") or "",
        "percent": max(0, min(100, percent)),
        "series_name": job.get("series_name") or "",
        "items": [
            {
                "idx": row.get("idx"),
                "name": row.get("src_name"),
                "stage": row.get("stage"),
                "status": row.get("status"),
                "bytes_done": row.get("bytes_done"),
                "size": row.get("size"),
                "dst": row.get("dst"),
                "error": row.get("error") or "",
            }
            for row in items
        ],
    }
