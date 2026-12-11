"""Fast, resilient paginated full-library scan patch for /api/dedupe/scan.

Replaces the original Limit=10000 + MediaSources + 30s timeout Phase 2 loop
(which times out on large Emby libraries) with:
- Episodes: Limit=2000 without heavy MediaSources (~112x faster on Emby)
- Movies: Limit=500 with MediaSources so merged multi-version movies are kept
- Per-request timeout=60s with retry and smooth progress updates
- Phase 4 batch detail fetch (MediaSources,Path) only for matched duplicate groups
"""

from __future__ import annotations

import logging
import re
import time
from collections import defaultdict
from typing import Any

import requests

logger = logging.getLogger(__name__)

MOVIE_PAGE_LIMIT = 500
EPISODE_PAGE_LIMIT = 2000
SERIES_PAGE_LIMIT = 2000
DETAIL_BATCH_SIZE = 40
REQUEST_TIMEOUT = 60
MAX_RETRIES = 2


def _get_json_with_retry(
    url: str,
    *,
    headers: dict[str, str],
    params: dict[str, Any] | None = None,
    timeout: int = REQUEST_TIMEOUT,
    retries: int = MAX_RETRIES,
) -> Any:
    last_exc: Exception | None = None
    for attempt in range(retries + 1):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=timeout)
            if resp.status_code == 200:
                return resp.json()
            last_exc = RuntimeError(f"HTTP {resp.status_code}")
        except Exception as exc:
            last_exc = exc
        if attempt < retries:
            time.sleep(0.6 * (attempt + 1))
    raise last_exc or RuntimeError("Emby 请求失败")


def _fast_run_dedupe_scan(
    strategy: str = "quality",
    custom_weights: dict | None = None,
    excluded_libraries: list | None = None,
) -> None:
    from app.routers import dedupe as mod

    excluded_set = {str(x).strip() for x in (excluded_libraries or []) if str(x).strip()}
    t0 = time.time()
    logger.info(f"[去重引擎] 开始全库扫描（极速分页版），策略: {strategy}...")
    logger.info(f"[去重引擎] 屏蔽的媒体库数量: {len(excluded_set)}")

    with mod._scan_lock:
        mod.scan_state.update(
            {
                "is_scanning": True,
                "progress": 2,
                "total_items": 0,
                "duplicate_groups": 0,
                "message": "阶段一：构建剧集映射树...",
            }
        )

    try:
        api_key = str(mod.cfg.get("emby_api_key") or "").strip()
        host = str(mod.cfg.get("emby_host") or "").strip().rstrip("/")
        if not host or not api_key:
            raise RuntimeError("Emby 配置缺失")

        headers = mod.get_emby_auth_headers()

        users = _get_json_with_retry(f"{host}/emby/Users", headers=headers, timeout=15)
        if not isinstance(users, list) or not users:
            raise RuntimeError("未获取到 Emby 用户列表")
        uid = users[0].get("Id")

        vfs = _get_json_with_retry(f"{host}/emby/Library/VirtualFolders", headers=headers, timeout=20)
        if not isinstance(vfs, list):
            raise RuntimeError("获取媒体库失败")

        valid_libs = []
        for vf in vfs:
            if not isinstance(vf, dict):
                continue
            lib_id = str(vf.get("ItemId") or vf.get("Guid") or "").strip()
            lib_name = str(vf.get("Name") or "").strip()
            if not lib_id:
                continue
            if lib_id in excluded_set or lib_name in excluded_set:
                continue
            valid_libs.append({"id": lib_id, "name": lib_name})

        logger.info(f"[去重引擎] 媒体库总数: {len(vfs)}, 有效媒体库: {len(valid_libs)}")

        # Phase 1: Build Series -> TMDB map
        series_tmdb_map: dict[str, str] = {}
        for lib in valid_libs:
            start = 0
            while True:
                try:
                    data = _get_json_with_retry(
                        f"{host}/emby/Users/{uid}/Items",
                        headers=headers,
                        params={
                            "ParentId": lib["id"],
                            "IncludeItemTypes": "Series",
                            "Recursive": "true",
                            "Fields": "ProviderIds",
                            "StartIndex": start,
                            "Limit": SERIES_PAGE_LIMIT,
                        },
                        timeout=30,
                    )
                except Exception as exc:
                    logger.warning(f"[去重引擎] 从媒体库 {lib['name']} 获取Series失败: {exc}")
                    break
                items = data.get("Items") or []
                for s in items:
                    sid = str(s.get("Id") or "")
                    tmdb = str((s.get("ProviderIds") or {}).get("Tmdb") or "").strip()
                    if sid and tmdb:
                        series_tmdb_map[sid] = tmdb
                start += len(items)
                total_rec = int(data.get("TotalRecordCount") or 0)
                if not items or start >= total_rec:
                    break

        # Phase 2: Fast paginated extraction
        mod.scan_state.update(
            {
                "progress": 10,
                "message": "阶段二：极速抽取全库索引...",
            }
        )
        all_items: list[dict[str, Any]] = []
        lib_count = max(1, len(valid_libs))

        for lib_idx, lib in enumerate(valid_libs):
            # 2a. Movies (small count, keep MediaSources to catch merged multi-version movies)
            start = 0
            while True:
                try:
                    data = _get_json_with_retry(
                        f"{host}/emby/Users/{uid}/Items",
                        headers=headers,
                        params={
                            "ParentId": lib["id"],
                            "IncludeItemTypes": "Movie",
                            "Recursive": "true",
                            "Fields": "ProviderIds,MediaSources,Path",
                            "StartIndex": start,
                            "Limit": MOVIE_PAGE_LIMIT,
                        },
                        timeout=REQUEST_TIMEOUT,
                    )
                except Exception as exc:
                    logger.warning(f"[去重引擎] 媒体库 {lib['name']} 电影页(start={start})抽取失败: {exc}")
                    break
                items = data.get("Items") or []
                for it in items:
                    it["_library_name"] = lib["name"]
                all_items.extend(items)
                start += len(items)
                total_rec = int(data.get("TotalRecordCount") or 0)
                mod.scan_state.update(
                    {
                        "total_items": len(all_items),
                        "message": f"阶段二：已抽取 {len(all_items)} 条索引 ({lib['name']})...",
                    }
                )
                if not items or start >= total_rec:
                    break

            # 2b. Episodes (potentially huge count, omit MediaSources in Phase 2 -> ~112x faster)
            start = 0
            while True:
                try:
                    data = _get_json_with_retry(
                        f"{host}/emby/Users/{uid}/Items",
                        headers=headers,
                        params={
                            "ParentId": lib["id"],
                            "IncludeItemTypes": "Episode",
                            "Recursive": "true",
                            "Fields": "ProviderIds,ParentIndexNumber,IndexNumber,IndexNumberEnd,SeriesId",
                            "StartIndex": start,
                            "Limit": EPISODE_PAGE_LIMIT,
                        },
                        timeout=REQUEST_TIMEOUT,
                    )
                except Exception as exc:
                    logger.warning(f"[去重引擎] 媒体库 {lib['name']} 剧集页(start={start})抽取失败: {exc}")
                    break
                items = data.get("Items") or []
                for it in items:
                    it["_library_name"] = lib["name"]
                all_items.extend(items)
                start += len(items)
                total_rec = int(data.get("TotalRecordCount") or 0)
                mod.scan_state.update(
                    {
                        "total_items": len(all_items),
                        "message": f"阶段二：已抽取 {len(all_items)} 条索引 ({lib['name']})...",
                    }
                )
                if not items or start >= total_rec:
                    break

            pct = 10 + int(((lib_idx + 1) / lib_count) * 45)
            mod.scan_state["progress"] = min(55, pct)

        # Phase 3: In-memory hash grouping
        mod.scan_state.update(
            {
                "progress": 60,
                "total_items": len(all_items),
                "message": "阶段三：内存哈希碰撞匹配中...",
            }
        )

        whitelist_rows = mod.query_db(mod.SYSTEM_DB_PATH, "SELECT group_key FROM dedupe_whitelist") or []
        whitelist_keys = {str(r["group_key"]) for r in whitelist_rows if r and r.get("group_key")}

        groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
        skipped_movies = 0
        for item in all_items:
            itype = item.get("Type")
            pids = item.get("ProviderIds") or {}
            if itype == "Movie":
                tmdb = str(pids.get("Tmdb") or "").strip()
                imdb = str(pids.get("Imdb") or "").strip()
                name = str(item.get("Name") or "").strip().lower()
                year = str(item.get("ProductionYear") or "").strip()
                if tmdb:
                    g_key = f"movie_tmdb_{tmdb}"
                elif imdb:
                    g_key = f"movie_imdb_{imdb}"
                elif name:
                    g_key = f"movie_name_{name}_{year}"
                else:
                    skipped_movies += 1
                    continue
                groups[g_key].append(item)
            elif itype == "Episode":
                sid = str(item.get("SeriesId") or item.get("ParentId") or "unknown")
                s_tmdb = series_tmdb_map.get(sid)
                season = item.get("ParentIndexNumber")
                ep = item.get("IndexNumber")
                if season is None or ep is None:
                    continue
                if s_tmdb:
                    g_key = f"tv_{s_tmdb}_s{season}e{ep}"
                else:
                    sname = str(item.get("SeriesName") or "").strip().lower()
                    if sname:
                        g_key = f"tv_name_{sname}_s{season}e{ep}"
                    else:
                        g_key = f"tv_id_{sid}_s{season}e{ep}"
                groups[g_key].append(item)

        if skipped_movies:
            logger.info(f"[去重引擎] 跳过 {skipped_movies} 个没有TMDB/IMDB/名称的电影")

        dup_groups: dict[str, list[dict[str, Any]]] = {}
        for g_key, g_items in groups.items():
            if g_key in whitelist_keys:
                continue
            total_sources = sum(max(1, len(it.get("MediaSources") or [])) for it in g_items)
            if len(g_items) > 1 or total_sources > 1:
                dup_groups[g_key] = g_items

        logger.info(
            f"[去重引擎] 总项目数: {len(all_items)}, 分组数: {len(groups)}, 重复组: {len(dup_groups)}"
        )

        # Phase 4: Deep stream analysis for matched duplicate groups only
        mod.scan_state.update(
            {
                "progress": 70,
                "duplicate_groups": len(dup_groups),
                "message": f"阶段四：深层分析视频流 (0/{len(dup_groups)})",
            }
        )

        conn = mod.get_db_connection(mod.SYSTEM_DB_PATH)
        try:
            _ensure_library_column(conn)
            cur = conn.cursor()
            cur.execute("DELETE FROM dedupe_results")

            group_list = list(dup_groups.items())
            total_groups = max(1, len(group_list))

            # Batch-fetch MediaSources + Path for all unique item IDs in dup_groups
            all_dup_ids = []
            seen_ids = set()
            for _, g_items in group_list:
                for it in g_items:
                    iid = str(it.get("Id") or "")
                    if iid and iid not in seen_ids:
                        seen_ids.add(iid)
                        all_dup_ids.append(iid)

            detail_map: dict[str, dict[str, Any]] = {}
            for idx in range(0, len(all_dup_ids), DETAIL_BATCH_SIZE):
                chunk = all_dup_ids[idx : idx + DETAIL_BATCH_SIZE]
                try:
                    resp_data = _get_json_with_retry(
                        f"{host}/emby/Users/{uid}/Items",
                        headers=headers,
                        params={
                            "Ids": ",".join(chunk),
                            "Fields": "MediaSources,Path",
                        },
                        timeout=45,
                    )
                    for full_item in resp_data.get("Items") or []:
                        fid = str(full_item.get("Id") or "")
                        if fid:
                            detail_map[fid] = full_item
                except Exception as exc:
                    logger.warning(f"[去重引擎] 批量获取重复项详情失败 (offset={idx}): {exc}")

            for g_idx, (g_key, g_items) in enumerate(group_list, 1):
                if g_idx == 1 or g_idx % 10 == 0 or g_idx == len(group_list):
                    mod.scan_state.update(
                        {
                            "progress": 70 + int((g_idx / total_groups) * 28),
                            "message": f"阶段四：深层分析视频流 ({g_idx}/{len(group_list)})",
                        }
                    )

                candidates = []
                for it in g_items:
                    iid = str(it.get("Id") or "")
                    full_it = detail_map.get(iid) or it
                    sources = full_it.get("MediaSources") or []
                    if not sources:
                        sources = [{"Name": full_it.get("Name") or "未知文件", "Path": full_it.get("Path") or "", "MediaStreams": []}]

                    itype = it.get("Type") or full_it.get("Type") or "Movie"
                    pids = it.get("ProviderIds") or {}
                    sid = str(it.get("SeriesId") or it.get("ParentId") or "")
                    tmdb = (
                        str(pids.get("Tmdb") or "").strip()
                        if itype == "Movie"
                        else str(series_tmdb_map.get(sid) or "").strip()
                    )
                    title = (
                        str(it.get("Name") or full_it.get("Name") or "未知")
                        if itype == "Movie"
                        else f"{it.get('SeriesName') or '未知剧集'} - {it.get('Name') or ''}".strip(" -")
                    )
                    season_num = int(it.get("ParentIndexNumber") or 0) if itype == "Episode" else 0
                    ep_num = int(it.get("IndexNumber") or 0) if itype == "Episode" else 0
                    ep_end = it.get("IndexNumberEnd")
                    is_multi_ep = bool(
                        itype == "Episode"
                        and ep_end is not None
                        and ep_num
                        and int(ep_end) > ep_num
                    )

                    for s_idx, src in enumerate(sources):
                        score, info = mod.calculate_score(src, strategy, custom_weights)
                        file_path = str(src.get("Path") or full_it.get("Path") or "")
                        file_name = (
                            file_path.replace("\\", "/").split("/")[-1]
                            if file_path
                            else str(src.get("Name") or "未知文件")
                        )
                        row_item_id = f"{iid}__{src.get('Id') or s_idx}" if len(sources) > 1 else iid
                        candidates.append(
                            {
                                "g_key": g_key,
                                "tmdb": tmdb,
                                "mtype": itype,
                                "title": title,
                                "season": season_num,
                                "episode": ep_num,
                                "item_id": row_item_id,
                                "file_name": file_name,
                                "file_path": file_path,
                                "res": info.get("res", "未知"),
                                "bitrate": int(src.get("Bitrate") or 0),
                                "size": float(src.get("Size") or 0),
                                "v_codec": info.get("v_codec", "未知编码"),
                                "a_codec": info.get("a_codec", "未知音轨"),
                                "hdr": int(info.get("has_hdr", 0)),
                                "dovi": int(info.get("has_dovi", 0)),
                                "chi": int(info.get("has_chi", 0)),
                                "ass": int(info.get("has_ass", 0)),
                                "score": int(score),
                                "exempt": 1 if is_multi_ep else 0,
                                "library_name": str(it.get("_library_name") or ""),
                            }
                        )

                if len(candidates) <= 1:
                    continue
                candidates.sort(key=lambda x: (x["score"], x["size"]), reverse=True)
                for rank, c in enumerate(candidates):
                    del_mark = 0 if (rank == 0 or c["exempt"]) else 1
                    cur.execute(
                        """INSERT INTO dedupe_results
                        (group_key, tmdb_id, media_type, title, season_num, episode_num, item_id, file_name, file_path,
                         resolution, bitrate, size_bytes, video_codec, audio_codec, has_hdr, has_dovi,
                         has_chi_sub, has_ass_sub, score, is_recommended_del, is_exempt, library_name)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            c["g_key"],
                            c["tmdb"],
                            c["mtype"],
                            c["title"],
                            c["season"],
                            c["episode"],
                            c["item_id"],
                            c["file_name"],
                            c["file_path"],
                            c["res"],
                            c["bitrate"],
                            c["size"],
                            c["v_codec"],
                            c["a_codec"],
                            c["hdr"],
                            c["dovi"],
                            c["chi"],
                            c["ass"],
                            c["score"],
                            del_mark,
                            c["exempt"],
                            c["library_name"],
                        ),
                    )
            conn.commit()
        finally:
            conn.close()

        elapsed = time.time() - t0
        logger.info(
            f"✅ [去重引擎] 扫描完成！共遍历 {len(all_items)} 个资源，发现 {len(dup_groups)} 组重复。耗时: {elapsed:.2f} 秒。"
        )
        mod.scan_state.update(
            {
                "is_scanning": False,
                "progress": 100,
                "total_items": len(all_items),
                "duplicate_groups": len(dup_groups),
                "message": f"✅ 扫描完成！遍历 {len(all_items)} 项，发现 {len(dup_groups)} 组重复（耗时 {elapsed:.1f}s）",
            }
        )
    except Exception as exc:
        logger.error(f"[去重引擎] 扫描异常: {exc}")
        mod.scan_state.update(
            {
                "is_scanning": False,
                "message": f"❌ 扫描失败：{type(exc).__name__}，请查看日志",
            }
        )


def _ensure_library_column(conn) -> None:
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(dedupe_results)").fetchall()}
    if "library_name" not in cols:
        conn.execute("ALTER TABLE dedupe_results ADD COLUMN library_name TEXT DEFAULT ''")
        conn.commit()


def backfill_library_names() -> int:
    """Populate library_name for existing dedupe_results rows via Emby Path -> VirtualFolders."""
    from app.routers import dedupe as mod

    conn = mod.get_db_connection(mod.SYSTEM_DB_PATH)
    try:
        _ensure_library_column(conn)
        missing = conn.execute(
            "SELECT DISTINCT item_id FROM dedupe_results WHERE library_name IS NULL OR library_name = ''"
        ).fetchall()
        if not missing:
            return 0

        host = str(mod.cfg.get("emby_host") or "").strip().rstrip("/")
        if not host:
            return 0
        headers = mod.get_emby_auth_headers()
        users = _get_json_with_retry(f"{host}/emby/Users", headers=headers, timeout=15)
        if not isinstance(users, list) or not users:
            return 0
        uid = users[0].get("Id")
        vfs = _get_json_with_retry(f"{host}/emby/Library/VirtualFolders", headers=headers, timeout=20)
        loc_pairs: list[tuple[str, str]] = []
        for vf in (vfs or []):
            name = str(vf.get("Name") or "").strip()
            for loc in (vf.get("Locations") or []):
                loc_str = str(loc or "").rstrip("/")
                if name and loc_str:
                    loc_pairs.append((loc_str, name))
        loc_pairs.sort(key=lambda x: len(x[0]), reverse=True)

        base_ids = []
        seen_base = set()
        for r in missing:
            raw_id = str(r["item_id"] or "")
            base_id = raw_id.split("__")[0]
            if base_id and base_id not in seen_base:
                seen_base.add(base_id)
                base_ids.append(base_id)

        base_to_lib: dict[str, str] = {}
        for i in range(0, len(base_ids), 100):
            chunk = base_ids[i : i + 100]
            try:
                data = _get_json_with_retry(
                    f"{host}/emby/Users/{uid}/Items",
                    headers=headers,
                    params={"Ids": ",".join(chunk), "Fields": "Path"},
                    timeout=30,
                )
                for it in data.get("Items") or []:
                    iid = str(it.get("Id") or "")
                    path = str(it.get("Path") or "")
                    for loc_prefix, lib_name in loc_pairs:
                        if path == loc_prefix or path.startswith(loc_prefix + "/"):
                            base_to_lib[iid] = lib_name
                            break
            except Exception as exc:
                logger.warning(f"[去重引擎] 回填媒体库名失败(offset={i}): {exc}")

        updated = 0
        cur = conn.cursor()
        for r in missing:
            raw_id = str(r["item_id"] or "")
            lib_name = base_to_lib.get(raw_id.split("__")[0], "")
            if lib_name:
                cur.execute(
                    "UPDATE dedupe_results SET library_name = ? WHERE item_id = ? AND (library_name IS NULL OR library_name = '')",
                    (lib_name, raw_id),
                )
                updated += cur.rowcount
        conn.commit()
        if updated:
            logger.info(f"[去重引擎] 已为 {updated} 条现有去重记录回填媒体库分类")
        return updated
    except Exception as exc:
        logger.warning(f"[去重引擎] 回填媒体库分类异常: {exc}")
        return 0
    finally:
        conn.close()


def _install_results_route(app: Any) -> None:
    from fastapi import Depends, Query
    from app.core.deps import require_admin
    from app.routers import dedupe as mod

    def patched_get_results(
        page: int = Query(1, ge=1),
        page_size: int = Query(40, ge=1, le=200),
        q: str = Query(""),
        library: str = Query(""),
        media_type: str = Query(""),
        _user=Depends(require_admin),
    ):
        conn = mod.get_db_connection(mod.SYSTEM_DB_PATH)
        try:
            _ensure_library_column(conn)
            rows = [dict(r) for r in conn.execute("SELECT * FROM dedupe_results ORDER BY group_key, score DESC, size_bytes DESC").fetchall()]
        finally:
            conn.close()

        # Group by group_key
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            grouped[row["group_key"]].append(row)

        kw = (q or "").strip().lower()
        lib_filter = (library or "").strip()
        mt_filter = (media_type or "").strip()

        # 1. Search filter first
        search_matched: list[tuple[str, list[dict[str, Any]]]] = []
        for g_key, items in grouped.items():
            if kw:
                hay = " ".join(
                    str(it.get(k) or "") for it in items for k in ("title", "file_name", "file_path", "library_name")
                ).lower()
                if kw not in hay:
                    continue
            search_matched.append((g_key, items))

        # 2. Library counts (across search_matched)
        lib_counts: dict[str, int] = defaultdict(int)
        for _, items in search_matched:
            lib_name = next((str(it.get("library_name") or "").strip() for it in items if str(it.get("library_name") or "").strip()), "未分类")
            lib_counts[lib_name] += 1
        libraries = [
            {"name": name, "count": cnt}
            for name, cnt in sorted(lib_counts.items(), key=lambda kv: (-kv[1], kv[0]))
        ]

        # 3. Apply library filter -> compute Movie / Episode counts
        lib_matched: list[tuple[str, list[dict[str, Any]]]] = []
        type_counts = {"Movie": 0, "Episode": 0}
        for g_key, items in search_matched:
            lib_name = next((str(it.get("library_name") or "").strip() for it in items if str(it.get("library_name") or "").strip()), "未分类")
            if lib_filter and lib_name != lib_filter:
                continue
            lib_matched.append((g_key, items))
            mt = items[0].get("media_type") or "Movie"
            if mt == "Episode":
                type_counts["Episode"] += 1
            else:
                type_counts["Movie"] += 1

        # 4. Apply media_type filter (if requested)
        final_groups = lib_matched
        if mt_filter in ("Movie", "Episode"):
            final_groups = [(k, v) for k, v in lib_matched if (v[0].get("media_type") or "Movie") == mt_filter]

        total = len(final_groups)
        total_pages = max(1, (total + page_size - 1) // page_size)
        safe_page = min(page, total_pages)
        start = (safe_page - 1) * page_size
        page_slice = final_groups[start : start + page_size]

        emby_url = str(mod.cfg.get("emby_public_url") or mod.cfg.get("emby_host") or "").strip()
        server_id = str(mod._server_id_cache.get("id") or "")
        if not server_id:
            try:
                host = str(mod.cfg.get("emby_host") or "").strip().rstrip("/")
                if host:
                    info = requests.get(f"{host}/emby/System/Info/Public", timeout=5).json()
                    server_id = str(info.get("Id") or "")
            except Exception:
                pass

        return {
            "success": True,
            "data": {k: v for k, v in page_slice},
            "emby_url": emby_url,
            "server_id": server_id,
            "libraries": libraries,
            "type_counts": type_counts,
            "total_all_groups": len(search_matched),
            "pagination": {
                "page": safe_page,
                "page_size": page_size,
                "total": total,
                "total_pages": total_pages,
            },
        }

    # Replace existing GET /api/dedupe/results route cleanly
    app.router.routes = [
        r for r in app.router.routes
        if not (getattr(r, "path", None) == "/api/dedupe/results" and "GET" in (getattr(r, "methods", None) or ()))
    ]
    app.add_api_route(
        "/api/dedupe/results",
        patched_get_results,
        methods=["GET"],
        include_in_schema=False,
        name="dedupe_results_with_library_filter",
    )


def install_dedupe_scan_patch(app: Any | None = None) -> bool:
    try:
        from app.routers import dedupe as mod

        if not getattr(mod.run_dedupe_scan, "__ep_fast_dedupe_patched__", False):
            _fast_run_dedupe_scan.__ep_fast_dedupe_patched__ = True  # type: ignore[attr-defined]
            mod.run_dedupe_scan = _fast_run_dedupe_scan
            logger.info("[去重引擎] 已启用极速分页扫描补丁")
        if app is not None:
            _install_results_route(app)
            logger.info("[去重引擎] 已启用媒体库分类筛选接口")
        return True
    except Exception:
        logger.exception("[去重引擎] 极速分页扫描补丁安装失败")
        return False
